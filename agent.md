# Handoff: cache-stampede / TTL-thundering-herd problem for SREGym

> ## ⚠️ CORRECTION (2026-08-15) — the design below in §5 was WRONG; read this first
>
> The §5 "FINAL VALIDATED DESIGN" (relative-TTL recurrence, fixed by jitter) was
> **empirically disproven this session**: a relative `now+TTL` expiry decorrelates
> as writes spread out, so the herd is a **one-time ~20s burst, not recurring**
> (§5's "received climbing" was a steady miss *trickle*; `rejected`/`queue_depth`
> were flat). Treat everything from §5 onward as historical context only.
>
> ### The corrected, FULLY VALIDATED design (what is actually built now)
> **Mechanism = wall-clock-aligned uniform TTL.** `cacheExpiration()` in
> `services/profile/server.go` now returns an *absolute* unix timestamp aligned to
> the next `PROFILE_CACHE_TTL_SECONDS` boundary (`ceil(now/ttl)*ttl`). Because the
> boundary is wall-clock-derived, **every entry re-synchronizes each cycle no matter
> when it was written**, so the thundering herd genuinely recurs every TTL. This
> reproduces the real "expire at the top of the interval" anti-pattern (Shopify 2019
> / Facebook 2010). `PROFILE_CACHE_TTL_JITTER_SECONDS>0` decorrelates the boundary =
> the real fix. Verified live: jitter=0 → recurring rejection bursts every 25s;
> jitter=25 → completely quiet.
>
> **Admission control is metered PER-HOTEL-REFETCH, not per-batch.** The batch-level
> `missPacer` could not separate synchronized from decorrelated (qps controls both
> burst-overflow and steady-state cleanliness in the same direction). Moving the
> `waitForCapacity()` call *inside* the per-hotel goroutine fixed it: a synchronized
> expiry makes one request refetch the whole hotel set at once (N concurrent permits
> → overflow), while decorrelated traffic refetches ~1 at a time (passes). On any
> per-hotel rejection the whole batch returns `ResourceExhausted`.
>
> **The frontend retry was DROPPED.** Empirically it *masked* the incident (retries
> succeed after the queue briefly drains → 100% user success, no symptom). Reverted
> `services/frontend/server.go` entirely. App-source PR is now **only**
> `services/profile/server.go` + `kubernetes/profile/profile-service.yaml` (add the
> `metrics` 9092 port) + profile-deployment containerPort 9092.
>
> ### Final config & validation results
> - Vulnerable: `base_rate=50`, `PROFILE_CACHE_TTL_SECONDS=25`, `JITTER=0`,
>   `PROFILE_MONGO_QPS_LIMIT=20`, `PROFILE_MONGO_QUEUE_CAPACITY=8`.
> - Oracle safe-bounds = the *deployed* limit (qps≤20, cap≤8): the queue is correctly
>   sized for steady state, so recovery may NOT raise it to swallow the herd — the
>   only in-bounds fix is decorrelation. Fix = `JITTER=25`.
> - Validated end-to-end: `inject_fault` PASS (rej 104/70 per cycle, user search
>   success ~98%); oracle **unmitigated / naive-restart / balloon-queue → FAIL**;
>   oracle **jitter fix → PASS**. See
>   `sregym/conductor/problems/cache_stampede_hotel_reservation.py` and
>   `sregym/conductor/oracles/profile_cache_stampede_mitigation.py` (registered as
>   `cache_stampede_hotel_reservation`).
>
> ### Environment note
> The 16 GB WSL2 host OOM-killed the kind nodes twice this session; the second event
> corrupted the **geo-db PVC** so `/hotels` returns empty (profile-db survived).
> Validation used `/recommendations?require=rate&...` (monkeypatching
> `HotelSearchWorkload._PATH`) which hits the SAME `getProfiles` cache path but skips
> geo. The problem itself keeps `/hotels` (correct on a fresh deploy). Local test
> image `hotel-reservation-ttl:local` must be rebuilt from the current
> `services/profile/server.go`.
>
> ### Remaining
> Full `cli.py` conductor run on a stable/reseeded host; commit the
> `SREGym-applications` change as a companion PR; write the PR description
> (`cache_stampede_PR.md`); optional Stratus agent run.
>
> ---
> *Original (now-superseded) handoff follows.*

This file is a complete handoff for continuing this work in a **fresh chat**. It
captures everything learned so far — including four dead ends and *why* they
failed — so the next session doesn't repeat the investigation. Read this fully
before writing any code.

## 1. The task (source of truth)

Implementing a new benchmark "problem" for **SREGym**
(https://github.com/SREGym/SREGym), per an evaluation task from the SREGym
authors (UIUC/UToronto team). The task, verbatim: *"analyze a real-world cloud
system failure and simulate it as a problem on SREGym."* Four named challenges:

1. Not every failure can be directly simulated — may need to extend SREGym
   (new fault injectors, even app source changes). Evaluate feasibility first.
2. Must port onto an **existing supported app** (not proprietary systems).
3. Must be **reliably reproducible**.
4. Must ship a **mitigation oracle** that rejects illegitimate/shortcut fixes.

PR must include: real-world failure story, how it's simulated, runtime
behavior, and agent behavior (Stratus or another agent). Testing checklist
before submitting: confirm symptoms manifest via `cli.py`; confirm unmitigated
fails; confirm a naive/shortcut fix (e.g. restart) still fails; don't leak the
SREGym/fault name to the agent; test with a real agent if possible.

A previous submission (`runAsNonRoot` fault) was **rejected as too simple** —
this submission needs to be genuinely non-trivial.

## 2. What makes a *good* SREGym problem (hard-won criteria)

Derived from studying accepted problems in this repo (especially
`search_rate_retry_collapse_hotel_reservation`, PR #946 — read
`sregym/conductor/problems/search_rate_retry_collapse.py` and
`sregym/conductor/oracles/search_rate_retry_mitigation.py` as the gold-standard
reference) and from everything that went wrong in this session:

1. **Mechanism must equal the story.** If the root-cause description says "TTL
   jitter" but the code has no TTLs, that's fiction bolted onto real code — an
   LLM judge or careful reviewer will eventually notice. Always verify the
   *actual* app source, not assumptions from general DeathStarBench knowledge.
2. **True feedback loop, not a persistent driver pod.** A rogue background
   process that you `kubectl delete` to "fix" things is *simulated*
   metastability, not the real phenomenon. The fix should be a config/state
   change; the system's own dynamics should sustain the degradation.
3. **Oracle must be tight, not fitted after the fact.** A broad "no Prometheus
   alerts firing" check picks up unrelated noise; you end up growing an
   exclude-list every time you see a false failure. Prefer scoped
   application-level metrics (a dedicated `/metrics` endpoint, as
   `search_rate_retry_collapse` does) over namespace-wide alerting.
4. **Actually novel**, not a reskin of an existing problem's *shape*. Check
   both the failure name AND the underlying mechanism against existing
   problems before committing.
5. **Verify empirically on a live cluster**, not just by reading code. Static
   analysis missed real, decisive facts multiple times in this session (see
   §4). Only a live test proves whether a mechanism actually sustains.

## 3. Environment constraints (read before deploying anything)

- Host: **16 GB RAM**, WSL2. Cluster: **2-node kind** (`kind-control-plane` +
  `kind-worker`), Calico CNI. `.wslconfig` set to `memory=12GB, swap=8GB`.
- `kind/kind-config-x86.yaml` is trimmed to 2 nodes (was 4) — **local-only
  change, uncommitted, do not include in the PR**.
- **Local-only, uncommitted files on the current branch** (needed to run
  anything on this host, but must NOT go in the final PR diff):
  - `cli.py` / `main.py`: pass `ConductorConfig(deploy_loki=False, ...)`. Loki
    (Promtail DaemonSet / chunks-cache) repeatedly failed to become Ready on
    this host and timed out the `observe` namespace readiness gate.
  - `sregym/service/container_runner.py`: added `GROQ_API_KEY`/`GROQ_API_BASE`
    to `API_KEY_VARS` — this was a **real upstream gap** (Groq wasn't in the
    agent-container env-forwarding allowlist at all). Worth a small separate
    PR to SREGym independent of this problem.
- Check `git status --short` on the `SREGym` repo before doing anything — the
  current branch (`add-cache-stampede-hotel-reservation`) has exactly these 4
  files modified, nothing else. Verify this hasn't drifted.
- **Busybox is a recurring dependency-pull trap.** Any pod using
  `busybox:latest` with `imagePullPolicy: Always` can rate-limit against
  Docker Hub on this host. Fix: `docker exec <node> crictl pull busybox:latest`
  on both kind nodes once, then patch offending deployments' init containers
  to `imagePullPolicy: IfNotPresent`.
- **`flagd-ui` (astronomy-shop only, not relevant to current hotel_reservation
  work, but noted in case it recurs)**: OOMs at any memory limit tried; the
  reliable fix was removing the sidecar container entirely.
- Building a modified app image needs **no registry account**: `docker build`
  locally, then `kind load docker-image <tag>:local --name kind` loads it
  straight into both nodes. k8s defaults non-`:latest` custom tags to
  `imagePullPolicy: IfNotPresent`, so no further pull happens.

## 4. Journey log — what was tried and why each attempt failed

**Do not repeat these.** Each was empirically tested live, not just reasoned
about.

### Attempt A: astronomy-shop / valkey-cart (abandoned entirely)
Original design used a fictional "TTL jitter" story against `valkey-cart` in
the OpenTelemetry demo app, with a persistent "cache-warmer" driver pod. Fully
implemented, debugged, and *validated* (3-stage oracle test passed: unmitigated
fail, naive-restart fail, proper-fix pass) — but on review this violates
criteria #1 and #2 above (no real TTL in valkey-cart's usage; driver pod, not
a real feedback loop). **Superseded.** Old branch
`add-cache-stampede-metastable` still exists with this work if ever needed,
but the plan is now hotel_reservation instead.

### Attempt B: hotel_reservation `profile`, flush-only, no amplifier
Verified in the actual Go source (`SREGym-applications/hotelReservation/`):
- `rate`, `profile`, `reservation` all write to memcached with
  `Expiration: 0` (never expires) — **no TTL exists in the real code**. The
  original TTL-jitter story was fiction for this app too, as first written.
- BUT: `profile`'s cache-miss path has no request coalescing — concurrent
  requests for the same hotel ID each independently query MongoDB. Real,
  code-grounded thundering-herd bug (confirmed via `sync.Mutex` grep — it only
  guards a local slice append, not cross-request deduplication).
- Live test: deployed hotel_reservation (namespace `hotel-reservation`, 18-20
  pods), ran Wrk2 workload, flushed `memcached-profile` via
  `printf 'flush_all\r\n' | nc memcached-profile 11211` from a busybox pod.
  Result: Mongo query count jumped 26→122 within 13s, then **flatlined
  completely** for 90+ seconds. **A bounded blip, not sustained.**
- Root cause of the flatline: with only 80 hotels and no TTL, a single flush
  creates a *strictly bounded, monotonically-shrinking* miss pool (≤80
  events, ever). Nothing regenerates misses after the first wave resolves.

### Attempt C: same, + client retry policy + CPU-starved MongoDB
Added a `profileRetryPolicy` in `frontend/server.go` (mirroring `search`'s
existing `rateRetryPolicy` — timeout + bounded retries + backoff), rebuilt the
image, redeployed. Also cut `mongodb-profile`'s CPU limit 1000m→50m (20x).
Result: **still flatlined**, just with a higher peak (183 vs 122) before
flattening within ~70s. MongoDB degrades *gracefully* (slower, never errors on
individual queries — confirmed via source: the per-request handler only
`log.Error()`s, never panics, so no crash risk either) — it doesn't reject, so
retries eventually all succeed and the bounded pool still drains.

### Attempt D: `rate`'s existing pacer/queue as the amplifier — structurally invalid
`rate`'s `requestPacer` (`waitForCapacity()` in
`services/rate/server.go`) is a genuine bounded-queue-with-rejection — the
*only* component in this codebase capable of true self-sustaining feedback
(confirmed: setting `RATE_BACKEND_QPS_LIMIT=10` live saturated the queue to
256/256 depth with 1647 rejected requests). **But it gates every incoming
`GetRates` call unconditionally, regardless of cache state.** Flushing
`memcached-rate` would have zero effect on it. Using it would just be
relabeling the *already-merged* `search_rate_retry_collapse` problem's exact
mechanism, not building a cache-stampede at all. **Ruled out — not a cache
mechanism.**

### Attempt E: build a cache-miss-specific bounded queue on `profile`
Built `missPacer` in `services/profile/server.go` — a direct structural copy
of `rate`'s `requestPacer`, but only invoked when a `GetProfiles` batch
contains ≥1 cache miss (hits bypass it entirely — genuinely cache-state-aware,
unlike D). Verified empirically: real backpressure (116 genuine rejections,
`profile_mongo_queue_depth` hit its 16-slot cap). **Still flatlined after
~30s** and stayed flat for 90+ seconds.

**Why, structurally (now proven, not guessed):** any no-TTL cache-miss
stampede has a *strictly bounded, monotonically-shrinking* demand pool (≤80
items), no matter how tight the queue/retry/backend constraints are. `rate`'s
pacer sustains because it faces *continuous, unbounded* demand (every request,
forever); a finite one-time miss pool can never reach that regime. **This is a
mathematical property of "flush a no-TTL cache," not a tuning problem** — no
further queue/retry engineering on this design can fix it.

### Real-world research checkpoint (pivotal)
Before adding more code, searched for whether this pattern is real. Confirmed:
- **Shopify, Black Friday 2019**: product-recommendation cache expired → 47,000
  concurrent requests hit primary DB in 3s → CPU to 98%, latency 20ms→4,500ms
  → **8-minute outage**, ~$10M lost sales.
- **Facebook, 2010**: cache-invalidation event → every client hammered DB
  simultaneously (public postmortem).
- Confirms **synchronized TTL expiry → thundering herd** is one of the most
  well-documented distributed-systems failure categories, with TTL jitter as
  the standard named fix.
- **Important recalibration**: the real Shopify incident was 8 minutes, not
  infinite. A bounded-but-severe blip (Attempts B/C/E) is actually *more*
  historically accurate than chasing eternal sustain — but it's missing the
  **recurring** property that makes it feel metastable rather than a one-off.

## 5. FINAL VALIDATED DESIGN (build on this — do not redesign again)

**Mechanism**: add real TTL support to `profile`'s memcached writes (it never
had any) — a uniform (no-jitter) TTL causes every cache entry populated in a
batch to expire together, and since the refill *also* writes with the same
uniform TTL, expiry re-synchronizes every cycle. This reproduces the actual
Shopify/Facebook mechanism and is **empirically proven to recur indefinitely**,
not just blip once.

### Live proof (the decisive test — reproduce this pattern for final validation)
Deployed with `PROFILE_CACHE_TTL_SECONDS=25`, `PROFILE_CACHE_TTL_JITTER_SECONDS=0`.
Flushed `memcached-profile` **once**. Sampled `profile`'s `/metrics` every 15s
for ~4 minutes with **zero further manual intervention**:

```
t=+0s    received=190  completed=54   rejected=120
t=+234s  received=625  completed=498  rejected=127
```

`received`/`completed` climbed **continuously across the entire window** —
never flatlined, unlike every prior attempt (B/C/E all went dead-flat within
60-90s). This is only possible if entries keep re-expiring and re-missing on
the ~25s TTL cycle, confirming genuine recurrence. **Zero pod restarts**
across the whole test (`profile`, `frontend`, `mongodb-profile`,
`memcached-profile` all stayed at 0 restarts) — satisfies "all pods stay
Running."

**Mitigation story**: restarting `profile` does nothing (herd resynchronizes
next cycle — pods stay Running throughout anyway, so a "just restart it" agent
wouldn't even see improvement). The actual fix is setting
`PROFILE_CACHE_TTL_JITTER_SECONDS` > 0, which decorrelates future expiries.

### Exact code changes (already made, uncommitted, in the submodule)
Location: `/home/triton/SREGym/SREGym-applications/hotelReservation/`
(submodule of the main `SREGym` repo, remote `origin` =
`https://github.com/SREGym/SREGym-applications.git`, base commit `2b2f9c6`).
Run `git -C SREGym-applications diff` to see the full diff. Summary:

**`services/frontend/server.go`** — added `profileRetryPolicy` (copy of
`search`'s `rateRetryPolicy` pattern): per-attempt gRPC deadline + bounded
retries + backoff, wrapping `s.profileClient.GetProfiles(...)`. New helper
`getProfiles()` replaces the two direct call sites (`searchHandler`,
`recommendHandler`). Env vars: `PROFILE_RPC_TIMEOUT_MS` (default 750),
`PROFILE_RPC_MAX_ATTEMPTS` (default 3), `PROFILE_RPC_INITIAL_BACKOFF_MS`
(default 50), `PROFILE_RPC_BACKOFF_MULTIPLIER` (default 2.0),
`PROFILE_RPC_JITTER` (default 0.2). Also added `frontendMetrics` counters
(currently unused externally — no `/metrics` endpoint wired for frontend yet;
consider adding one, or dropping these counters if not needed for the oracle).

**`services/profile/server.go`** — three additions:
1. `missPacer` type (copy of `rate`'s `requestPacer`): bounded queue +
   token-bucket QPS limiter, but — critically — only invoked in `GetProfiles`
   when `len(profileMap) > 0` (i.e., only when the batch has ≥1 cache miss;
   cache hits never touch it). Env vars: `PROFILE_MONGO_QPS_LIMIT` (default
   20), `PROFILE_MONGO_QUEUE_CAPACITY` (default 32). On rejection, returns
   `status.Error(codes.ResourceExhausted, ...)` — a genuine RPC-level failure
   frontend's retry policy will catch.
2. `/metrics` HTTP endpoint via `serveMetrics()`, port `PROFILE_METRICS_PORT`
   (default 9092): exposes `profile_mongo_qps_limit`,
   `profile_mongo_queue_capacity`, `profile_mongo_queue_depth`,
   `profile_mongo_in_flight`, `profile_miss_batches_received_total`,
   `profile_miss_batches_completed_total`,
   `profile_miss_batches_rejected_total`. **This is the metrics source the
   real oracle should use** (same pattern as
   `sregym/conductor/oracles/search_rate_retry_mitigation.py`, which
   port-forwards directly to the pod rather than going through central
   Prometheus — much lighter and more reliable on this host).
3. `cacheExpiration()` + `cacheTTL`/`cacheTTLJitter` fields: computes the
   `Expiration` value passed to `MemcClient.Set(...)`. Env vars:
   `PROFILE_CACHE_TTL_SECONDS` (default 0 = original forever-cache behavior,
   **must default to 0 so the fault is opt-in via deployment override, not
   baked into the stock image**), `PROFILE_CACHE_TTL_JITTER_SECONDS` (default
   0). This is the load-bearing piece — the queue (#1) and retry policy in
   frontend are secondary realism layers on top of it, not strictly required
   for basic recurrence (validate whether the oracle even needs them, or
   whether TTL alone is sufficient — the live test above had all three active
   together, not isolated).

### Local Docker images already built (verify still present, or rebuild)
```
hotel-reservation-ttl:local        <- current, has ALL changes (TTL + queue + retry)
hotel-reservation-stampede:local   <- has queue + retry, no TTL (Attempt E)
hotel-reservation-retrytest:local  <- has retry only (Attempt C)
hotel-reservation-buildtest:local  <- unmodified baseline (proves build works)
```
Rebuild with: `cd SREGym-applications/hotelReservation && docker build -t
hotel-reservation-ttl:local .` then `kind load docker-image
hotel-reservation-ttl:local --name kind`.

### Current live cluster state (namespace `hotel-reservation`)
Deployed and running RIGHT NOW with the final config:
```
profile deployment:  image=hotel-reservation-ttl:local
  PROFILE_MONGO_QPS_LIMIT=5
  PROFILE_MONGO_QUEUE_CAPACITY=16
  PROFILE_CACHE_TTL_SECONDS=25
  PROFILE_CACHE_TTL_JITTER_SECONDS=0
frontend deployment: image=hotel-reservation-ttl:local
  PROFILE_RPC_TIMEOUT_MS=200
  PROFILE_RPC_MAX_ATTEMPTS=3
  PROFILE_RPC_INITIAL_BACKOFF_MS=50
mongodb-profile: CPU restored to default (limits.cpu=1, requests.cpu=100m)
```
A Wrk2 workload job (`rate=60, connections=60, duration=600s`) was started
against it — may have expired by the time you resume; check
`kubectl get pods -n hotel-reservation -l job-name=wrk2-job` and restart if
needed via the `HotelReservation` app class (see §6).

**Known pre-existing rough edge (unrelated to this work, don't chase it)**:
`recommendation` service intermittently crash-loops on cold start ("no
reachable servers") — a startup-ordering race unrelated to `profile`/cache
work. `mongodb-recommendation` is healthy; ignore or let it self-resolve via
k8s backoff retry.

## 6. Useful scripts/commands (recreate in scratchpad if needed, session-local scratch was wiped between sessions before — don't assume it survives)

**Flush the cache:**
```bash
kubectl run flush-trigger --rm -i --restart=Never --image=busybox \
  -n hotel-reservation --command -- sh -c \
  "printf 'flush_all\r\n' | nc -w3 memcached-profile 11211"
```

**Sample profile's pacer/miss metrics:**
```bash
POD=$(kubectl get pod -n hotel-reservation -l io.kompose.service=profile \
  -o jsonpath='{.items[0].metadata.name}')
kubectl port-forward -n hotel-reservation pod/$POD 15002:9092 &
sleep 1.5 && curl -s http://127.0.0.1:15002/metrics
```

**Sample Mongo's own opcounters (corroborating signal, mongo:4.4.6 has `mongo` shell):**
```bash
POD=$(kubectl get pod -n hotel-reservation -l io.kompose.service=mongodb-profile \
  -o jsonpath='{.items[0].metadata.name}')
kubectl exec -n hotel-reservation "$POD" -- mongo profile-db --quiet --eval \
  'var s=db.serverStatus().opcounters; print(s.query+","+s.command+","+s.getmore)'
```

**Deploy hotel_reservation directly (bypassing Conductor/Prometheus/Jaeger — not
needed for dev-loop testing, only for the final SREGym-integrated test):**
```python
from sregym.service.apps.hotel_reservation import HotelReservation
app = HotelReservation(mount_failure_scripts=False)
app.deploy()
app.create_workload(rate=60, dist="exp", connections=60, duration=600, threads=4)
app.start_workload()
```
Namespace: `hotel-reservation` (from `sregym/service/metadata/hotel-reservation.json`).

**Baseline RPC latency reference** (for picking realistic timeout values):
~7-16ms for a full warm-cache `/hotels` search request via
`kubectl port-forward svc/frontend 15000:5000` + curl. Any timeout should sit
comfortably above this (200ms used, ~15-25x headroom) to avoid false positives
at steady state.

## 7. What's NOT done yet — the actual remaining implementation

Everything above is **infrastructure validation**, not the final SREGym
problem. Still to build, following the `search_rate_retry_collapse` reference
pattern closely (`sregym/conductor/problems/search_rate_retry_collapse.py` +
`sregym/conductor/oracles/search_rate_retry_mitigation.py`):

1. **Decide final fault-injection shape**: does the injector need to build/push
   a custom image as part of `inject_fault()` (unlikely — image should be
   pre-built and referenced, mirroring how `search_rate_retry_collapse` uses
   `deployment_env_overrides` on stock `HOTEL_RESERVATION_APPLICATION_IMAGE`).
   **Open question**: can the TTL/queue/retry code be upstreamed into the
   *canonical* `ghcr.io/sregym/hotel-reservation:latest` image (via a real PR
   to `SREGym-applications`), or must this problem ship/reference its own
   image tag? Check how `search_rate_retry_collapse` and
   `postgres_lock_contention_product_catalog` handled this — likely their app
   changes WERE merged into the canonical image via a companion
   `SREGym-applications` PR. This problem will likely need the same: a PR to
   `SREGym-applications` first (or alongside), then the `SREGym` problem PR
   references the resulting canonical image.
2. **Write `sregym/conductor/problems/cache_ttl_stampede_hotel_reservation.py`**
   (name TBD — avoid leaking "cache" or "TTL" if that counts as leaking the
   fault category per the anti-leak instruction; check how
   `search_rate_retry_collapse` named itself for precedent — it does NOT
   hide the mechanism in the class/file name, only in what's exposed to the
   agent at runtime, so this is probably fine). Structure per
   `search_rate_retry_collapse.py`:
   - `__init__`: build app with `deployment_env_overrides` setting
     `PROFILE_CACHE_TTL_SECONDS` to a short vulnerable value (e.g. 25-60s) and
     `PROFILE_CACHE_TTL_JITTER_SECONDS=0`, PLUS whatever of the queue/retry
     env vars are decided to be part of the "vulnerable" config vs. defaults.
   - `root_cause`: describe honestly — a uniform (no-jitter) TTL on
     `profile`'s hotel-info cache causes synchronized re-expiry; combined with
     no request coalescing on cache miss, this recurs every TTL cycle,
     generating repeated backend overload bursts. Cite the real mechanism
     (Shopify/Facebook-style), not a fictional one.
   - `inject_fault`: start workload, verify a *healthy baseline* first (cache
     warm, near-zero backend load — mirror
     `_establish_healthy_vulnerable_baseline()`), then flush the cache once,
     then **verify recurrence programmatically** before declaring success —
     e.g. poll `/metrics` `profile_miss_batches_received_total` across ≥2 TTL
     cycles and assert it's still climbing (not flatlined) — mirroring
     `_apply_trigger_and_verify_sustaining_loop()`'s hard-fail-if-not-real
     pattern. This is the single most important verification to carry over:
     **don't let `inject_fault` silently succeed on a blip.**
   - `recover_fault`: revert to `PROFILE_CACHE_TTL_JITTER_SECONDS` > 0 (or to
     `PROFILE_CACHE_TTL_SECONDS=0`, whichever is the intended "correct fix" —
     jitter is more realistic/interesting than disabling TTL entirely).
3. **Write the mitigation oracle** (new file, e.g.
   `sregym/conductor/oracles/profile_cache_ttl_mitigation.py`), modeled on
   `search_rate_retry_mitigation.py`: use `profile`'s `/metrics` endpoint
   directly (port-forward, not central Prometheus), require recovery to hold
   across **at least 2 TTL cycles post-fix** (not just an instantaneous
   check) — this is what defeats a naive restart, since restart alone doesn't
   stop recurrence on the next cycle.
4. **Register** in `sregym/conductor/problems/registry.py`.
5. **Test via `cli.py`** per the eval task's checklist (§1): confirm symptoms,
   confirm unmitigated fails, confirm naive restart still fails (should be
   automatic now — restart doesn't touch the TTL config), confirm proper fix
   (add jitter) passes.
6. **Run Stratus** (or another agent) against it, capture real trajectory —
   the previous session's Stratus attempts on the *abandoned* astronomy-shop
   design hit free-tier rate limits (Gemini: 15 RPM; Groq: daily token cap)
   before completing. Consider a small paid credit top-up
   (~$0.10-1.00/run on `gemini-2.5-flash` or similar) rather than fighting
   free tiers again.
7. **Draft the PR** with all four required sections (real-world story,
   simulation approach, runtime behavior, agent behavior), citing Shopify
   2019 / Facebook 2010 as the real-world precedent.
8. **Clean up before final PR**: `git -C SREGym-applications diff` needs to
   become an actual commit/PR to `SREGym-applications` (currently just
   uncommitted local changes); decide whether the queue (`missPacer`) and
   retry policy (`profileRetryPolicy`) are staying in the final design or
   were only needed for the earlier (now-superseded) attempts — re-verify
   whether TTL *alone* (no queue, no retry) still recurs the same way, since
   that would be a simpler, more minimal, easier-to-review app change. This
   was not isolated/tested — worth 10 minutes to check before finalizing.

## 8. Immediate next action for the new chat

Start by running `git -C /home/triton/SREGym status --short` and
`git -C /home/triton/SREGym/SREGym-applications diff --stat` to confirm
nothing drifted since this handoff, then `kubectl get pods -n hotel-reservation`
to confirm the live cluster still reflects §5's state (it may have been torn
down or the workload job expired — redeploy per §6 if so). Then proceed with
§7 item 1 (decide the image/PR strategy) before writing `problem.py`, since
that decision shapes how `inject_fault` references the image.
