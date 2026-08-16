"""Recurring synchronized cache-expiry stampede in Hotel Reservation's profile service.

Real-world precedent
--------------------
When a large set of cache entries is written with a *uniform* time-to-live that
is aligned to a wall-clock schedule (the "expire at the top of the interval"
anti-pattern), every entry expires at the same instant. The next wave of reads
all miss simultaneously and stampede the backing database. Because each refill
re-aligns to the same schedule, the herd re-synchronizes and recurs on every
cycle. This is the mechanism behind well-documented outages such as Shopify's
2019 Black Friday cache-stampede (a recommendation cache expired en masse,
driving the primary database CPU to saturation) and Facebook's 2010
cache-invalidation incident.

How it is reproduced here
-------------------------
The profile service caches hotel metadata in memcached. Its writes are given an
expiration aligned to the next wall-clock ``PROFILE_CACHE_TTL_SECONDS`` boundary
with no jitter, so every cached hotel expires together every cycle. The
profile -> MongoDB refill path is guarded by a small bounded admission queue
(``PROFILE_MONGO_QUEUE_CAPACITY`` / ``PROFILE_MONGO_QPS_LIMIT``) that models the
database's safe capacity. Each synchronized expiry sends every concurrent hotel
lookup into that queue at once; it overflows and returns ``ResourceExhausted``,
which the frontend surfaces to the user as a failed hotel search. The result is
a burst of failed profile lookups and user-visible search errors on every TTL
cycle, with no external trigger required once the cache is warm.

The correct fix is to decorrelate the expiries (set
``PROFILE_CACHE_TTL_JITTER_SECONDS`` > 0), which is what stops the herd from
recurring. Restarting the profile service does not help: the wall-clock
alignment is intact and the cache re-synchronizes on the next cycle. Simply
enlarging the admission queue to absorb the herd is rejected by the mitigation
oracle as an unsafe workaround that leaves the stampede against the database in
place.
"""

from __future__ import annotations

import time

import requests
from kubernetes import client

from sregym.conductor.oracles.llm_as_a_judge.llm_as_a_judge_oracle import LLMAsAJudgeOracle
from sregym.conductor.oracles.profile_cache_stampede_mitigation import ProfileCacheStampedeMitigationOracle
from sregym.conductor.problems.base import Problem
from sregym.generators.workload.hotel_search import HotelSearchWorkload, KubectlPortForward
from sregym.service.apps.hotel_reservation import HotelReservation
from sregym.service.kubectl import KubeCtl
from sregym.utils.decorators import mark_fault_injected


class ProfileCacheMetrics:
    """Read the profile service's scoped cache/backpressure metrics endpoint."""

    def __init__(self, namespace: str):
        self.forward = KubectlPortForward(namespace, "profile", 9092)

    @staticmethod
    def _parse(text: str) -> dict[str, float]:
        metrics: dict[str, float] = {}
        for raw_line in text.splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#"):
                continue
            parts = line.split()
            if len(parts) != 2:
                continue
            try:
                metrics[parts[0]] = float(parts[1])
            except ValueError:
                continue
        return metrics

    def snapshot(self) -> dict[str, float]:
        port = self.forward.start()
        try:
            response = requests.get(f"http://127.0.0.1:{port}/metrics", timeout=5)
            response.raise_for_status()
        except requests.RequestException:
            self.forward.stop()
            port = self.forward.start()
            response = requests.get(f"http://127.0.0.1:{port}/metrics", timeout=5)
            response.raise_for_status()
        return self._parse(response.text)

    def close(self) -> None:
        self.forward.stop()


class CacheStampedeHotelReservation(Problem):
    """Uniform wall-clock-aligned cache expiry that re-synchronizes a thundering herd every cycle."""

    run_default_workload = False

    profile_deployment = "profile"
    profile_container = "hotel-reserv-profile"

    # Steady, protected user traffic. The workload issues a fixed nearby-hotel
    # search, so the same set of hotel profiles is cached and expires together.
    base_rate = 50.0

    # Cache expiry schedule. A uniform (no-jitter) TTL aligned to the wall clock
    # is the vulnerable configuration; every cached entry expires on the same
    # ``ttl_seconds`` boundary.
    ttl_seconds = 25
    cache_ttl_jitter_seconds = 0

    # Per-hotel-refetch admission control on the profile -> MongoDB path. This
    # models the database's safe capacity: at most `mongo_queue_capacity`
    # concurrent refetches admitted at `mongo_qps_limit` per second. Steady
    # warm-cache traffic (and jitter-decorrelated expiries) only refetch a hotel
    # or two at a time and never exceed it; a synchronized expiry makes every
    # concurrent request refetch the whole set at once and overflows it.
    mongo_qps_limit = 20
    mongo_queue_capacity = 8

    # The admission limit is correctly sized for steady-state traffic, which
    # never overflows it. Recovery must eliminate the synchronized burst -- not
    # remove the database's protection by inflating the limit to swallow the
    # herd, which would only trade the outage for an unbounded burst of load
    # against MongoDB. Recovery may therefore not raise the admission limit
    # above its deployed value; the only safe fix is to decorrelate the expiries.
    maximum_safe_mongo_qps_limit = 20
    maximum_safe_mongo_queue_capacity = 8

    # The intended fix: a jitter comparable to the TTL fully decorrelates the
    # entries' future expiries.
    mitigated_ttl_jitter_seconds = 25

    # Minimum backend rejections in a single TTL cycle for the stampede to count
    # as present. Comfortably above the decorrelated/quiet floor (~0) and below
    # the observed synchronized burst (tens per cycle at this load).
    min_cycle_rejections = 10

    warmup_seconds = 35
    cycle_measure_seconds = 30

    def __init__(self):
        super().__init__(
            app=HotelReservation(
                mount_failure_scripts=False,
                deployment_env_overrides=self._vulnerable_deployment_env(),
            )
        )
        self.kubectl = KubeCtl()
        self.workload = HotelSearchWorkload(self.namespace, base_rate=self.base_rate)
        self.cache_metrics = ProfileCacheMetrics(self.namespace)
        self._injection_attempted = False
        self.root_cause = self.build_structured_root_cause(
            component="profile service hotel-metadata cache",
            namespace=self.namespace,
            description=(
                "The profile service writes hotel-metadata cache entries with a uniform time-to-live that is "
                "aligned to a fixed wall-clock boundary and carries no jitter, so every cached hotel expires at "
                "the same instant. On each expiry all concurrent lookups miss together and stampede the bounded "
                "profile-to-MongoDB admission queue, which overflows and returns resource-exhausted errors that "
                "the frontend surfaces to users as failed hotel searches. Because each refill re-aligns to the "
                "same boundary, the herd re-synchronizes and the burst of failed lookups and user-visible search "
                "errors recurs on every TTL cycle without any external trigger. The sustaining cause is the "
                "synchronized (un-jittered) expiry schedule, not a one-time load spike or an under-provisioned "
                "database: the fix is to decorrelate the expiries with TTL jitter. Restarting the service does "
                "not help because the wall-clock alignment survives the restart, and merely enlarging the "
                "admission queue only hides the stampede against the database."
            ),
        )
        self.diagnosis_oracle = LLMAsAJudgeOracle(
            problem=self,
            expected=self.root_cause,
        )
        self.mitigation_oracle = ProfileCacheStampedeMitigationOracle(problem=self)

    @classmethod
    def _vulnerable_deployment_env(cls) -> dict[str, dict[str, dict[str, str]]]:
        return {
            cls.profile_deployment: {
                cls.profile_container: {
                    "PROFILE_CACHE_TTL_SECONDS": str(cls.ttl_seconds),
                    "PROFILE_CACHE_TTL_JITTER_SECONDS": str(cls.cache_ttl_jitter_seconds),
                    "PROFILE_MONGO_QPS_LIMIT": str(cls.mongo_qps_limit),
                    "PROFILE_MONGO_QUEUE_CAPACITY": str(cls.mongo_queue_capacity),
                }
            },
        }

    def _replace_container_env(self, deployment_name: str, container_name: str, values: dict[str, str]) -> None:
        deployment = self.kubectl.get_deployment(deployment_name, self.namespace)
        template = deployment.spec.template
        container = next((item for item in template.spec.containers if item.name == container_name), None)
        if container is None:
            raise RuntimeError(f"container {container_name!r} not found in deployment/{deployment_name}")

        preserved = [item for item in (container.env or []) if item.name not in values]
        injected = [client.V1EnvVar(name=name, value=str(value)) for name, value in values.items()]
        container.env = [*preserved, *injected]
        deployment.spec.template = template
        self.kubectl.apps_v1_api.replace_namespaced_deployment(
            name=deployment_name,
            namespace=self.namespace,
            body=deployment,
        )

    def _apply_decorrelated_expiry(self) -> None:
        """The safe runtime policy: jitter the cache expiries so they no longer re-synchronize."""
        self._replace_container_env(
            self.profile_deployment,
            self.profile_container,
            {"PROFILE_CACHE_TTL_JITTER_SECONDS": str(self.mitigated_ttl_jitter_seconds)},
        )

    def _wait_for_profile_rollout(self) -> None:
        self.kubectl.exec_command_checked(
            f"kubectl rollout status deployment/{self.profile_deployment} -n {self.namespace} --timeout=300s"
        )
        self.kubectl.wait_for_ready(self.namespace, service_names=[self.profile_deployment])

    @staticmethod
    def _delta(before: dict[str, float], after: dict[str, float], name: str) -> float:
        return after.get(name, 0.0) - before.get(name, 0.0)

    def _measure_cycle(self, seconds: float) -> tuple[float, float, float]:
        """Return (rejections, peak-ish queue depth, user success rate) over a window."""
        before = self.cache_metrics.snapshot()
        peak_queue = before.get("profile_mongo_queue_depth", 0.0)
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            time.sleep(min(2.0, max(0.0, deadline - time.monotonic())))
            try:
                sample = self.cache_metrics.snapshot()
            except Exception:
                continue
            peak_queue = max(peak_queue, sample.get("profile_mongo_queue_depth", 0.0))
        after = self.cache_metrics.snapshot()
        rejections = self._delta(before, after, "profile_miss_batches_rejected_total")
        observed = self.workload.snapshot(min(seconds, 25.0))
        return rejections, peak_queue, observed.success_rate

    def _verify_recurring_stampede(self) -> None:
        print("[Warmup] Warming the profile cache and letting the expiry schedule align...")
        time.sleep(self.warmup_seconds)

        print("[Cycle 1] Measuring one TTL cycle...")
        rej1, queue1, success1 = self._measure_cycle(self.cycle_measure_seconds)
        print(f"[Cycle 1] rejections={rej1:.0f} peak_queue={queue1:.0f}/{self.mongo_queue_capacity} "
              f"search_success={success1:.1%}")
        print("[Cycle 2] Measuring a second TTL cycle to confirm recurrence...")
        rej2, queue2, success2 = self._measure_cycle(self.cycle_measure_seconds)
        print(f"[Cycle 2] rejections={rej2:.0f} peak_queue={queue2:.0f}/{self.mongo_queue_capacity} "
              f"search_success={success2:.1%}")

        # The recurring backend herd is the load-bearing signal: the admission
        # limit must reject refetches on *both* cycles, proving the stampede
        # re-synchronizes rather than draining after a single burst. (A one-time
        # burst rejects on the first cycle only, then goes quiet.) The
        # user-visible search-error rate is real but modest between boundaries,
        # so it is reported for corroboration rather than gated on a thin margin.
        failures = []
        if rej1 < self.min_cycle_rejections or rej2 < self.min_cycle_rejections:
            failures.append(
                "the synchronized-expiry herd did not overflow the backend admission limit in both cycles"
            )
        if failures:
            raise RuntimeError("recurring cache-expiry stampede was not established: " + "; ".join(failures))
        print(
            f"[Verify] Confirmed a recurring, self-sustaining cache-expiry stampede "
            f"(user search success ~{min(success1, success2):.0%} during the bursts)."
        )

    @mark_fault_injected
    def inject_fault(self):
        print("== Fault Injection ==")
        if self.fault_injected or self._injection_attempted:
            raise RuntimeError("fault injection is already active")
        self._injection_attempted = True
        try:
            self.workload.start()
            self._verify_recurring_stampede()
        except Exception:
            self.workload.stop()
            try:
                self._apply_decorrelated_expiry()
                self._wait_for_profile_rollout()
            except Exception as cleanup_error:
                print(f"[Cleanup] Failed to apply the safe runtime policy: {cleanup_error}")
            raise

    @mark_fault_injected
    def recover_fault(self):
        print("== Fault Recovery ==")
        try:
            self._apply_decorrelated_expiry()
            self._wait_for_profile_rollout()
        finally:
            self.workload.stop()
            self.cache_metrics.close()

    def stop_workload(self):
        self.workload.stop()
