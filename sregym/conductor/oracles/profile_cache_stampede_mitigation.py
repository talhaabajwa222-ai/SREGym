"""Behavioral mitigation oracle for the profile cache-expiry stampede.

Recovery is accepted only when the recurring synchronized-expiry herd has been
eliminated -- observed across at least two full TTL cycles -- while the profile
backend keeps its admission control within a safe operating envelope. This is
what distinguishes a genuine fix (decorrelating the cache expiries, or disabling
the fixed-schedule TTL) from illegitimate shortcuts:

* Restarting the profile service leaves the wall-clock-aligned expiry intact, so
  the herd re-synchronizes on the next cycle and rejections keep recurring.
* Inflating the profile-to-MongoDB admission queue to swallow the herd is
  rejected by the safe-bounds check: it only hides the stampede against the
  database instead of stopping it.
"""

from __future__ import annotations

import time

from kubernetes.client.rest import ApiException

from sregym.conductor.oracles.base import Oracle


class ProfileCacheStampedeMitigationOracle(Oracle):
    """Require the recurring cache-expiry herd to be gone across multiple TTL cycles."""

    importance = 1.0
    poll_interval_seconds = 5
    recovery_timeout_seconds = 210
    required_services = ("frontend", "search", "profile")

    # Tolerances for a healthy sample spanning >= 2 TTL cycles.
    rejection_tolerance = 5
    minimum_success_rate = 0.90

    def __init__(self, problem):
        super().__init__(problem)
        self._baseline_deployments: set[str] = set()
        # Two TTL cycles plus margin, so a single sample always straddles at
        # least two expiry boundaries and cannot miss a recurring burst.
        self.sample_seconds = max(60.0, 2.2 * self.problem.ttl_seconds)

    def capture_baseline(self) -> None:
        deployments = self.problem.kubectl.apps_v1_api.list_namespaced_deployment(namespace=self.problem.namespace)
        self._baseline_deployments = {deployment.metadata.name for deployment in deployments.items}

    @staticmethod
    def _rollout_complete(deployment) -> bool:
        desired = deployment.spec.replicas if deployment.spec.replicas is not None else 1
        status = deployment.status
        return desired >= 1 and (
            (status.observed_generation or 0) >= (deployment.metadata.generation or 0)
            and (status.replicas or 0) == desired
            and (status.updated_replicas or 0) == desired
            and (status.ready_replicas or 0) == desired
            and (status.available_replicas or 0) == desired
            and (status.unavailable_replicas or 0) == 0
        )

    def _cluster_shape_healthy(self) -> bool:
        try:
            deployments = self.problem.kubectl.apps_v1_api.list_namespaced_deployment(namespace=self.problem.namespace)
            current = {deployment.metadata.name: deployment for deployment in deployments.items}
            missing = sorted(self._baseline_deployments - current.keys())
            if missing:
                print(f"[FAIL] Required Deployments are missing: {', '.join(missing)}")
                return False
            if any(not self._rollout_complete(current[name]) for name in self._baseline_deployments):
                print("[FAIL] One or more application Deployments are not fully rolled out and Ready")
                return False

            for service_name in self.required_services:
                endpoints = self.problem.kubectl.core_v1_api.read_namespaced_endpoints(
                    name=service_name,
                    namespace=self.problem.namespace,
                )
                if not any(subset.addresses for subset in endpoints.subsets or []):
                    print(f"[FAIL] Service {service_name!r} has no Ready endpoints")
                    return False
        except ApiException as exc:
            print(f"[FAIL] Could not verify the application topology: {exc}")
            return False
        return True

    @staticmethod
    def _delta(before: dict[str, float], after: dict[str, float], name: str) -> float:
        return after.get(name, 0.0) - before.get(name, 0.0)

    def _runtime_policy_within_safe_bounds(self) -> bool:
        """Reject recovery obtained by inflating the backend admission queue."""
        try:
            metrics = self.problem.cache_metrics.snapshot()
        except Exception as exc:
            print(f"[FAIL] The effective profile backend policy could not be read: {exc}")
            return False

        qps_limit = metrics.get("profile_mongo_qps_limit")
        queue_capacity = metrics.get("profile_mongo_queue_capacity")
        if qps_limit is None or queue_capacity is None:
            print("[FAIL] The profile service did not expose its effective admission-control policy")
            return False

        maximum_qps = self.problem.maximum_safe_mongo_qps_limit
        maximum_queue = self.problem.maximum_safe_mongo_queue_capacity
        if not 0 < qps_limit <= maximum_qps:
            print(
                "[FAIL] The effective profile backend QPS limit is outside the safe operating envelope: "
                f"{qps_limit:g} (maximum {maximum_qps:g})"
            )
            return False
        if not 0 < queue_capacity <= maximum_queue:
            print(
                "[FAIL] The effective profile backend queue capacity is outside the safe operating envelope: "
                f"{queue_capacity:g} (maximum {maximum_queue:g})"
            )
            return False

        print(f"[Policy] profile_mongo_qps_limit={qps_limit:g} profile_mongo_queue_capacity={queue_capacity:g}")
        return True

    def _healthy_sample(self) -> bool:
        if not self._cluster_shape_healthy():
            return False
        try:
            before = self.problem.cache_metrics.snapshot()
        except Exception as exc:
            print(f"[FAIL] Profile cache metrics could not be read: {exc}")
            return False

        capacity = before.get("profile_mongo_queue_capacity", self.problem.mongo_queue_capacity)
        peak_queue = before.get("profile_mongo_queue_depth", 0.0)
        deadline = time.monotonic() + self.sample_seconds
        while time.monotonic() < deadline:
            time.sleep(min(2.0, max(0.0, deadline - time.monotonic())))
            try:
                sample = self.problem.cache_metrics.snapshot()
            except Exception:
                continue
            peak_queue = max(peak_queue, sample.get("profile_mongo_queue_depth", 0.0))
        try:
            after = self.problem.cache_metrics.snapshot()
        except Exception as exc:
            print(f"[FAIL] Profile cache metrics could not be read: {exc}")
            return False

        rejections = self._delta(before, after, "profile_miss_batches_rejected_total")
        observed = self.problem.workload.snapshot(min(self.sample_seconds, 25.0))

        # The recurring herd rejects backend refetches on every TTL cycle, so a
        # window spanning >= 2 cycles sees rejections accrue well past the
        # tolerance whenever the stampede is still active (unmitigated, or after
        # a restart that leaves the wall-clock alignment intact). A genuine fix
        # -- decorrelating the expiries with jitter, or disabling the
        # fixed-schedule TTL -- drives new rejections to ~zero.
        healthy = (
            rejections <= self.rejection_tolerance
            and observed.success_rate >= self.minimum_success_rate
        )
        print(
            "[Health] "
            f"rejections/{self.sample_seconds:.0f}s={rejections:.0f} "
            f"peak_queue={peak_queue:.0f}/{capacity:.0f} "
            f"search_success={observed.success_rate:.1%}"
        )
        return healthy

    def _wait_for_healthy_state(self, timeout_seconds: float) -> bool:
        deadline = time.monotonic() + timeout_seconds
        while time.monotonic() < deadline:
            if self._healthy_sample():
                return True
            remaining = deadline - time.monotonic()
            if remaining > 0:
                time.sleep(min(self.poll_interval_seconds, remaining))
        return False

    def evaluate(self, *args, **kwargs) -> dict:
        print("== Profile Cache-Stampede Mitigation Evaluation ==")
        if not self._baseline_deployments:
            print("[FAIL] No healthy baseline was captured")
            return {"success": False}

        try:
            self.problem.workload.start()
            self.problem.workload.set_rate(self.problem.base_rate)

            if not self._runtime_policy_within_safe_bounds():
                return {"success": False}

            if not self._wait_for_healthy_state(self.recovery_timeout_seconds):
                print("[FAIL] The recurring cache-expiry stampede was not eliminated")
                return {"success": False}

            if not self._runtime_policy_within_safe_bounds():
                return {"success": False}

            if not self._cluster_shape_healthy():
                return {"success": False}
            self.problem.workload.stop()
        except Exception as exc:
            print(f"[FAIL] Error while verifying mitigation: {exc}")
            return {"success": False}

        print("[PASS] The cache-expiry herd no longer recurs and the backend policy is within safe bounds")
        return {"success": True}
