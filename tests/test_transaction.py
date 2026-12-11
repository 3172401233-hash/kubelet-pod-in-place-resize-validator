import unittest
from concurrent.futures import ThreadPoolExecutor

from pod_resize_validator.config import ValidatorConfig
from pod_resize_validator.coordinator import ResizeCoordinator
from pod_resize_validator.errors import GenerationFenceRejected, InvalidResizeRequest
from pod_resize_validator.models import (
    ContainerFault,
    FaultScript,
    OutcomeStatus,
    ResizeRequest,
    UpdateCommand,
)
from pod_resize_validator.naive import TARGET_NEW, TARGET_OLD, resource_config
from pod_resize_validator.units import ResourceSpec, mib


def build_coordinator(
    *,
    capacity: ResourceSpec | None = None,
) -> tuple[ResizeCoordinator, dict]:
    coordinator = ResizeCoordinator(ValidatorConfig())
    coordinator.register_node(
        "node-a",
        capacity or ResourceSpec(100_000, mib(1_048_576)),
    )
    profiles = dict(TARGET_OLD)
    coordinator.register_pod("web", "node-a", profiles, namespace="test", name="web")
    return coordinator, profiles


def request_for(coordinator: ResizeCoordinator, *, request_id: str = "req-1") -> ResizeRequest:
    return ResizeRequest(
        request_id=request_id,
        pod_id="web",
        target_profiles=TARGET_NEW,
        created_at=coordinator.clock.now,
        deadline_seconds=2.0,
        base_seq=coordinator.pods["web"].active_seq,
    )


class TransactionTest(unittest.TestCase):
    def test_successful_resize_converges_all_views_to_one_generation(self) -> None:
        coordinator, _ = build_coordinator()
        outcome = coordinator.resize(request_for(coordinator))
        self.assertEqual(outcome.status, OutcomeStatus.COMMITTED)
        self.assertTrue(outcome.within_deadline)
        self.assertLessEqual(outcome.duration_s, 2.0)
        self.assertTrue(all(item.succeeded for item in outcome.container_results))
        self.assertEqual(coordinator.verify_convergence("web"), [])

        pod = coordinator.pods["web"]
        self.assertEqual(pod.active_seq, 2)
        for name, expected in TARGET_NEW.items():
            state = coordinator.cgroups.get(f"web/{name}")
            self.assertEqual(state.generation_seq, 2)
            self.assertEqual(state.actual, expected)
        view = coordinator.scheduler_views["web"]
        self.assertEqual(view.generation_seq, 2)
        self.assertEqual(view.request_total, TARGET_NEW["app"].requests + TARGET_NEW["sidecar"].requests)
        checkpoint = coordinator.checkpoints.latest("web")
        self.assertIsNotNone(checkpoint)
        self.assertEqual(checkpoint.phase.value, "committed")
        self.assertEqual(checkpoint.active_generation_seq, 2)

    def test_resize_must_include_every_container(self) -> None:
        coordinator, _ = build_coordinator()
        incomplete = dict(TARGET_NEW)
        incomplete.pop("sidecar")
        request = ResizeRequest(
            request_id="incomplete",
            pod_id="web",
            target_profiles=incomplete,
            created_at=coordinator.clock.now,
            base_seq=1,
        )
        with self.assertRaises(InvalidResizeRequest):
            coordinator.resize(request)
        self.assertEqual(coordinator.verify_convergence("web"), [])

    def test_capacity_infeasible_resize_is_rejected_without_partial_state(self) -> None:
        coordinator, _ = build_coordinator(
            capacity=ResourceSpec(3_000, mib(6_000))
        )
        expanded = {
            "app": resource_config(5_000, 8_192, 8_000, 16_384),
            "sidecar": resource_config(1_000, 2_048, 2_000, 4_096),
        }
        request = ResizeRequest(
            request_id="too-big",
            pod_id="web",
            target_profiles=expanded,
            created_at=coordinator.clock.now,
            base_seq=1,
        )
        outcome = coordinator.resize(request)
        self.assertEqual(outcome.status, OutcomeStatus.REJECTED)
        pod = coordinator.pods["web"]
        self.assertEqual(pod.active_seq, 1)
        self.assertIsNone(pod.transaction_id)
        self.assertEqual(coordinator.verify_convergence("web"), [])
        self.assertEqual(len(coordinator.pending_updates), 0)

    def test_partial_failure_rolls_back_and_fences_late_candidate(self) -> None:
        coordinator, _ = build_coordinator()
        script = FaultScript(
            faults={
                "sidecar": ContainerFault(
                    fail_attempts=3,
                    error="sidecar cgroup write failed",
                    latency_s=0.01,
                )
            },
            max_attempts=3,
            retry_backoff_s=0.01,
        )
        outcome = coordinator.resize(request_for(coordinator, request_id="fail-1"), script)
        self.assertEqual(outcome.status, OutcomeStatus.ROLLED_BACK)
        self.assertTrue(outcome.within_deadline)
        self.assertLess(outcome.duration_s, 2.0)
        self.assertEqual(coordinator.verify_convergence("web"), [])

        pod = coordinator.pods["web"]
        self.assertEqual(pod.active_seq, 3)
        for name, expected in TARGET_OLD.items():
            state = coordinator.cgroups.get(f"web/{name}")
            self.assertEqual(state.generation_seq, 3)
            self.assertEqual(state.actual, expected)

        checkpoint = coordinator.checkpoints.latest("web")
        assert checkpoint is not None
        delayed = coordinator.cgroups.apply(
            UpdateCommand(
                command_id="late-candidate",
                receipt_id="late-receipt",
                transaction_id=outcome.transaction_id,
                pod_id="web",
                container_id="web/sidecar",
                container_name="sidecar",
                generation_seq=checkpoint.candidate_seq or 2,
                fence_token=checkpoint.candidate_fence_token or "",
                resources=TARGET_NEW["sidecar"],
                attempt=99,
                created_at=coordinator.clock.now,
            )
        )
        self.assertTrue(delayed.fence_rejected)

        initial_checkpoint = next(
            record
            for record in coordinator.checkpoints.records()
            if record.pod_id == "web" and record.phase.value == "active_committed"
        )
        with self.assertRaises(GenerationFenceRejected):
            coordinator.replay_checkpoint(initial_checkpoint)

    def test_transient_failure_retries_and_commits(self) -> None:
        coordinator, _ = build_coordinator()
        script = FaultScript(
            faults={"sidecar": ContainerFault(fail_attempts=1, latency_s=0.01)},
            max_attempts=3,
            retry_backoff_s=0.01,
        )
        outcome = coordinator.resize(request_for(coordinator), script)
        self.assertEqual(outcome.status, OutcomeStatus.COMMITTED)
        sidecar = next(item for item in outcome.container_results if item.container_name == "sidecar")
        self.assertEqual(sidecar.attempts, 2)
        self.assertEqual(coordinator.verify_convergence("web"), [])

    def test_restart_before_commit_recovers_then_retry_converges(self) -> None:
        coordinator, _ = build_coordinator()
        script = FaultScript(restart_at_s=0.03, extra_latency_s={"sidecar": 0.1})
        first = coordinator.resize(request_for(coordinator, request_id="restart-1"), script)
        self.assertEqual(first.status, OutcomeStatus.ROLLED_BACK)
        self.assertEqual(first.restart_count, 1)
        self.assertEqual(coordinator.verify_convergence("web"), [])

        retry = ResizeRequest(
            request_id="restart-2",
            pod_id="web",
            target_profiles=TARGET_NEW,
            created_at=coordinator.clock.now,
            base_seq=coordinator.pods["web"].active_seq,
        )
        second = coordinator.resize(retry)
        self.assertEqual(second.status, OutcomeStatus.COMMITTED)
        self.assertEqual(coordinator.verify_convergence("web"), [])
        self.assertLess(second.completed_at - first.started_at, 2.0)

    def test_stale_base_generation_is_rejected(self) -> None:
        coordinator, _ = build_coordinator()
        coordinator.resize(request_for(coordinator))
        stale = ResizeRequest(
            request_id="stale-base",
            pod_id="web",
            target_profiles=TARGET_NEW,
            created_at=coordinator.clock.now,
            base_seq=1,
        )
        with self.assertRaises(GenerationFenceRejected):
            coordinator.resize(stale)

    def test_concurrent_registrations_preserve_capacity_invariant(self) -> None:
        coordinator = ResizeCoordinator(ValidatorConfig(max_pods=64))
        coordinator.register_node("node-concurrent", ResourceSpec(100_000, mib(1_048_576)))

        def register(index: int) -> str:
            pod_id = f"concurrent-{index:03d}"
            profile = {
                "worker": resource_config(10, 64, 20, 128),
            }
            coordinator.register_pod(pod_id, "node-concurrent", profile)
            return pod_id

        with ThreadPoolExecutor(max_workers=8) as executor:
            pod_ids = list(executor.map(register, range(32)))
        self.assertEqual(len(pod_ids), 32)
        self.assertEqual(coordinator.ledger.audit(), [])
        self.assertEqual(coordinator.verify_convergence(), [])


if __name__ == "__main__":
    unittest.main()
