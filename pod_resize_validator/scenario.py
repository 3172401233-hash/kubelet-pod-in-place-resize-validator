from __future__ import annotations

import tempfile
from pathlib import Path
from typing import Any

from .checkpoint import CheckpointStore
from .config import ValidatorConfig
from .coordinator import ResizeCoordinator
from .errors import CapacityInfeasible, GenerationFenceRejected
from .models import ContainerFault, FaultScript, ResizeRequest, UpdateCommand
from .naive import (
    INTRUDER,
    NODE_ALLOCATABLE,
    TARGET_NEW,
    TARGET_OLD,
    UNAFFFECTED,
)


def build_incident_coordinator(config: ValidatorConfig | None = None) -> ResizeCoordinator:
    config = config or ValidatorConfig()
    coordinator = ResizeCoordinator(config)
    coordinator.register_node("node-a", NODE_ALLOCATABLE)
    for pod_id, profiles in UNAFFFECTED.items():
        coordinator.register_pod(pod_id, "node-a", profiles, name=pod_id)
    coordinator.register_pod(
        "web",
        "node-a",
        TARGET_OLD,
        namespace="checkout",
        name="web",
    )
    return coordinator


def _admission_probe(
    coordinator: ResizeCoordinator,
    pod_id: str,
    request,
) -> dict[str, Any]:
    try:
        coordinator.ledger.admit_pod(
            "node-a",
            pod_id,
            999,
            request,
            now=coordinator.clock.now,
        )
    except CapacityInfeasible as exc:
        return {"admitted": False, "reason": str(exc)}
    # The probe uses a unique id and a successful direct ledger insertion is
    # removed so it does not become a hidden workload record.
    coordinator.ledger.reservations.pop(("node-a", pod_id))
    return {"admitted": True, "reason": ""}


def run_incident_scenario(config: ValidatorConfig | None = None) -> dict[str, Any]:
    """Safe replay of the stated interleaving and capacity admission gate."""

    config = config or ValidatorConfig()
    coordinator = build_incident_coordinator(config)

    first_request = ResizeRequest(
        request_id="incident-restart-001",
        pod_id="web",
        target_profiles=TARGET_NEW,
        created_at=coordinator.clock.now,
        deadline_seconds=config.deadline_seconds,
        base_seq=1,
        reason="memory and CPU contraction with delayed sidecar",
    )
    interrupted_script = FaultScript(
        restart_at_s=0.05,
        extra_latency_s={"sidecar": 0.12},
    )
    interrupted = coordinator.resize(first_request, interrupted_script)
    interrupted_convergence = coordinator.verify_convergence("web")

    blocked_during_generation = _admission_probe(
        coordinator,
        "burst-blocked-during-resize",
        INTRUDER.requests,
    )

    retry_request = ResizeRequest(
        request_id="incident-converge-002",
        pod_id="web",
        target_profiles=TARGET_NEW,
        created_at=coordinator.clock.now,
        deadline_seconds=config.deadline_seconds,
        base_seq=coordinator.pods["web"].active_seq,
        reason="retry after checkpoint-recovery rollback",
    )
    converged = coordinator.resize(
        retry_request,
        FaultScript(extra_latency_s={"sidecar": 0.025}),
    )
    web_issues = coordinator.verify_convergence("web")

    burst_registration_error: str | None = None
    burst_registered = False
    try:
        coordinator.register_pod(
            "burst",
            "node-a",
            {"worker": INTRUDER},
            namespace="batch",
            name="burst-admission",
        )
        burst_registered = True
    except CapacityInfeasible as exc:
        burst_registration_error = str(exc)

    all_issues = coordinator.audit()
    node_snapshot = coordinator.ledger.snapshot()["nodes"]["node-a"]
    final_reserved = node_snapshot["reserved"]

    passed = (
        interrupted.status.value == "rolled_back"
        and interrupted.restart_count == 1
        and not interrupted_convergence
        and blocked_during_generation["admitted"] is False
        and converged.status.value == "committed"
        and converged.within_deadline
        and not web_issues
        and burst_registered
        and burst_registration_error is None
        and not all_issues
        and converged.duration_s <= config.deadline_seconds
        and coordinator.memory_within_caps()
    )

    return {
        "schema": "pod-resize-incident-replay/1",
        "passed": passed,
        "summary": {
            "interrupted_outcome": interrupted.to_dict(),
            "converged_outcome": converged.to_dict(),
            "admission_blocked_while_generation_incomplete": blocked_during_generation,
            "burst_admitted_after_full_convergence": burst_registered,
            "burst_registration_error": burst_registration_error,
            "final_node_reserved": final_reserved,
            "node_allocatable": NODE_ALLOCATABLE.to_dict(),
            "invariant_issues": all_issues,
        },
        "checks": {
            "restart_before_commit_rolls_back": interrupted.status.value == "rolled_back",
            "partial_main_sidecar_state_reconciled": not interrupted_convergence,
            "wrong_pod_admission_blocked": blocked_during_generation["admitted"] is False,
            "all_containers_converge_to_new_generation": converged.status.value == "committed"
            and not web_issues,
            "capacity_consistent_after_commit": not all_issues,
            "completion_within_2_seconds": converged.duration_s <= config.deadline_seconds,
            "memory_caps_respected": coordinator.memory_within_caps(),
        },
        "memory": coordinator.memory_usage(),
    }


def run_rollback_restart_drill(config: ValidatorConfig | None = None) -> dict[str, Any]:
    """Fail one container, roll back, persist checkpoint, restart, and fence."""

    config = config or ValidatorConfig()
    coordinator = build_incident_coordinator(config)
    request = ResizeRequest(
        request_id="rollback-drill-001",
        pod_id="web",
        target_profiles=TARGET_NEW,
        created_at=coordinator.clock.now,
        deadline_seconds=config.deadline_seconds,
        base_seq=1,
        reason="sidecar persistent failure",
    )
    script = FaultScript(
        faults={
            "sidecar": ContainerFault(
                fail_attempts=config.max_update_attempts,
                error="sidecar cgroup manager timeout",
                latency_s=0.02,
            )
        },
        max_attempts=config.max_update_attempts,
        retry_backoff_s=config.retry_backoff_seconds,
    )
    outcome = coordinator.resize(request, script)
    rollback_issues = coordinator.verify_convergence("web")
    blocked_after_failure = _admission_probe(
        coordinator,
        "burst-blocked-after-rollback",
        INTRUDER.requests,
    )

    with tempfile.TemporaryDirectory(prefix="pod-resize-checkpoint-") as directory:
        checkpoint_path = Path(directory) / "checkpoint.json"
        coordinator.checkpoints.write_file(checkpoint_path)

        restored = ResizeCoordinator(
            config,
            clock=coordinator.clock,
            ledger=coordinator.ledger,
            cgroups=coordinator.cgroups,
            checkpoints=CheckpointStore.read_file(checkpoint_path, config),
        )
        recovery_actions = restored.recover_all()
        restart_issues = restored.verify_convergence("web")

        initial_checkpoint = next(
            record
            for record in coordinator.checkpoints.records()
            if record.pod_id == "web"
            and record.phase.value == "active_committed"
        )
        stale_checkpoint_rejected = False
        stale_checkpoint_error: str | None = None
        try:
            restored.replay_checkpoint(initial_checkpoint)
        except GenerationFenceRejected as exc:
            stale_checkpoint_rejected = True
            stale_checkpoint_error = str(exc)

        latest_checkpoint = coordinator.checkpoints.latest("web")
        assert latest_checkpoint is not None and latest_checkpoint.candidate_seq is not None
        delayed_command = UpdateCommand(
            command_id="delayed-candidate-command",
            receipt_id="delayed-candidate-receipt",
            transaction_id=outcome.transaction_id,
            pod_id="web",
            container_id="web/sidecar",
            container_name="sidecar",
            generation_seq=latest_checkpoint.candidate_seq,
            fence_token=latest_checkpoint.candidate_fence_token or "",
            resources=TARGET_NEW["sidecar"],
            attempt=99,
            created_at=coordinator.clock.now,
            delay_s=0.0,
        )
        delayed_receipt = coordinator.cgroups.apply(delayed_command)
        stale_command_rejected = delayed_receipt.fence_rejected

        restored_pod = restored.pods["web"]
        final_container_states = {
            name: coordinator.cgroups.get(f"web/{name}")
            for name in ("app", "sidecar")
        }
        configs_restored = all(
            state.actual == TARGET_OLD[name]
            and state.generation_seq == restored_pod.active_seq
            for name, state in final_container_states.items()
        )
        blocked_after_restart = _admission_probe(
            restored,
            "burst-blocked-after-restart",
            INTRUDER.requests,
        )
        violations = restored.audit()
        memory = restored.memory_usage()
        within_memory_caps = restored.memory_within_caps()

    passed = (
        outcome.status.value == "rolled_back"
        and outcome.within_deadline
        and not rollback_issues
        and blocked_after_failure["admitted"] is False
        and bool(recovery_actions)
        and not restart_issues
        and stale_checkpoint_rejected
        and stale_command_rejected
        and configs_restored
        and blocked_after_restart["admitted"] is False
        and not violations
        and within_memory_caps
    )

    return {
        "schema": "pod-resize-rollback-restart-drill/1",
        "passed": passed,
        "summary": {
            "outcome": outcome.to_dict(),
            "recovery_actions": recovery_actions,
            "rollback_issues": rollback_issues,
            "restart_issues": restart_issues,
            "admission_blocked_after_rollback": blocked_after_failure,
            "admission_blocked_after_restart": blocked_after_restart,
            "stale_checkpoint_rejected": stale_checkpoint_rejected,
            "stale_checkpoint_error": stale_checkpoint_error,
            "stale_candidate_command_rejected": stale_command_rejected,
            "configs_restored_to_last_runnable": configs_restored,
            "final_active_generation_seq": restored_pod.active_seq,
            "violations": violations,
        },
        "checks": {
            "failed_resize_rolls_back_all_containers": outcome.status.value == "rolled_back",
            "rollback_within_2_seconds": outcome.duration_s <= config.deadline_seconds,
            "checkpoint_file_restart_converges": not restart_issues,
            "stale_checkpoint_cannot_reactivate_old_generation": stale_checkpoint_rejected,
            "delayed_candidate_cgroup_command_fenced": stale_command_rejected,
            "node_capacity_remains_on_runnable_generation": not violations,
            "memory_caps_respected": within_memory_caps,
        },
        "memory": memory,
    }
