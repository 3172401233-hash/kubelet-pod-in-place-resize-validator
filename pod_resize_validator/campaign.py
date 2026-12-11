from __future__ import annotations

import random
from dataclasses import replace
from typing import Any

from .config import ValidatorConfig
from .coordinator import ResizeCoordinator
from .models import ContainerFault, FaultScript, OutcomeStatus, ResizeRequest
from .naive import resource_config
from .units import ResourceSpec, mib


def percentile(samples: list[float], ratio: float) -> float:
    if not samples:
        return 0.0
    ordered = sorted(samples)
    index = max(0, min(len(ordered) - 1, int(ratio * len(ordered)) - 1))
    return round(ordered[index], 6)


def _target_generations() -> list[tuple[str, dict[str, Any]]]:
    return [
        (
            "baseline",
            {
                "app": resource_config(1_000, 1_024, 2_000, 2_048),
                "sidecar": resource_config(200, 256, 500, 512),
            },
        ),
        (
            "expanded",
            {
                "app": resource_config(1_400, 1_536, 2_400, 2_560),
                "sidecar": resource_config(300, 384, 700, 768),
            },
        ),
        (
            "contracted",
            {
                "app": resource_config(700, 768, 1_400, 1_024),
                "sidecar": resource_config(150, 192, 350, 384),
            },
        ),
    ]


def run_campaign(
    config: ValidatorConfig | None = None,
    *,
    count: int | None = None,
    terminal_faults: int | None = None,
) -> dict[str, Any]:
    base_config = config or ValidatorConfig()
    iteration_count = count if count is not None else base_config.campaign_count
    terminal_count = (
        terminal_faults
        if terminal_faults is not None
        else base_config.terminal_fault_count
    )
    if terminal_count > iteration_count:
        raise ValueError("terminal_faults cannot exceed campaign count")
    config = replace(
        base_config,
        campaign_count=iteration_count,
        terminal_fault_count=terminal_count,
    )
    config.validate()

    coordinator = ResizeCoordinator(config)
    node_id = "node-campaign"
    coordinator.register_node(node_id, ResourceSpec(200_000, mib(1_048_576)))

    background_pod_ids: list[str] = []
    background_container_checks = 0
    for index in range(12):
        pod_id = f"bg-{index:02d}"
        background_pod_ids.append(pod_id)
        if index % 2 == 0:
            profiles = {
                "worker": resource_config(
                    100 + index * 10,
                    128 + index * 8,
                    200 + index * 10,
                    256 + index * 8,
                )
            }
            background_container_checks += 1
        else:
            profiles = {
                "worker": resource_config(
                    100 + index * 10,
                    128 + index * 8,
                    200 + index * 10,
                    256 + index * 8,
                ),
                "side": resource_config(
                    40 + index * 2,
                    64 + index * 4,
                    80 + index * 2,
                    128 + index * 4,
                ),
            }
            background_container_checks += 2
        coordinator.register_pod(pod_id, node_id, profiles, name=pod_id)

    target_pod = "resize-target"
    generations = _target_generations()
    initial_profiles = generations[0][1]
    coordinator.register_pod(
        target_pod,
        node_id,
        initial_profiles,
        namespace="resize-lab",
        name="order-processor",
    )

    rng = random.Random(config.seed)
    terminal_positions = set(
        rng.sample(range(iteration_count), terminal_count)
    ) if terminal_count else set()

    successful_intents = 0
    terminal_rollbacks = 0
    interrupted_recoveries = 0
    transient_retries = 0
    deadline_violations = 0
    unexpected_statuses: list[dict[str, Any]] = []
    violation_samples: list[dict[str, Any]] = []
    successful_durations: list[float] = []
    all_outcome_durations: list[float] = []
    restart_count_total = 0

    for index in range(iteration_count):
        _generation_name, target_profiles = generations[index % len(generations)]
        current_seq = coordinator.pods[target_pod].active_seq
        request = ResizeRequest(
            request_id=f"resize-{index:05d}",
            pod_id=target_pod,
            target_profiles=target_profiles,
            created_at=coordinator.clock.now,
            deadline_seconds=config.deadline_seconds,
            base_seq=current_seq,
            reason=f"campaign-generation-{index % len(generations)}",
        )
        intent_started_at = request.created_at
        final_outcome = None

        if index in terminal_positions:
            script = FaultScript(
                faults={
                    "sidecar": ContainerFault(
                        fail_attempts=config.max_update_attempts,
                        error="persistent sidecar cgroup update timeout",
                        latency_s=0.02,
                    )
                },
                max_attempts=config.max_update_attempts,
                retry_backoff_s=config.retry_backoff_seconds,
            )
            outcome = coordinator.resize(request, script)
            all_outcome_durations.append(outcome.duration_s)
            restart_count_total += outcome.restart_count
            terminal_rollbacks += 1
            if outcome.status.value != "rolled_back" or outcome.within_deadline is False:
                unexpected_statuses.append(outcome.to_dict())
            if outcome.duration_s > config.deadline_seconds:
                deadline_violations += 1
        else:
            script = None
            use_restart = index % 23 == 0
            use_transient = index % 11 == 0
            if use_restart:
                script = FaultScript(
                    faults={
                        "app": ContainerFault(
                            fail_attempts=1,
                            error="transient main cgroup busy",
                            latency_s=0.01,
                        )
                    },
                    restart_at_s=0.035,
                    max_attempts=config.max_update_attempts,
                    retry_backoff_s=config.retry_backoff_seconds,
                )
            elif use_transient:
                script = FaultScript(
                    faults={
                        "sidecar": ContainerFault(
                            fail_attempts=1,
                            error="transient sidecar cgroup write failure",
                            latency_s=0.015,
                        )
                    },
                    max_attempts=config.max_update_attempts,
                    retry_backoff_s=config.retry_backoff_seconds,
                )

            first = coordinator.resize(request, script)
            all_outcome_durations.append(first.duration_s)
            restart_count_total += first.restart_count
            if first.duration_s > config.deadline_seconds:
                deadline_violations += 1

            if first.status == OutcomeStatus.COMMITTED:
                final_outcome = first
                if use_transient and not use_restart:
                    transient_retries += 1
            else:
                if first.status.value != "rolled_back":
                    unexpected_statuses.append(first.to_dict())
                if use_restart and first.status.value == "rolled_back":
                    interrupted_recoveries += 1
                    retry_request = ResizeRequest(
                        request_id=f"resize-{index:05d}-recovery",
                        pod_id=target_pod,
                        target_profiles=target_profiles,
                        created_at=coordinator.clock.now,
                        deadline_seconds=config.deadline_seconds,
                        base_seq=coordinator.pods[target_pod].active_seq,
                        reason="retry after kubelet restart recovery",
                    )
                    final_outcome = coordinator.resize(retry_request)
                    all_outcome_durations.append(final_outcome.duration_s)
                    if final_outcome.duration_s > config.deadline_seconds:
                        deadline_violations += 1
                else:
                    unexpected_statuses.append(first.to_dict())

            if final_outcome is not None and final_outcome.status.value == "committed":
                successful_intents += 1
                intent_duration = final_outcome.completed_at - intent_started_at
                successful_durations.append(intent_duration)
                if intent_duration > config.deadline_seconds + 1e-9:
                    deadline_violations += 1
            elif index not in terminal_positions:
                unexpected_statuses.append(
                    {
                        "index": index,
                        "first_status": first.status.value,
                        "final_status": None if final_outcome is None else final_outcome.status.value,
                    }
                )

        issues = coordinator.audit()
        if issues:
            violation_samples.extend(issues[:20])

    background_issues: list[dict[str, Any]] = []
    for pod_id in background_pod_ids:
        background_issues.extend(coordinator.verify_convergence(pod_id))

    ratio = successful_intents / iteration_count if iteration_count else 0.0
    max_successful = max(successful_durations, default=0.0)
    p99_successful = percentile(successful_durations, 0.99)
    p95_successful = percentile(successful_durations, 0.95)
    max_all = max(all_outcome_durations, default=0.0)
    memory = coordinator.memory_usage()
    within_memory_caps = coordinator.memory_within_caps()
    duplicate_events = sum(
        1 for issue in violation_samples if issue.get("code") in {
            "NODE_OVERSUBSCRIPTION",
            "DUPLICATE_POD_RESERVATION",
        }
    )
    passed = (
        ratio >= config.success_ratio_floor
        and max_successful <= config.deadline_seconds + 1e-9
        and max_all <= config.deadline_seconds + 1e-9
        and deadline_violations == 0
        and not violation_samples
        and not background_issues
        and within_memory_caps
        and terminal_rollbacks == terminal_count
        and not unexpected_statuses
    )

    return {
        "schema": "pod-resize-chaos-campaign/1",
        "passed": passed,
        "settings": {
            "iterations": iteration_count,
            "terminal_faults": terminal_count,
            "seed": config.seed,
            "deadline_seconds": config.deadline_seconds,
            "success_ratio_floor": config.success_ratio_floor,
        },
        "counts": {
            "successful_full_container_switches": successful_intents,
            "safe_terminal_rollbacks": terminal_rollbacks,
            "restart_recovered_then_retried": interrupted_recoveries,
            "transient_retries_within_transaction": transient_retries,
            "restart_events": restart_count_total,
            "background_pods": len(background_pod_ids),
            "background_container_checks": background_container_checks * iteration_count,
            "background_issues": len(background_issues),
            "deadline_violations": deadline_violations,
            "invariant_violations": len(violation_samples),
            "duplicate_oversell_events": duplicate_events,
            "unexpected_statuses": len(unexpected_statuses),
        },
        "slo": {
            "all_containers_success_ratio": round(ratio, 6),
            "success_ratio_pass": ratio >= config.success_ratio_floor,
            "successful_duration_max_s": round(max_successful, 6),
            "successful_duration_p95_s": p95_successful,
            "successful_duration_p99_s": p99_successful,
            "all_outcome_duration_max_s": round(max_all, 6),
            "deadline_pass": max_successful <= config.deadline_seconds,
        },
        "memory": memory,
        "memory_caps_respected": within_memory_caps,
        "violation_samples": violation_samples[:50],
        "background_issues": background_issues[:20],
        "unexpected_statuses": unexpected_statuses[:20],
    }
