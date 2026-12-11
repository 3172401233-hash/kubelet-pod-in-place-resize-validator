from __future__ import annotations

from typing import Any

from .units import ContainerResources, ResourceSpec, mib


def resource_config(
    cpu_request: int,
    memory_request_mib: int,
    cpu_limit: int | None = None,
    memory_limit_mib: int | None = None,
) -> ContainerResources:
    return ContainerResources(
        requests=ResourceSpec(cpu_request, mib(memory_request_mib)),
        limits=ResourceSpec(
            cpu_limit if cpu_limit is not None else cpu_request,
            mib(memory_limit_mib if memory_limit_mib is not None else memory_request_mib),
        ),
    )


NODE_ALLOCATABLE = ResourceSpec(12_000, mib(16_384))

UNAFFFECTED = {
    "db": {"worker": resource_config(3_000, 6_144, 4_000, 8_192)},
    "cache": {"worker": resource_config(1_000, 2_048, 1_500, 3_072)},
    "monitor": {"worker": resource_config(500, 512, 800, 768)},
    "batch": {"worker": resource_config(1_000, 1_024, 2_000, 2_048)},
}

TARGET_OLD = {
    "app": resource_config(2_000, 4_096, 4_000, 8_192),
    "sidecar": resource_config(500, 1_024, 1_000, 2_048),
}

TARGET_NEW = {
    "app": resource_config(1_600, 2_048, 3_200, 4_096),
    "sidecar": resource_config(400, 768, 800, 1_024),
}

INTRUDER = resource_config(500, 3_072, 1_000, 4_096)


def _request_total(profiles: dict[str, ContainerResources]) -> ResourceSpec:
    total = ResourceSpec()
    for profile in profiles.values():
        total = total + profile.requests
    return total


def _limit_total(profiles: dict[str, ContainerResources]) -> ResourceSpec:
    total = ResourceSpec()
    for profile in profiles.values():
        total = total + profile.limits
    return total


def _pods_request_total(pods: dict[str, dict[str, ContainerResources]]) -> ResourceSpec:
    total = ResourceSpec()
    for profiles in pods.values():
        total = total + _request_total(profiles)
    return total


def _pods_limit_total(pods: dict[str, dict[str, ContainerResources]]) -> ResourceSpec:
    total = ResourceSpec()
    for profiles in pods.values():
        total = total + _limit_total(profiles)
    return total


def run_naive_incident() -> dict[str, Any]:
    """Reproduce the unsafe interleaving with a deliberately naive model.

    This is a negative control. It does not use the transactional coordinator;
    it records the exact view divergence that the safe validator forbids.
    """

    other_request = _pods_request_total(UNAFFFECTED)
    old_target_request = _request_total(TARGET_OLD)
    new_target_request = _request_total(TARGET_NEW)
    intruder_request = INTRUDER.requests

    initial_scheduler = other_request + old_target_request
    premature_scheduler = other_request + new_target_request
    admitted_scheduler = premature_scheduler + intruder_request

    violations: list[dict[str, Any]] = []
    timeline: list[dict[str, Any]] = []
    capacity_records: list[dict[str, Any]] = []

    def add_event(time_s: float, event: str, **data: Any) -> None:
        timeline.append({"time_s": time_s, "event": event, **data})

    def add_violation(code: str, time_s: float, detail: str, **metrics: Any) -> None:
        item = {"code": code, "time_s": time_s, "detail": detail, **metrics}
        violations.append(item)
        event_payload = {key: value for key, value in item.items() if key != "time_s"}
        add_event(time_s, f"violation_{code.lower()}", **event_payload)

    for pod_id, profiles in [*UNAFFFECTED.items(), ("web", TARGET_OLD)]:
        for container_name, profile in profiles.items():
            capacity_records.append(
                {
                    "pod_id": pod_id,
                    "container": container_name,
                    "generation": 1,
                    "request": profile.requests.to_dict(),
                }
            )
    add_event(
        0.0,
        "initial_topology",
        node_allocatable=NODE_ALLOCATABLE.to_dict(),
        scheduler_reserved=initial_scheduler.to_dict(),
    )

    add_event(
        0.01,
        "resize_request_generation_2",
        target_request=new_target_request.to_dict(),
    )

    # The naive scheduler/API view moves to the complete new request before
    # the node has converged all containers.
    add_event(
        0.02,
        "scheduler_view_updates_prematurely",
        scheduler_reserved=premature_scheduler.to_dict(),
        generation=2,
    )

    # The cgroup manager applies the main container and inserts a new capacity
    # record without removing the old per-container record.
    app_new_record = {
        "pod_id": "web",
        "container": "app",
        "generation": 2,
        "request": TARGET_NEW["app"].requests.to_dict(),
    }
    capacity_records.append(app_new_record)
    duplicate_total = ResourceSpec()
    for record in capacity_records:
        duplicate_total = duplicate_total + ResourceSpec.from_dict(record["request"])
    if not duplicate_total.fits_within(NODE_ALLOCATABLE):
        excess = ResourceSpec(
            max(0, duplicate_total.cpu_millis - NODE_ALLOCATABLE.cpu_millis),
            max(0, duplicate_total.memory_bytes - NODE_ALLOCATABLE.memory_bytes),
        )
        add_violation(
            "DUPLICATE_CAPACITY_RECORD",
            0.035,
            "old and new main-container capacity records are counted together",
            duplicate_accounted=duplicate_total.to_dict(),
            excess=excess.to_dict(),
        )

    add_event(
        0.04,
        "main_cgroup_uses_new_limit",
        container="app",
        actual_limit=TARGET_NEW["app"].limits.to_dict(),
    )
    add_event(
        0.08,
        "sidecar_update_still_pending",
        container="sidecar",
        actual_limit=TARGET_OLD["sidecar"].limits.to_dict(),
    )

    # kubelet restart + checkpoint replay restores the previous Pod generation
    # in the runtime accounting view.
    add_event(0.12, "kubelet_restart")
    add_event(
        0.14,
        "checkpoint_restores_previous_generation",
        checkpoint_generation=1,
        runtime_generation=1,
    )

    # Scheduler admits another Pod against the prematurely reduced request.
    scheduler_after_admission = admitted_scheduler
    add_event(
        0.18,
        "scheduler_admits_burst",
        pod_id="burst",
        request=INTRUDER.requests.to_dict(),
        scheduler_reserved=scheduler_after_admission.to_dict(),
        scheduler_within_capacity=scheduler_after_admission.fits_within(NODE_ALLOCATABLE),
    )
    if scheduler_after_admission.fits_within(NODE_ALLOCATABLE):
        add_violation(
            "WRONG_ADMISSION_VIEW_DIVERGENCE",
            0.18,
            "scheduler capacity says the intruder fits while runtime remains old",
            scheduler_reserved=scheduler_after_admission.to_dict(),
        )

    runtime_accounted = other_request + old_target_request + intruder_request
    mixed_cgroup_limits = (
        _pods_limit_total(UNAFFFECTED)
        + TARGET_NEW["app"].limits
        + TARGET_OLD["sidecar"].limits
        + INTRUDER.limits
    )
    if not runtime_accounted.fits_within(NODE_ALLOCATABLE):
        excess = ResourceSpec(
            max(0, runtime_accounted.cpu_millis - NODE_ALLOCATABLE.cpu_millis),
            max(0, runtime_accounted.memory_bytes - NODE_ALLOCATABLE.memory_bytes),
        )
        add_violation(
            "NODE_MEMORY_PRESSURE",
            0.24,
            "admitted burst plus stale runtime footprint exceeds node allocatable",
            runtime_accounted=runtime_accounted.to_dict(),
            excess=excess.to_dict(),
            mixed_cgroup_limits=mixed_cgroup_limits.to_dict(),
        )

    codes = [item["code"] for item in violations]
    expected = {
        "DUPLICATE_CAPACITY_RECORD",
        "WRONG_ADMISSION_VIEW_DIVERGENCE",
        "NODE_MEMORY_PRESSURE",
    }
    return {
        "schema": "kubelet-pod-resize-naive-incident/1",
        "reproduced": expected.issubset(set(codes)),
        "violation_codes": codes,
        "expected_violation_codes": sorted(expected),
        "violations": violations,
        "timeline": timeline,
        "metrics": {
            "node_allocatable": NODE_ALLOCATABLE.to_dict(),
            "initial_scheduler_reserved": initial_scheduler.to_dict(),
            "premature_new_scheduler_reserved": premature_scheduler.to_dict(),
            "admitted_scheduler_reserved": admitted_scheduler.to_dict(),
            "stale_runtime_accounted": runtime_accounted.to_dict(),
            "mixed_cgroup_limits": mixed_cgroup_limits.to_dict(),
        },
    }
