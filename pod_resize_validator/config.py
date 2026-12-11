from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class ValidatorConfig:
    """Fixed operational and memory bounds for the deterministic validator."""

    deadline_seconds: float = 2.0
    success_ratio_floor: float = 0.99
    campaign_count: int = 1000
    terminal_fault_count: int = 6
    seed: int = 81977

    max_pods: int = 128
    max_containers_per_pod: int = 8
    max_cgroup_records: int = 1024

    # Four named resource-record families called out by the task.
    max_pod_resource_records: int = 256
    pod_resource_bytes: int = 512 * 1024
    max_pending_updates: int = 512
    pending_update_bytes: int = 192 * 1024
    max_checkpoint_records: int = 384
    checkpoint_bytes: int = 512 * 1024
    max_node_capacity_records: int = 768
    node_capacity_bytes: int = 384 * 1024

    max_receipt_records: int = 1024
    receipt_bytes: int = 192 * 1024
    max_audit_events: int = 6000
    audit_event_bytes: int = 768 * 1024

    max_update_attempts: int = 3
    retry_backoff_seconds: float = 0.025

    def validate(self) -> None:
        if self.deadline_seconds <= 0:
            raise ValueError("deadline_seconds must be positive")
        if not 0.0 <= self.success_ratio_floor <= 1.0:
            raise ValueError("success_ratio_floor must be in [0, 1]")
        if self.campaign_count <= 0:
            raise ValueError("campaign_count must be positive")
        if not 0 <= self.terminal_fault_count <= self.campaign_count:
            raise ValueError("terminal_fault_count must fit campaign_count")
        for name in (
            "pod_resource_bytes",
            "pending_update_bytes",
            "checkpoint_bytes",
            "node_capacity_bytes",
            "receipt_bytes",
            "audit_event_bytes",
        ):
            if getattr(self, name) <= 0:
                raise ValueError(f"{name} must be positive")
