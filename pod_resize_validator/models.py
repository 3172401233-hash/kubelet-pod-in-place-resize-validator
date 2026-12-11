from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from .units import ContainerResources, ResourceSpec


class TransactionState(str, Enum):
    PREPARING = "preparing"
    UPDATING = "updating"
    COMMITTING = "committing"
    COMMITTED = "committed"
    ROLLING_BACK = "rolling_back"
    ROLLED_BACK = "rolled_back"
    REJECTED = "rejected"
    RECOVERED = "recovered"
    FAILED = "failed"


class ContainerUpdateState(str, Enum):
    QUEUED = "queued"
    APPLYING = "applying"
    APPLIED = "applied"
    FAILED = "failed"
    ROLLED_BACK = "rolled_back"
    REJECTED = "rejected"


class GenerationKind(str, Enum):
    INITIAL = "initial"
    RESIZE = "resize"
    ROLLBACK = "rollback"
    RECOVERY = "recovery"


class CheckpointPhase(str, Enum):
    ACTIVE_COMMITTED = "active_committed"
    CANDIDATE_PREPARED = "candidate_prepared"
    UPDATES_IN_PROGRESS = "updates_in_progress"
    COMMITTED = "committed"
    ROLLBACK_COMMITTED = "rollback_committed"
    RECOVERED_ROLLBACK = "recovered_rollback"


class ReservationState(str, Enum):
    COMMITTED = "committed"
    RESIZE_HOLD = "resize_hold"
    RELEASED = "released"


class OutcomeStatus(str, Enum):
    COMMITTED = "committed"
    ROLLED_BACK = "rolled_back"
    REJECTED = "rejected"
    RECOVERED = "recovered"
    FAILED = "failed"


def canonical_manifest(pod_id: str, profiles: dict[str, ContainerResources]) -> str:
    payload = {
        "pod_id": pod_id,
        "profiles": {
            name: profile.to_dict() for name, profile in sorted(profiles.items())
        },
    }
    return json.dumps(payload, sort_keys=True, separators=(",", ":"))


def manifest_hash(pod_id: str, profiles: dict[str, ContainerResources]) -> str:
    return hashlib.sha256(canonical_manifest(pod_id, profiles).encode("utf-8")).hexdigest()[:16]


@dataclass(frozen=True, slots=True)
class PodGeneration:
    pod_id: str
    seq: int
    fence_token: str
    kind: GenerationKind
    profiles: dict[str, ContainerResources]
    complete_hash: str
    created_at: float
    parent_seq: int | None = None

    def request_total(self) -> ResourceSpec:
        total = ResourceSpec()
        for profile in self.profiles.values():
            total = total + profile.requests
        return total

    def limit_total(self) -> ResourceSpec:
        total = ResourceSpec()
        for profile in self.profiles.values():
            total = total + profile.limits
        return total

    def to_dict(self) -> dict[str, Any]:
        return {
            "pod_id": self.pod_id,
            "seq": self.seq,
            "fence_token": self.fence_token,
            "kind": self.kind.value,
            "parent_seq": self.parent_seq,
            "complete_hash": self.complete_hash,
            "created_at": self.created_at,
            "profiles": {name: profile.to_dict() for name, profile in self.profiles.items()},
            "request_total": self.request_total().to_dict(),
            "limit_total": self.limit_total().to_dict(),
        }


def make_generation(
    pod_id: str,
    seq: int,
    profiles: dict[str, ContainerResources],
    parent_seq: int | None,
    kind: GenerationKind,
    created_at: float,
) -> PodGeneration:
    if not profiles:
        raise ValueError("a Pod generation must contain at least one container")
    digest = manifest_hash(pod_id, profiles)
    token = f"{pod_id}#gen-{seq}:{digest}"
    return PodGeneration(
        pod_id=pod_id,
        seq=seq,
        fence_token=token,
        kind=kind,
        profiles=dict(profiles),
        complete_hash=digest,
        created_at=created_at,
        parent_seq=parent_seq,
    )


@dataclass(slots=True)
class PodRecord:
    pod_id: str
    node_id: str
    container_names: list[str]
    active_seq: int
    last_runnable_seq: int
    last_runnable_profiles: dict[str, ContainerResources]
    next_seq: int = 2
    checkpoint_version: int = 0
    incarnation: int = 1
    restart_count: int = 0
    namespace: str = "default"
    name: str = ""
    transaction_id: str | None = None
    created_at: float = 0.0
    updated_at: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "pod_id": self.pod_id,
            "namespace": self.namespace,
            "name": self.name or self.pod_id,
            "node_id": self.node_id,
            "container_names": list(self.container_names),
            "active_seq": self.active_seq,
            "last_runnable_seq": self.last_runnable_seq,
            "next_seq": self.next_seq,
            "checkpoint_version": self.checkpoint_version,
            "incarnation": self.incarnation,
            "restart_count": self.restart_count,
            "transaction_id": self.transaction_id,
            "last_runnable_profiles": {
                name: profile.to_dict() for name, profile in self.last_runnable_profiles.items()
            },
        }


@dataclass(frozen=True, slots=True)
class ResizeRequest:
    request_id: str
    pod_id: str
    target_profiles: dict[str, ContainerResources]
    created_at: float = 0.0
    deadline_seconds: float = 2.0
    base_seq: int | None = None
    reason: str = "resource-update"


@dataclass(frozen=True, slots=True)
class ContainerFault:
    fail_attempts: int = 0
    error: str = "simulated cgroup write failure"
    retryable: bool = True
    latency_s: float = 0.035


@dataclass(frozen=True, slots=True)
class FaultScript:
    faults: dict[str, ContainerFault] = field(default_factory=dict)
    restart_at_s: float | None = None
    stale_checkpoint_at_s: float | None = None
    extra_latency_s: dict[str, float] = field(default_factory=dict)
    max_attempts: int = 3
    retry_backoff_s: float = 0.025

    def fault_for(self, container_name: str) -> ContainerFault | None:
        return self.faults.get(container_name)


@dataclass(frozen=True, slots=True)
class UpdateCommand:
    command_id: str
    receipt_id: str
    transaction_id: str
    pod_id: str
    container_id: str
    container_name: str
    generation_seq: int
    fence_token: str
    resources: ContainerResources
    attempt: int
    created_at: float
    delay_s: float = 0.0
    inject_error: str | None = None
    manager_incarnation: int = 1


@dataclass(frozen=True, slots=True)
class CgroupReceipt:
    receipt_id: str
    command_id: str
    pod_id: str
    container_name: str
    generation_seq: int
    fence_token: str
    accepted: bool
    applied: ContainerResources | None
    duration_s: float
    manager_incarnation: int
    error: str | None = None
    retryable: bool = True
    fence_rejected: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "receipt_id": self.receipt_id,
            "command_id": self.command_id,
            "pod_id": self.pod_id,
            "container_name": self.container_name,
            "generation_seq": self.generation_seq,
            "fence_token": self.fence_token,
            "accepted": self.accepted,
            "applied": self.applied.to_dict() if self.applied else None,
            "duration_s": self.duration_s,
            "manager_incarnation": self.manager_incarnation,
            "error": self.error,
            "retryable": self.retryable,
            "fence_rejected": self.fence_rejected,
        }


@dataclass(slots=True)
class CgroupState:
    container_id: str
    pod_id: str
    name: str
    actual: ContainerResources
    generation_seq: int
    fence_token: str
    manager_incarnation: int = 1
    update_count: int = 0
    last_receipt_id: str | None = None
    last_error: str | None = None


@dataclass(slots=True)
class UpdateRecord:
    update_id: str
    transaction_id: str
    request_id: str
    pod_id: str
    container_name: str
    generation_seq: int
    fence_token: str
    state: ContainerUpdateState
    created_at: float
    updated_at: float
    deadline_at: float
    attempts: int = 0
    last_receipt_id: str | None = None
    last_error: str | None = None
    duration_s: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "update_id": self.update_id,
            "transaction_id": self.transaction_id,
            "request_id": self.request_id,
            "pod_id": self.pod_id,
            "container_name": self.container_name,
            "generation_seq": self.generation_seq,
            "fence_token": self.fence_token,
            "state": self.state.value,
            "attempts": self.attempts,
            "last_receipt_id": self.last_receipt_id,
            "last_error": self.last_error,
            "duration_s": self.duration_s,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "deadline_at": self.deadline_at,
        }


@dataclass(slots=True)
class CapacityReservation:
    node_id: str
    pod_id: str
    generation_seq: int
    state: ReservationState
    request: ResourceSpec
    accounted: ResourceSpec
    updated_at: float
    transaction_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "node_id": self.node_id,
            "pod_id": self.pod_id,
            "generation_seq": self.generation_seq,
            "state": self.state.value,
            "request": self.request.to_dict(),
            "accounted": self.accounted.to_dict(),
            "transaction_id": self.transaction_id,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True, slots=True)
class SchedulerView:
    pod_id: str
    node_id: str
    generation_seq: int
    request_total: ResourceSpec
    updated_at: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "pod_id": self.pod_id,
            "node_id": self.node_id,
            "generation_seq": self.generation_seq,
            "request_total": self.request_total.to_dict(),
            "updated_at": self.updated_at,
        }


@dataclass(slots=True)
class CheckpointRecord:
    checkpoint_id: str
    pod_id: str
    node_id: str
    checkpoint_version: int
    incarnation: int
    phase: CheckpointPhase
    active_generation_seq: int
    active_fence_token: str
    last_runnable_seq: int
    active_profiles: dict[str, ContainerResources]
    written_at: float
    namespace: str = "default"
    name: str = ""
    candidate_seq: int | None = None
    candidate_fence_token: str | None = None
    candidate_profiles: dict[str, ContainerResources] | None = None
    transaction_id: str | None = None
    container_versions: dict[str, int] = field(default_factory=dict)
    checksum: str = ""

    def checksum_payload(self) -> str:
        payload = {
            "checkpoint_id": self.checkpoint_id,
            "pod_id": self.pod_id,
            "node_id": self.node_id,
            "checkpoint_version": self.checkpoint_version,
            "incarnation": self.incarnation,
            "phase": self.phase.value,
            "active_generation_seq": self.active_generation_seq,
            "active_fence_token": self.active_fence_token,
            "last_runnable_seq": self.last_runnable_seq,
            "active_profiles": {
                name: profile.to_dict() for name, profile in sorted(self.active_profiles.items())
            },
            "candidate_seq": self.candidate_seq,
            "candidate_fence_token": self.candidate_fence_token,
            "candidate_profiles": (
                {name: profile.to_dict() for name, profile in sorted(self.candidate_profiles.items())}
                if self.candidate_profiles is not None
                else None
            ),
            "transaction_id": self.transaction_id,
            "container_versions": dict(sorted(self.container_versions.items())),
        }
        return json.dumps(payload, sort_keys=True, separators=(",", ":"))

    def compute_checksum(self) -> str:
        return hashlib.sha256(self.checksum_payload().encode("utf-8")).hexdigest()

    def seal(self) -> CheckpointRecord:
        self.checksum = self.compute_checksum()
        return self

    def verify(self) -> bool:
        return self.checksum == self.compute_checksum()

    def to_dict(self) -> dict[str, Any]:
        data = self.checksum_payload()
        decoded = json.loads(data)
        decoded["checksum"] = self.checksum
        decoded["written_at"] = self.written_at
        decoded["namespace"] = self.namespace
        decoded["name"] = self.name
        return decoded

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> CheckpointRecord:
        record = cls(
            checkpoint_id=str(data["checkpoint_id"]),
            pod_id=str(data["pod_id"]),
            node_id=str(data["node_id"]),
            checkpoint_version=int(data["checkpoint_version"]),
            incarnation=int(data["incarnation"]),
            phase=CheckpointPhase(data["phase"]),
            active_generation_seq=int(data["active_generation_seq"]),
            active_fence_token=str(data["active_fence_token"]),
            last_runnable_seq=int(data["last_runnable_seq"]),
            active_profiles={
                name: ContainerResources.from_dict(profile)
                for name, profile in data.get("active_profiles", {}).items()
            },
            written_at=float(data.get("written_at", 0.0)),
            namespace=str(data.get("namespace", "default")),
            name=str(data.get("name", "")),
            candidate_seq=data.get("candidate_seq"),
            candidate_fence_token=data.get("candidate_fence_token"),
            candidate_profiles=(
                {
                    name: ContainerResources.from_dict(profile)
                    for name, profile in data["candidate_profiles"].items()
                }
                if data.get("candidate_profiles") is not None
                else None
            ),
            transaction_id=data.get("transaction_id"),
            container_versions={
                str(name): int(version)
                for name, version in data.get("container_versions", {}).items()
            },
            checksum=str(data.get("checksum", "")),
        )
        return record


@dataclass(slots=True)
class ResizeTransaction:
    transaction_id: str
    request_id: str
    pod_id: str
    node_id: str
    candidate_seq: int
    candidate_token: str
    parent_seq: int
    container_names: list[str]
    state: TransactionState
    started_at: float
    deadline_at: float
    capacity_hold_accounted: ResourceSpec | None = None
    restart_count: int = 0
    completed_at: float | None = None
    reason: str = ""


@dataclass(frozen=True, slots=True)
class ContainerSwitchResult:
    container_name: str
    generation_seq: int
    succeeded: bool
    attempts: int
    duration_s: float
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "container_name": self.container_name,
            "generation_seq": self.generation_seq,
            "succeeded": self.succeeded,
            "attempts": self.attempts,
            "duration_s": round(self.duration_s, 6),
            "error": self.error,
        }


@dataclass(slots=True)
class ResizeOutcome:
    request_id: str
    pod_id: str
    status: OutcomeStatus
    transaction_id: str
    generation_seq: int
    started_at: float
    completed_at: float
    deadline_seconds: float
    all_containers_succeeded: bool
    container_results: list[ContainerSwitchResult]
    restart_count: int = 0
    recovery_actions: list[str] = field(default_factory=list)
    reason: str = ""
    checkpoint_version: int | None = None
    capacity_after: dict[str, Any] | None = None

    @property
    def duration_s(self) -> float:
        return max(0.0, self.completed_at - self.started_at)

    @property
    def within_deadline(self) -> bool:
        return self.duration_s <= self.deadline_seconds + 1e-9

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "pod_id": self.pod_id,
            "status": self.status.value,
            "transaction_id": self.transaction_id,
            "generation_seq": self.generation_seq,
            "started_at": round(self.started_at, 6),
            "completed_at": round(self.completed_at, 6),
            "duration_s": round(self.duration_s, 6),
            "deadline_seconds": self.deadline_seconds,
            "within_deadline": self.within_deadline,
            "all_containers_succeeded": self.all_containers_succeeded,
            "container_results": [item.to_dict() for item in self.container_results],
            "restart_count": self.restart_count,
            "recovery_actions": list(self.recovery_actions),
            "reason": self.reason,
            "checkpoint_version": self.checkpoint_version,
            "capacity_after": self.capacity_after,
        }
