from __future__ import annotations

import heapq
import itertools
import threading
from typing import Any

from .bounded import BoundedMap, BoundedRing
from .capacity import NodeCapacityLedger
from .cgroup import CgroupRuntime
from .checkpoint import CheckpointStore
from .config import ValidatorConfig
from .errors import (
    CapacityInfeasible,
    GenerationFenceRejected,
    InvariantViolation,
    InvalidResizeRequest,
)
from .models import (
    CheckpointPhase,
    CheckpointRecord,
    CgroupState,
    ContainerSwitchResult,
    ContainerUpdateState,
    FaultScript,
    GenerationKind,
    OutcomeStatus,
    PodRecord,
    ResizeOutcome,
    ResizeRequest,
    ResizeTransaction,
    SchedulerView,
    TransactionState,
    UpdateCommand,
    UpdateRecord,
    make_generation,
)
from .units import ContainerResources, ResourceSpec


class SimClock:
    """Deterministic simulated monotonic clock measured in seconds."""

    def __init__(self, start: float = 0.0) -> None:
        self.now = float(start)

    def set(self, value: float) -> float:
        self.now = float(value)
        return self.now

    def advance(self, seconds: float) -> float:
        self.now += max(0.0, float(seconds))
        return self.now


class ResizeCoordinator:
    """Coordinate one complete Pod resource generation across all views."""

    def __init__(
        self,
        config: ValidatorConfig | None = None,
        *,
        clock: SimClock | None = None,
        ledger: NodeCapacityLedger | None = None,
        cgroups: CgroupRuntime | None = None,
        checkpoints: CheckpointStore | None = None,
    ) -> None:
        self.config = config or ValidatorConfig()
        self.config.validate()
        self.clock = clock or SimClock()
        self.lock = threading.RLock()

        self.ledger = ledger or NodeCapacityLedger(self.config)
        self.cgroups = cgroups or CgroupRuntime(self.config)
        self.checkpoints = checkpoints or CheckpointStore(
            self.config.max_checkpoint_records,
            self.config.checkpoint_bytes,
        )

        self.pods = BoundedMap(
            "pod_resource_records",
            self.config.max_pods,
            self.config.pod_resource_bytes,
        )
        self.scheduler_views = BoundedMap(
            "scheduler_views",
            self.config.max_pods,
            self.config.pod_resource_bytes,
        )
        self.pending_updates = BoundedMap(
            "pending_update_records",
            self.config.max_pending_updates,
            self.config.pending_update_bytes,
        )
        self.audit_events = BoundedRing(
            "audit_events",
            self.config.max_audit_events,
            self.config.audit_event_bytes,
        )
        self.outcomes = BoundedRing("resize_outcomes", 1024, self.config.audit_event_bytes)

        self._id_counter = itertools.count(1)
        self.incarnation = 1
        self.metrics: dict[str, int] = {}

    def _next_id(self, prefix: str) -> str:
        return f"{prefix}-{next(self._id_counter):06d}"

    def event(self, event_type: str, **payload: Any) -> dict[str, Any]:
        record = {
            "time_s": round(self.clock.now, 9),
            "incarnation": self.incarnation,
            "sequence": next(self._id_counter),
            "type": event_type,
            **payload,
        }
        self.audit_events.append(record)
        self.metrics[f"event_{event_type}"] = self.metrics.get(f"event_{event_type}", 0) + 1
        return record

    def memory_usage(self) -> dict[str, Any]:
        usage = {
            "pod_resource_records": self.pods.usage(),
            "scheduler_views": self.scheduler_views.usage(),
            "pending_updates": self.pending_updates.usage(),
            "audit_events": self.audit_events.usage(),
            "resize_outcomes": self.outcomes.usage(),
            "checkpoints": self.checkpoints.usage(),
        }
        for key, value in self.ledger.memory_usage().items():
            usage[f"ledger_{key}"] = value
        for key, value in self.cgroups.memory_usage().items():
            usage[f"cgroup_{key}"] = value
        return usage

    def memory_within_caps(self) -> bool:
        return all(
            bool(item.get("within_caps", True))
            for item in self.memory_usage().values()
            if isinstance(item, dict)
        )

    def register_node(self, node_id: str, allocatable: ResourceSpec) -> None:
        self.ledger.add_node(node_id, allocatable)
        self.event("node_registered", node_id=node_id, allocatable=allocatable.to_dict())

    def register_pod(
        self,
        pod_id: str,
        node_id: str,
        profiles: dict[str, ContainerResources],
        *,
        namespace: str = "default",
        name: str | None = None,
    ) -> PodRecord:
        with self.lock:
            if pod_id in self.pods:
                raise InvalidResizeRequest(f"pod already registered: {pod_id}")
            if len(profiles) > self.config.max_containers_per_pod:
                raise InvalidResizeRequest(
                    f"pod {pod_id} has {len(profiles)} containers exceeds cap "
                    f"{self.config.max_containers_per_pod}"
                )
            names = sorted(profiles)
            now = self.clock.now
            generation = make_generation(
                pod_id, 1, {name: profiles[name] for name in names},
                None, GenerationKind.INITIAL, now,
            )
            pod = PodRecord(
                pod_id=pod_id,
                node_id=node_id,
                container_names=names,
                active_seq=1,
                last_runnable_seq=1,
                last_runnable_profiles=dict(profiles),
                next_seq=2,
                namespace=namespace,
                name=name or pod_id,
                created_at=now,
                updated_at=now,
            )
            request_total = generation.request_total()
            # Capacity is checked before publishing Pod/cgroup/scheduler state,
            # so a rejected registration leaves no partial topology.
            self.ledger.admit_pod(
                node_id, pod_id, 1, request_total, now=now,
            )
            self.pods.put(pod_id, pod)
            for container_name in names:
                state = self.cgroups.register(
                    CgroupState(
                        container_id=f"{pod_id}/{container_name}",
                        pod_id=pod_id,
                        name=container_name,
                        actual=profiles[container_name],
                        generation_seq=1,
                        fence_token=generation.fence_token,
                        manager_incarnation=self.incarnation,
                    )
                )
                _ = state
            self.scheduler_views.put(
                pod_id,
                SchedulerView(pod_id, node_id, 1, request_total, now),
            )
            checkpoint = self._save_checkpoint(
                pod,
                CheckpointPhase.ACTIVE_COMMITTED,
                active_seq=1,
                active_token=generation.fence_token,
                active_profiles=profiles,
                last_runnable_seq=1,
            )
            self.event(
                "pod_registered",
                pod_id=pod_id,
                node_id=node_id,
                containers=names,
                generation_seq=1,
                request_total=request_total.to_dict(),
                checkpoint_version=checkpoint.checkpoint_version,
            )
            return pod

    def _active_fence_token(self, pod: PodRecord) -> str:
        state = self.cgroups.find(pod.pod_id, pod.container_names[0])
        if state is not None:
            return state.fence_token
        return f"{pod.pod_id}#gen-{pod.active_seq}"

    def _save_checkpoint(
        self,
        pod: PodRecord,
        phase: CheckpointPhase,
        *,
        active_seq: int,
        active_token: str,
        active_profiles: dict[str, ContainerResources],
        last_runnable_seq: int,
        candidate_seq: int | None = None,
        candidate_token: str | None = None,
        candidate_profiles: dict[str, ContainerResources] | None = None,
        transaction_id: str | None = None,
    ):
        pod.checkpoint_version += 1
        container_versions = {
            name: self.cgroups.get(f"{pod.pod_id}/{name}").generation_seq
            for name in pod.container_names
        }
        record = CheckpointRecord(
            checkpoint_id=self._next_id("checkpoint"),
            pod_id=pod.pod_id,
            node_id=pod.node_id,
            checkpoint_version=pod.checkpoint_version,
            incarnation=self.incarnation,
            phase=phase,
            active_generation_seq=active_seq,
            active_fence_token=active_token,
            last_runnable_seq=last_runnable_seq,
            active_profiles=dict(active_profiles),
            written_at=self.clock.now,
            namespace=pod.namespace,
            name=pod.name,
            candidate_seq=candidate_seq,
            candidate_fence_token=candidate_token,
            candidate_profiles=dict(candidate_profiles) if candidate_profiles else None,
            transaction_id=transaction_id,
            container_versions=container_versions,
        )
        record.seal()
        self.checkpoints.save(record)
        return record

    def resize(
        self,
        request: ResizeRequest,
        script: FaultScript | None = None,
    ) -> ResizeOutcome:
        with self.lock:
            if request.pod_id not in self.pods:
                raise KeyError(f"unknown pod: {request.pod_id}")
            pod = self.pods[request.pod_id]
            if pod.transaction_id is not None:
                raise InvariantViolation(f"pod {request.pod_id} already has an active resize")
            if set(request.target_profiles) != set(pod.container_names):
                raise InvalidResizeRequest(
                    "resize must include every registered container; "
                    f"expected={pod.container_names} got={sorted(request.target_profiles)}"
                )
            for name in pod.container_names:
                profile = request.target_profiles[name]
                if not isinstance(profile, ContainerResources):
                    raise InvalidResizeRequest(f"invalid resources for {name}")
            if request.base_seq is not None and request.base_seq != pod.active_seq:
                raise GenerationFenceRejected(
                    f"resize request {request.request_id} base seq {request.base_seq} "
                    f"does not match active seq {pod.active_seq}"
                )

            started_at = self.clock.now
            candidate_seq = pod.next_seq
            pod.next_seq = candidate_seq + 1
            generation = make_generation(
                pod.pod_id,
                candidate_seq,
                request.target_profiles,
                pod.active_seq,
                GenerationKind.RESIZE,
                started_at,
            )
            transaction = ResizeTransaction(
                transaction_id=self._next_id("tx"),
                request_id=request.request_id,
                pod_id=pod.pod_id,
                node_id=pod.node_id,
                candidate_seq=candidate_seq,
                candidate_token=generation.fence_token,
                parent_seq=pod.active_seq,
                container_names=list(pod.container_names),
                state=TransactionState.PREPARING,
                started_at=started_at,
                deadline_at=started_at + request.deadline_seconds,
            )
            pod.transaction_id = transaction.transaction_id
            pod.updated_at = started_at

            try:
                hold = self.ledger.prepare_resize(
                    pod.node_id,
                    pod.pod_id,
                    transaction.transaction_id,
                    generation.request_total(),
                    candidate_seq,
                    now=started_at,
                )
            except CapacityInfeasible as exc:
                transaction.state = TransactionState.REJECTED
                transaction.completed_at = started_at
                transaction.reason = str(exc)
                pod.transaction_id = None
                outcome = self._build_outcome(
                    request,
                    transaction,
                    candidate_seq,
                    [ContainerSwitchResult(
                        name, candidate_seq, False, 0, 0.0, "capacity infeasible"
                    ) for name in pod.container_names],
                    OutcomeStatus.REJECTED,
                    reason=str(exc),
                )
                self.outcomes.append(outcome)
                self.event(
                    "resize_rejected_capacity",
                    pod_id=pod.pod_id,
                    transaction_id=transaction.transaction_id,
                    candidate_seq=candidate_seq,
                    reason=str(exc),
                )
                self.ledger.assert_safe()
                return outcome

            transaction.capacity_hold_accounted = hold.accounted
            checkpoint = self._save_checkpoint(
                pod,
                CheckpointPhase.CANDIDATE_PREPARED,
                active_seq=pod.active_seq,
                active_token=self._active_fence_token(pod),
                active_profiles=pod.last_runnable_profiles,
                last_runnable_seq=pod.last_runnable_seq,
                candidate_seq=candidate_seq,
                candidate_token=generation.fence_token,
                candidate_profiles=generation.profiles,
                transaction_id=transaction.transaction_id,
            )
            self.event(
                "resize_begin",
                request_id=request.request_id,
                pod_id=pod.pod_id,
                transaction_id=transaction.transaction_id,
                candidate_seq=candidate_seq,
                parent_seq=pod.active_seq,
                complete_hash=generation.complete_hash,
                deadline_s=request.deadline_seconds,
                checkpoint_version=checkpoint.checkpoint_version,
            )
            outcome = self._drive_transaction(
                request, transaction, generation, script, checkpoint.checkpoint_version
            )
            self.outcomes.append(outcome)
            return outcome

    def _update_latency(
        self,
        container_name: str,
        index: int,
        script: FaultScript | None,
    ) -> float:
        latency = 0.018 + 0.006 * (index % 4) + 0.003 * (len(container_name) % 3)
        if script is not None:
            latency += script.extra_latency_s.get(container_name, 0.0)
            fault = script.fault_for(container_name)
            if fault is not None:
                latency += fault.latency_s
        return round(latency, 6)

    def _new_update_record(
        self,
        transaction: ResizeTransaction,
        request: ResizeRequest,
        generation,
        container_name: str,
        attempt: int,
        now: float,
    ) -> UpdateRecord:
        record = UpdateRecord(
            update_id=self._next_id("update"),
            transaction_id=transaction.transaction_id,
            request_id=request.request_id,
            pod_id=transaction.pod_id,
            container_name=container_name,
            generation_seq=generation.seq,
            fence_token=generation.fence_token,
            state=ContainerUpdateState.QUEUED,
            created_at=now,
            updated_at=now,
            deadline_at=transaction.deadline_at,
            attempts=attempt,
        )
        self.pending_updates.put(record.update_id, record)
        return record

    def _drive_transaction(
        self,
        request: ResizeRequest,
        transaction: ResizeTransaction,
        generation,
        script: FaultScript | None,
        checkpoint_version: int,
    ) -> ResizeOutcome:
        transaction.state = TransactionState.UPDATING
        start = transaction.started_at
        heap: list[tuple[float, int, str, str | None, int, float]] = []
        order = 0
        update_id_by_attempt: dict[tuple[str, int], str] = {}
        results: dict[str, ContainerSwitchResult] = {}
        terminal: dict[str, bool] = {}

        for index, container_name in enumerate(transaction.container_names):
            delay = self._update_latency(container_name, index, script)
            record = self._new_update_record(
                transaction, request, generation, container_name, 1, start
            )
            update_id_by_attempt[(container_name, 1)] = record.update_id
            heapq.heappush(
                heap,
                (start + delay, order, "update", container_name, 1, delay),
            )
            order += 1

        if script is not None and script.restart_at_s is not None:
            heapq.heappush(
                heap,
                (start + script.restart_at_s, order, "restart", None, 0, 0.0),
            )
            order += 1
        if script is not None and script.stale_checkpoint_at_s is not None:
            heapq.heappush(
                heap,
                (start + script.stale_checkpoint_at_s, order, "stale_checkpoint", None, 0, 0.0),
            )
            order += 1

        max_attempts = script.max_attempts if script is not None else self.config.max_update_attempts
        backoff = script.retry_backoff_s if script is not None else self.config.retry_backoff_seconds

        while heap:
            if transaction.state in {
                TransactionState.COMMITTED,
                TransactionState.ROLLED_BACK,
                TransactionState.REJECTED,
                TransactionState.FAILED,
            }:
                break
            ready_at, _, kind, container_name, attempt, delay = heapq.heappop(heap)
            self.clock.set(ready_at)

            if kind == "restart":
                outcome = self._handle_restart(
                    request, transaction, generation, results, checkpoint_version
                )
                return outcome

            if kind == "stale_checkpoint":
                self.event(
                    "stale_checkpoint_event_ignored",
                    pod_id=transaction.pod_id,
                    transaction_id=transaction.transaction_id,
                    candidate_seq=generation.seq,
                )
                continue

            assert container_name is not None
            update_id = update_id_by_attempt[(container_name, attempt)]
            record = self.pending_updates[update_id]
            record.state = ContainerUpdateState.APPLYING
            record.updated_at = self.clock.now

            fault = script.fault_for(container_name) if script is not None else None
            inject_error = (
                fault.error
                if fault is not None and attempt <= fault.fail_attempts
                else None
            )
            command = UpdateCommand(
                command_id=self._next_id("cmd"),
                receipt_id=self._next_id("receipt"),
                transaction_id=transaction.transaction_id,
                pod_id=transaction.pod_id,
                container_id=f"{transaction.pod_id}/{container_name}",
                container_name=container_name,
                generation_seq=generation.seq,
                fence_token=generation.fence_token,
                resources=generation.profiles[container_name],
                attempt=attempt,
                created_at=self.clock.now,
                delay_s=delay,
                inject_error=inject_error,
                manager_incarnation=self.cgroups.manager_incarnation,
            )
            receipt = self.cgroups.apply(command)
            record.attempts = attempt
            record.last_receipt_id = receipt.receipt_id
            record.duration_s = delay
            record.updated_at = self.clock.now

            succeeded = False
            error: str | None = None
            if receipt.accepted:
                actual, actual_seq, actual_token = self.cgroups.read_back(command.container_id)
                expected = generation.profiles[container_name]
                if (
                    actual_seq == generation.seq
                    and actual_token == generation.fence_token
                    and actual == expected
                ):
                    succeeded = True
                else:
                    error = (
                        f"readback mismatch: seq={actual_seq} token={actual_token} "
                        f"actual={actual.to_dict()}"
                    )
            else:
                error = receipt.error or "cgroup update failed"
                record.last_error = error

            if succeeded:
                record.state = ContainerUpdateState.APPLIED
                result = ContainerSwitchResult(
                    container_name=container_name,
                    generation_seq=generation.seq,
                    succeeded=True,
                    attempts=attempt,
                    duration_s=delay,
                )
                results[container_name] = result
                terminal[container_name] = True
                self.event(
                    "container_generation_applied",
                    pod_id=transaction.pod_id,
                    container=container_name,
                    transaction_id=transaction.transaction_id,
                    generation_seq=generation.seq,
                    attempt=attempt,
                    duration_s=delay,
                )
                pod = self.pods[transaction.pod_id]
                self._save_checkpoint(
                    pod,
                    CheckpointPhase.UPDATES_IN_PROGRESS,
                    active_seq=pod.active_seq,
                    active_token=self._active_fence_token(pod),
                    active_profiles=pod.last_runnable_profiles,
                    last_runnable_seq=pod.last_runnable_seq,
                    candidate_seq=generation.seq,
                    candidate_token=generation.fence_token,
                    candidate_profiles=generation.profiles,
                    transaction_id=transaction.transaction_id,
                )
            else:
                record.last_error = error
                retryable = receipt.retryable and (fault is None or fault.retryable)
                if attempt < max_attempts and retryable:
                    next_attempt = attempt + 1
                    next_delay = self._update_latency(
                        container_name,
                        transaction.container_names.index(container_name),
                        script,
                    )
                    next_ready = self.clock.now + backoff * attempt + next_delay
                    if next_ready <= transaction.deadline_at:
                        record.state = ContainerUpdateState.QUEUED
                        update_id_by_attempt[(container_name, next_attempt)] = update_id
                        heapq.heappush(
                            heap,
                            (
                                next_ready,
                                order,
                                "update",
                                container_name,
                                next_attempt,
                                next_delay,
                            ),
                        )
                        order += 1
                        self.event(
                            "container_update_retry",
                            pod_id=transaction.pod_id,
                            container=container_name,
                            transaction_id=transaction.transaction_id,
                            attempt=next_attempt,
                            backoff_s=backoff * attempt,
                        )
                        continue

                record.state = ContainerUpdateState.FAILED
                results[container_name] = ContainerSwitchResult(
                    container_name=container_name,
                    generation_seq=generation.seq,
                    succeeded=False,
                    attempts=attempt,
                    duration_s=delay,
                    error=error,
                )
                terminal[container_name] = False
                self.event(
                    "container_generation_failed",
                    pod_id=transaction.pod_id,
                    container=container_name,
                    transaction_id=transaction.transaction_id,
                    generation_seq=generation.seq,
                    attempt=attempt,
                    error=error,
                )

            if len(terminal) == len(transaction.container_names):
                break

        for container_name in transaction.container_names:
            if container_name not in results:
                results[container_name] = ContainerSwitchResult(
                    container_name=container_name,
                    generation_seq=generation.seq,
                    succeeded=False,
                    attempts=0,
                    duration_s=0.0,
                    error="update did not reach a terminal result before event loop ended",
                )

        all_succeeded = all(result.succeeded for result in results.values())
        ordered_results = [results[name] for name in transaction.container_names]
        if all_succeeded:
            return self._commit_transaction(
                request, transaction, generation, ordered_results, checkpoint_version
            )
        reason = "; ".join(
            f"{result.container_name}: {result.error}"
            for result in ordered_results
            if not result.succeeded
        )
        return self._rollback_transaction(
            request,
            transaction,
            generation,
            ordered_results,
            reason,
            checkpoint_version,
        )

    def _build_outcome(
        self,
        request: ResizeRequest,
        transaction: ResizeTransaction,
        generation_seq: int,
        results: list[ContainerSwitchResult],
        status: OutcomeStatus,
        *,
        reason: str = "",
        recovery_actions: list[str] | None = None,
        checkpoint_version: int | None = None,
    ) -> ResizeOutcome:
        return ResizeOutcome(
            request_id=request.request_id,
            pod_id=transaction.pod_id,
            status=status,
            transaction_id=transaction.transaction_id,
            generation_seq=generation_seq,
            started_at=transaction.started_at,
            completed_at=transaction.completed_at or self.clock.now,
            deadline_seconds=request.deadline_seconds,
            all_containers_succeeded=all(item.succeeded for item in results),
            container_results=results,
            restart_count=transaction.restart_count,
            recovery_actions=recovery_actions or [],
            reason=reason,
            checkpoint_version=checkpoint_version,
            capacity_after=self.ledger.snapshot()["nodes"].get(transaction.node_id),
        )

    def _clear_pending(self, transaction_id: str) -> None:
        for update_id in list(self.pending_updates.keys()):
            record = self.pending_updates[update_id]
            if record.transaction_id == transaction_id:
                self.pending_updates.pop(update_id)

    def _commit_transaction(
        self,
        request: ResizeRequest,
        transaction: ResizeTransaction,
        generation,
        results: list[ContainerSwitchResult],
        checkpoint_version: int,
    ) -> ResizeOutcome:
        transaction.state = TransactionState.COMMITTING
        now = self.clock.now
        pod = self.pods[transaction.pod_id]

        for container_name in transaction.container_names:
            actual, seq, token = self.cgroups.read_back(
                f"{transaction.pod_id}/{container_name}"
            )
            if (
                seq != generation.seq
                or token != generation.fence_token
                or actual != generation.profiles[container_name]
            ):
                raise InvariantViolation(
                    f"commit verification failed for {transaction.pod_id}/{container_name}"
                )

        checkpoint = self._save_checkpoint(
            pod,
            CheckpointPhase.COMMITTED,
            active_seq=generation.seq,
            active_token=generation.fence_token,
            active_profiles=generation.profiles,
            last_runnable_seq=generation.seq,
            candidate_seq=generation.seq,
            candidate_token=generation.fence_token,
            transaction_id=transaction.transaction_id,
        )
        pod.active_seq = generation.seq
        pod.last_runnable_seq = generation.seq
        pod.last_runnable_profiles = dict(generation.profiles)
        pod.transaction_id = None
        pod.updated_at = now
        pod.incarnation = self.incarnation

        request_total = generation.request_total()
        self.ledger.commit_resize(
            transaction.node_id,
            transaction.pod_id,
            generation.seq,
            request_total,
            now=now,
            transaction_id=transaction.transaction_id,
        )
        self.scheduler_views.put(
            transaction.pod_id,
            SchedulerView(
                transaction.pod_id,
                transaction.node_id,
                generation.seq,
                request_total,
                now,
            ),
        )
        self._clear_pending(transaction.transaction_id)

        transaction.state = TransactionState.COMMITTED
        transaction.completed_at = now
        self.metrics["successful_resizes"] = self.metrics.get("successful_resizes", 0) + 1
        self.event(
            "resize_committed",
            request_id=request.request_id,
            pod_id=transaction.pod_id,
            transaction_id=transaction.transaction_id,
            generation_seq=generation.seq,
            complete_hash=generation.complete_hash,
            duration_s=round(now - transaction.started_at, 6),
            checkpoint_version=checkpoint.checkpoint_version,
        )
        self.ledger.assert_safe()
        return self._build_outcome(
            request,
            transaction,
            generation.seq,
            results,
            OutcomeStatus.COMMITTED,
            checkpoint_version=checkpoint.checkpoint_version,
        )

    def _apply_runnable_generation(
        self,
        pod: PodRecord,
        profiles: dict[str, ContainerResources],
        seq: int,
        kind: GenerationKind,
        now: float,
        transaction_id: str,
    ):
        generation = make_generation(
            pod.pod_id, seq, profiles, pod.active_seq, kind, now,
        )
        for index, container_name in enumerate(pod.container_names):
            command = UpdateCommand(
                command_id=self._next_id("cmd"),
                receipt_id=self._next_id("receipt"),
                transaction_id=transaction_id,
                pod_id=pod.pod_id,
                container_id=f"{pod.pod_id}/{container_name}",
                container_name=container_name,
                generation_seq=seq,
                fence_token=generation.fence_token,
                resources=profiles[container_name],
                attempt=1,
                created_at=now,
                delay_s=0.008 + index * 0.004,
                manager_incarnation=self.cgroups.manager_incarnation,
            )
            receipt = self.cgroups.apply(command)
            if not receipt.accepted:
                raise InvariantViolation(
                    f"rollback cgroup update failed for {pod.pod_id}/{container_name}: "
                    f"{receipt.error}"
                )
            actual, actual_seq, actual_token = self.cgroups.read_back(command.container_id)
            if (
                actual_seq != seq
                or actual_token != generation.fence_token
                or actual != profiles[container_name]
            ):
                raise InvariantViolation(
                    f"rollback verification failed for {pod.pod_id}/{container_name}"
                )
        return generation

    def _rollback_transaction(
        self,
        request: ResizeRequest,
        transaction: ResizeTransaction,
        candidate_generation,
        results: list[ContainerSwitchResult],
        reason: str,
        checkpoint_version: int,
        *,
        restart_recovery: bool = False,
    ) -> ResizeOutcome:
        transaction.state = TransactionState.ROLLING_BACK
        self.clock.advance(0.032)
        now = self.clock.now
        pod = self.pods[transaction.pod_id]
        runnable_profiles = dict(pod.last_runnable_profiles)
        recovery_seq = pod.next_seq
        pod.next_seq = recovery_seq + 1
        kind = GenerationKind.RECOVERY if restart_recovery else GenerationKind.ROLLBACK
        recovery_generation = self._apply_runnable_generation(
            pod,
            runnable_profiles,
            recovery_seq,
            kind,
            now,
            transaction.transaction_id,
        )
        checkpoint = self._save_checkpoint(
            pod,
            CheckpointPhase.RECOVERED_ROLLBACK if restart_recovery else CheckpointPhase.ROLLBACK_COMMITTED,
            active_seq=recovery_seq,
            active_token=recovery_generation.fence_token,
            active_profiles=runnable_profiles,
            last_runnable_seq=recovery_seq,
            candidate_seq=candidate_generation.seq,
            candidate_token=candidate_generation.fence_token,
            candidate_profiles=candidate_generation.profiles,
            transaction_id=transaction.transaction_id,
        )

        pod.active_seq = recovery_seq
        pod.last_runnable_seq = recovery_seq
        pod.last_runnable_profiles = runnable_profiles
        pod.transaction_id = None
        pod.updated_at = now
        pod.incarnation = self.incarnation

        runnable_request = recovery_generation.request_total()
        self.ledger.rollback_resize(
            transaction.node_id,
            transaction.pod_id,
            recovery_seq,
            runnable_request,
            now=now,
            transaction_id=transaction.transaction_id,
        )
        self.scheduler_views.put(
            transaction.pod_id,
            SchedulerView(
                transaction.pod_id,
                transaction.node_id,
                recovery_seq,
                runnable_request,
                now,
            ),
        )
        self._clear_pending(transaction.transaction_id)

        transaction.state = TransactionState.ROLLED_BACK
        transaction.completed_at = now
        transaction.reason = reason
        actions = [
            f"restored_last_runnable_manifest_hash_{recovery_generation.complete_hash}"
        ]
        if restart_recovery:
            actions.append("kubelet_restart_reconciled_uncommitted_candidate")
        self.metrics["rolled_back_resizes"] = self.metrics.get("rolled_back_resizes", 0) + 1
        self.event(
            "resize_rolled_back",
            request_id=request.request_id,
            pod_id=transaction.pod_id,
            transaction_id=transaction.transaction_id,
            candidate_seq=candidate_generation.seq,
            recovery_seq=recovery_seq,
            reason=reason,
            duration_s=round(now - transaction.started_at, 6),
            checkpoint_version=checkpoint.checkpoint_version,
            restart_recovery=restart_recovery,
        )
        self.ledger.assert_safe()
        return self._build_outcome(
            request,
            transaction,
            candidate_generation.seq,
            results,
            OutcomeStatus.ROLLED_BACK,
            reason=reason,
            recovery_actions=actions,
            checkpoint_version=checkpoint.checkpoint_version,
        )

    def _handle_restart(
        self,
        request: ResizeRequest,
        transaction: ResizeTransaction,
        generation,
        results: dict[str, ContainerSwitchResult],
        checkpoint_version: int,
    ) -> ResizeOutcome:
        self.incarnation += 1
        pod = self.pods[transaction.pod_id]
        pod.incarnation = self.incarnation
        pod.restart_count += 1
        transaction.restart_count += 1
        self.event(
            "kubelet_restart_during_resize",
            pod_id=transaction.pod_id,
            transaction_id=transaction.transaction_id,
            candidate_seq=generation.seq,
            incarnation=self.incarnation,
            applied_containers=[
                name for name, result in results.items() if result.succeeded
            ],
        )
        ordered_results = [
            results.get(
                name,
                ContainerSwitchResult(
                    name, generation.seq, False, 0, 0.0,
                    "interrupted by kubelet restart",
                ),
            )
            for name in transaction.container_names
        ]
        return self._rollback_transaction(
            request,
            transaction,
            generation,
            ordered_results,
            "kubelet restart before candidate commit",
            checkpoint_version,
            restart_recovery=True,
        )

    def replay_checkpoint(self, record) -> None:
        """Reject a stale checkpoint that cannot become the active generation."""
        if not record.verify():
            raise GenerationFenceRejected(f"checksum mismatch for {record.checkpoint_id}")
        pod = self.pods.get(record.pod_id)
        if pod is not None and record.checkpoint_version < pod.checkpoint_version:
            self.event(
                "stale_checkpoint_rejected",
                pod_id=record.pod_id,
                stale_version=record.checkpoint_version,
                current_version=pod.checkpoint_version,
                stale_phase=record.phase.value,
            )
            raise GenerationFenceRejected(
                f"stale checkpoint version {record.checkpoint_version} < "
                f"{pod.checkpoint_version} for pod {record.pod_id}"
            )
        self.recover_checkpoint(record)

    def recover_all(self) -> list[dict[str, Any]]:
        actions: list[dict[str, Any]] = []
        for checkpoint in self.checkpoints.latest_by_pod().values():
            actions.append(self.recover_checkpoint(checkpoint))
        return actions

    def recover_checkpoint(self, checkpoint) -> dict[str, Any]:
        if not checkpoint.verify():
            raise GenerationFenceRejected(f"corrupt checkpoint {checkpoint.checkpoint_id}")
        now = self.clock.now
        pod = self.pods.get(checkpoint.pod_id)
        if pod is None:
            names = sorted(checkpoint.active_profiles)
            pod = PodRecord(
                pod_id=checkpoint.pod_id,
                node_id=checkpoint.node_id,
                container_names=names,
                active_seq=checkpoint.active_generation_seq,
                last_runnable_seq=checkpoint.last_runnable_seq,
                last_runnable_profiles=dict(checkpoint.active_profiles),
                next_seq=max(
                    checkpoint.active_generation_seq,
                    checkpoint.candidate_seq or 0,
                ) + 1,
                checkpoint_version=checkpoint.checkpoint_version,
                incarnation=checkpoint.incarnation,
                namespace=checkpoint.namespace,
                name=checkpoint.name,
                created_at=checkpoint.written_at,
                updated_at=now,
            )
            self.pods.put(pod.pod_id, pod)

        if checkpoint.phase in {
            CheckpointPhase.CANDIDATE_PREPARED,
            CheckpointPhase.UPDATES_IN_PROGRESS,
        }:
            recovery_seq = pod.next_seq
            pod.next_seq = recovery_seq + 1
            transaction_id = f"recovery-{checkpoint.checkpoint_id}"
            generation = self._apply_runnable_generation(
                pod,
                dict(checkpoint.active_profiles),
                recovery_seq,
                GenerationKind.RECOVERY,
                now,
                transaction_id,
            )
            recovered = self._save_checkpoint(
                pod,
                CheckpointPhase.RECOVERED_ROLLBACK,
                active_seq=recovery_seq,
                active_token=generation.fence_token,
                active_profiles=checkpoint.active_profiles,
                last_runnable_seq=recovery_seq,
                candidate_seq=checkpoint.candidate_seq,
                candidate_token=checkpoint.candidate_fence_token,
                candidate_profiles=checkpoint.candidate_profiles,
                transaction_id=transaction_id,
            )
            pod.active_seq = recovery_seq
            pod.last_runnable_seq = recovery_seq
            pod.last_runnable_profiles = dict(checkpoint.active_profiles)
            pod.transaction_id = None
            pod.incarnation = self.incarnation
            self.ledger.rollback_resize(
                checkpoint.node_id,
                pod.pod_id,
                recovery_seq,
                generation.request_total(),
                now=now,
                transaction_id=transaction_id,
            )
            self.scheduler_views.put(
                pod.pod_id,
                SchedulerView(
                    pod.pod_id, checkpoint.node_id, recovery_seq,
                    generation.request_total(), now,
                ),
            )
            action = {
                "pod_id": pod.pod_id,
                "action": "rollback_uncommitted_candidate",
                "checkpoint_id": checkpoint.checkpoint_id,
                "recovery_seq": recovery_seq,
                "new_checkpoint_version": recovered.checkpoint_version,
            }
            self.event("checkpoint_recovery_rollback", **action)
            self.ledger.assert_safe()
            return action

        profiles = dict(checkpoint.active_profiles)
        for container_name in pod.container_names:
            container_id = f"{pod.pod_id}/{container_name}"
            state = self.cgroups.find(pod.pod_id, container_name)
            if state is None:
                self.cgroups.register(
                    CgroupState(
                        container_id=container_id,
                        pod_id=pod.pod_id,
                        name=container_name,
                        actual=profiles[container_name],
                        generation_seq=checkpoint.active_generation_seq,
                        fence_token=checkpoint.active_fence_token,
                        manager_incarnation=self.cgroups.manager_incarnation,
                    )
                )
                continue
            if (
                state.generation_seq != checkpoint.active_generation_seq
                or state.fence_token != checkpoint.active_fence_token
                or state.actual != profiles[container_name]
            ):
                command = UpdateCommand(
                    command_id=self._next_id("cmd"),
                    receipt_id=self._next_id("receipt"),
                    transaction_id=f"recovery-{checkpoint.checkpoint_id}",
                    pod_id=pod.pod_id,
                    container_id=container_id,
                    container_name=container_name,
                    generation_seq=checkpoint.active_generation_seq,
                    fence_token=checkpoint.active_fence_token,
                    resources=profiles[container_name],
                    attempt=1,
                    created_at=now,
                    delay_s=0.01,
                    manager_incarnation=self.cgroups.manager_incarnation,
                )
                receipt = self.cgroups.apply(command)
                if not receipt.accepted:
                    raise InvariantViolation(
                        f"recovery reconciliation failed: {receipt.error}"
                    )

        total = ResourceSpec()
        for profile in profiles.values():
            total = total + profile.requests
        self.ledger.align_reservation(
            checkpoint.node_id, pod.pod_id,
            checkpoint.active_generation_seq, total, now=now,
        )
        self.scheduler_views.put(
            pod.pod_id,
            SchedulerView(
                pod.pod_id, checkpoint.node_id,
                checkpoint.active_generation_seq, total, now,
            ),
        )
        pod.active_seq = checkpoint.active_generation_seq
        pod.last_runnable_seq = checkpoint.last_runnable_seq
        pod.last_runnable_profiles = profiles
        pod.transaction_id = None
        action = {
            "pod_id": pod.pod_id,
            "action": "reconcile_committed_or_runnable_generation",
            "checkpoint_id": checkpoint.checkpoint_id,
            "generation_seq": checkpoint.active_generation_seq,
        }
        self.event("checkpoint_recovery_reconcile", **action)
        self.ledger.assert_safe()
        return action

    def verify_convergence(self, pod_id: str | None = None) -> list[dict[str, Any]]:
        issues: list[dict[str, Any]] = []
        pod_ids = [pod_id] if pod_id is not None else list(self.pods.keys())
        for current_id in pod_ids:
            pod = self.pods.get(current_id)
            if pod is None:
                issues.append({"code": "POD_MISSING", "pod_id": current_id})
                continue
            if pod.transaction_id is not None:
                issues.append({"code": "ACTIVE_TRANSACTION", "pod_id": current_id})
            expected = pod.last_runnable_profiles
            for name in pod.container_names:
                state = self.cgroups.find(pod.pod_id, name)
                if state is None:
                    issues.append({"code": "CGROUP_MISSING", "pod_id": current_id, "container": name})
                    continue
                if state.generation_seq != pod.active_seq:
                    issues.append({
                        "code": "CGROUP_GENERATION_MISMATCH",
                        "pod_id": current_id,
                        "container": name,
                        "cgroup_seq": state.generation_seq,
                        "pod_seq": pod.active_seq,
                    })
                if state.actual != expected[name]:
                    issues.append({
                        "code": "CGROUP_RESOURCE_MISMATCH",
                        "pod_id": current_id,
                        "container": name,
                        "actual": state.actual.to_dict(),
                        "expected": expected[name].to_dict(),
                    })
            view = self.scheduler_views.get(pod.pod_id)
            expected_request = ResourceSpec()
            for profile in expected.values():
                expected_request = expected_request + profile.requests
            if view is None or view.generation_seq != pod.active_seq:
                issues.append({
                    "code": "SCHEDULER_GENERATION_MISMATCH",
                    "pod_id": current_id,
                    "scheduler_seq": None if view is None else view.generation_seq,
                    "pod_seq": pod.active_seq,
                })
            elif view.request_total != expected_request:
                issues.append({
                    "code": "SCHEDULER_REQUEST_MISMATCH",
                    "pod_id": current_id,
                    "scheduler_request": view.request_total.to_dict(),
                    "expected_request": expected_request.to_dict(),
                })
            reservation = self.ledger.get_reservation(pod.node_id, pod.pod_id)
            if reservation is None:
                issues.append({"code": "CAPACITY_RESERVATION_MISSING", "pod_id": current_id})
            elif reservation.state.value != "committed":
                issues.append({
                    "code": "CAPACITY_HOLD_NOT_CLOSED",
                    "pod_id": current_id,
                    "state": reservation.state.value,
                })
            elif reservation.generation_seq != pod.active_seq or reservation.request != expected_request:
                issues.append({
                    "code": "CAPACITY_VIEW_MISMATCH",
                    "pod_id": current_id,
                    "reservation": reservation.to_dict(),
                    "expected_seq": pod.active_seq,
                    "expected_request": expected_request.to_dict(),
                })
        issues.extend(self.ledger.audit())
        return issues

    def audit(self) -> list[dict[str, Any]]:
        return self.verify_convergence()
