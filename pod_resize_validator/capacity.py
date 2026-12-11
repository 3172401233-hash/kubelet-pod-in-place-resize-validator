from __future__ import annotations

from typing import Any

from .bounded import BoundedMap, BoundedRing
from .config import ValidatorConfig
from .errors import CapacityInfeasible, InvariantViolation
from .models import CapacityReservation, ReservationState
from .units import ResourceSpec


class NodeCapacityLedger:
    """Single-writer-per-pod node allocation ledger with resize holds."""

    def __init__(self, config: ValidatorConfig | None = None) -> None:
        self.config = config or ValidatorConfig()
        self.nodes = BoundedMap(
            "node_capacity",
            self.config.max_node_capacity_records,
            self.config.node_capacity_bytes,
        )
        self.reservations = BoundedMap(
            "node_capacity_reservations",
            self.config.max_node_capacity_records,
            self.config.node_capacity_bytes,
        )
        self.history = BoundedRing(
            "node_capacity_changes",
            self.config.max_audit_events,
            self.config.node_capacity_bytes,
        )

    @staticmethod
    def reservation_key(node_id: str, pod_id: str) -> tuple[str, str]:
        return (node_id, pod_id)

    def add_node(self, node_id: str, allocatable: ResourceSpec) -> None:
        if self.nodes.get(node_id) is not None:
            raise InvariantViolation(f"node already exists: {node_id}")
        self.nodes.put(node_id, allocatable)
        self._record(
            "node_added",
            node_id=node_id,
            allocatable=allocatable.to_dict(),
        )

    def allocatable(self, node_id: str) -> ResourceSpec:
        value = self.nodes.get(node_id)
        if value is None:
            raise KeyError(f"unknown node: {node_id}")
        return value

    def _record(self, event_type: str, **payload: Any) -> dict[str, Any]:
        event = {"type": event_type, **payload}
        self.history.append(event)
        return event

    def total_reserved(self, node_id: str) -> ResourceSpec:
        total = ResourceSpec()
        for reservation in self.reservations.values():
            if reservation.node_id == node_id and reservation.state != ReservationState.RELEASED:
                total = total + reservation.accounted
        return total

    def get_reservation(self, node_id: str, pod_id: str) -> CapacityReservation | None:
        return self.reservations.get(self.reservation_key(node_id, pod_id))

    def admit_pod(
        self,
        node_id: str,
        pod_id: str,
        generation_seq: int,
        request: ResourceSpec,
        *,
        now: float,
        transaction_id: str | None = None,
    ) -> CapacityReservation:
        capacity = self.allocatable(node_id)
        key = self.reservation_key(node_id, pod_id)
        if key in self.reservations:
            raise InvariantViolation(f"pod already has a capacity reservation: {pod_id}")
        current = self.total_reserved(node_id)
        projected = current + request
        if not projected.fits_within(capacity):
            raise CapacityInfeasible(
                f"node {node_id} cannot admit {pod_id}: requested={request.to_dict()} "
                f"reserved={current.to_dict()} capacity={capacity.to_dict()}"
            )
        reservation = CapacityReservation(
            node_id=node_id,
            pod_id=pod_id,
            generation_seq=generation_seq,
            state=ReservationState.COMMITTED,
            request=request,
            accounted=request,
            updated_at=now,
            transaction_id=transaction_id,
        )
        self.reservations.put(key, reservation)
        self._record(
            "pod_admitted",
            node_id=node_id,
            pod_id=pod_id,
            generation_seq=generation_seq,
            request=request.to_dict(),
            reserved_after=self.total_reserved(node_id).to_dict(),
        )
        self.assert_safe()
        return reservation

    def prepare_resize(
        self,
        node_id: str,
        pod_id: str,
        transaction_id: str,
        target_request: ResourceSpec,
        candidate_seq: int,
        *,
        now: float,
    ) -> CapacityReservation:
        reservation = self.get_reservation(node_id, pod_id)
        if reservation is None:
            raise InvariantViolation(f"resize pod has no reservation: {pod_id}")
        if reservation.state == ReservationState.RESIZE_HOLD:
            raise InvariantViolation(f"pod already has an active resize hold: {pod_id}")
        capacity = self.allocatable(node_id)
        old_request = reservation.request
        hold = old_request.max_components(target_request)
        current_total = self.total_reserved(node_id)
        projected = current_total - reservation.accounted + hold
        if not projected.fits_within(capacity):
            raise CapacityInfeasible(
                f"resize {pod_id} generation {candidate_seq} exceeds node {node_id} "
                f"allocatable: hold={hold.to_dict()} reserved={current_total.to_dict()} "
                f"capacity={capacity.to_dict()}"
            )
        reservation.state = ReservationState.RESIZE_HOLD
        reservation.accounted = hold
        reservation.generation_seq = candidate_seq
        reservation.transaction_id = transaction_id
        reservation.updated_at = now
        self._record(
            "resize_hold_prepared",
            node_id=node_id,
            pod_id=pod_id,
            transaction_id=transaction_id,
            candidate_seq=candidate_seq,
            old_request=old_request.to_dict(),
            target_request=target_request.to_dict(),
            hold=hold.to_dict(),
            reserved_after=projected.to_dict(),
        )
        self.assert_safe()
        return reservation

    def commit_resize(
        self,
        node_id: str,
        pod_id: str,
        generation_seq: int,
        target_request: ResourceSpec,
        *,
        now: float,
        transaction_id: str | None = None,
    ) -> CapacityReservation:
        reservation = self.get_reservation(node_id, pod_id)
        if reservation is None:
            raise InvariantViolation(f"missing reservation for committed resize: {pod_id}")
        reservation.state = ReservationState.COMMITTED
        reservation.generation_seq = generation_seq
        reservation.request = target_request
        reservation.accounted = target_request
        reservation.transaction_id = transaction_id or reservation.transaction_id
        reservation.updated_at = now
        self._record(
            "resize_committed",
            node_id=node_id,
            pod_id=pod_id,
            generation_seq=generation_seq,
            request=target_request.to_dict(),
            reserved_after=self.total_reserved(node_id).to_dict(),
        )
        self.assert_safe()
        return reservation

    def rollback_resize(
        self,
        node_id: str,
        pod_id: str,
        recovery_seq: int,
        runnable_request: ResourceSpec,
        *,
        now: float,
        transaction_id: str | None = None,
    ) -> CapacityReservation:
        reservation = self.get_reservation(node_id, pod_id)
        if reservation is None:
            raise InvariantViolation(f"missing reservation for rollback: {pod_id}")
        reservation.state = ReservationState.COMMITTED
        reservation.generation_seq = recovery_seq
        reservation.request = runnable_request
        reservation.accounted = runnable_request
        reservation.transaction_id = transaction_id
        reservation.updated_at = now
        self._record(
            "resize_rolled_back",
            node_id=node_id,
            pod_id=pod_id,
            recovery_seq=recovery_seq,
            request=runnable_request.to_dict(),
            reserved_after=self.total_reserved(node_id).to_dict(),
        )
        self.assert_safe()
        return reservation

    def align_reservation(
        self,
        node_id: str,
        pod_id: str,
        generation_seq: int,
        request: ResourceSpec,
        *,
        now: float,
    ) -> CapacityReservation:
        reservation = self.get_reservation(node_id, pod_id)
        if reservation is None:
            return self.admit_pod(
                node_id,
                pod_id,
                generation_seq,
                request,
                now=now,
            )
        reservation.state = ReservationState.COMMITTED
        reservation.generation_seq = generation_seq
        reservation.request = request
        reservation.accounted = request
        reservation.updated_at = now
        self.assert_safe()
        return reservation

    def audit(self) -> list[dict[str, Any]]:
        violations: list[dict[str, Any]] = []
        for node_id in self.nodes.keys():  # type: ignore[assignment]
            capacity = self.allocatable(node_id)
            reserved = self.total_reserved(node_id)
            if not reserved.fits_within(capacity):
                violations.append(
                    {
                        "code": "NODE_OVERSUBSCRIPTION",
                        "node_id": node_id,
                        "reserved": reserved.to_dict(),
                        "capacity": capacity.to_dict(),
                        "excess": ResourceSpec(
                            max(0, reserved.cpu_millis - capacity.cpu_millis),
                            max(0, reserved.memory_bytes - capacity.memory_bytes),
                        ).to_dict(),
                    }
                )
        seen: set[tuple[str, str]] = set()
        for reservation in self.reservations.values():
            key = (reservation.node_id, reservation.pod_id)
            if key in seen:
                violations.append(
                    {
                        "code": "DUPLICATE_POD_RESERVATION",
                        "node_id": reservation.node_id,
                        "pod_id": reservation.pod_id,
                    }
                )
            seen.add(key)
        return violations

    def assert_safe(self) -> None:
        violations = self.audit()
        if violations:
            raise InvariantViolation(f"capacity invariant violated: {violations}")

    def snapshot(self) -> dict[str, Any]:
        nodes = {}
        for node_id in self.nodes.keys():
            nodes[node_id] = {
                "allocatable": self.allocatable(node_id).to_dict(),
                "reserved": self.total_reserved(node_id).to_dict(),
                "reservations": [
                    reservation.to_dict()
                    for reservation in self.reservations.values()
                    if reservation.node_id == node_id
                ],
            }
        return {"nodes": nodes, "violations": self.audit()}

    def memory_usage(self) -> dict[str, Any]:
        return {
            "node_capacity": self.nodes.usage(),
            "node_capacity_reservations": self.reservations.usage(),
            "node_capacity_history": self.history.usage(),
        }
