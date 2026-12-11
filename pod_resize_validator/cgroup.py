from __future__ import annotations

from typing import Any

from .bounded import BoundedLRUMap, BoundedMap
from .config import ValidatorConfig
from .errors import GenerationFenceRejected
from .models import CgroupReceipt, CgroupState, UpdateCommand


class CgroupRuntime:
    """In-memory cgroup manager/cgroup filesystem model.

    cgroup state survives a kubelet/coordinator restart. Every write is fenced
    by the monotonic Pod resource generation sequence.
    """

    def __init__(self, config: ValidatorConfig | None = None) -> None:
        self.config = config or ValidatorConfig()
        self.cgroups = BoundedMap(
            "cgroup_records",
            self.config.max_cgroup_records,
            self.config.pod_resource_bytes,
        )
        self.receipts = BoundedLRUMap(
            "cgroup_receipts",
            self.config.max_receipt_records,
            self.config.receipt_bytes,
        )
        self.manager_incarnation = 1

    def register(self, state: CgroupState) -> CgroupState:
        self.cgroups.put(state.container_id, state)
        return state

    def get(self, container_id: str) -> CgroupState:
        state = self.cgroups.get(container_id)
        if state is None:
            raise KeyError(f"unknown cgroup: {container_id}")
        return state

    def find(self, pod_id: str, container_name: str) -> CgroupState | None:
        return self.cgroups.get(f"{pod_id}/{container_name}")

    def restart_manager(self) -> int:
        self.manager_incarnation += 1
        return self.manager_incarnation

    def apply(self, command: UpdateCommand) -> CgroupReceipt:
        if command.receipt_id in self.receipts:
            return self.receipts[command.receipt_id]

        state = self.cgroups.get(command.container_id)
        if state is None:
            receipt = CgroupReceipt(
                receipt_id=command.receipt_id,
                command_id=command.command_id,
                pod_id=command.pod_id,
                container_name=command.container_name,
                generation_seq=command.generation_seq,
                fence_token=command.fence_token,
                accepted=False,
                applied=None,
                duration_s=command.delay_s,
                manager_incarnation=self.manager_incarnation,
                error="cgroup does not exist",
                retryable=False,
            )
            self.receipts.put(receipt.receipt_id, receipt)
            return receipt

        if command.generation_seq < state.generation_seq:
            receipt = CgroupReceipt(
                receipt_id=command.receipt_id,
                command_id=command.command_id,
                pod_id=command.pod_id,
                container_name=command.container_name,
                generation_seq=command.generation_seq,
                fence_token=command.fence_token,
                accepted=False,
                applied=state.actual,
                duration_s=0.0,
                manager_incarnation=self.manager_incarnation,
                error=(
                    f"stale generation {command.generation_seq} < current "
                    f"{state.generation_seq}"
                ),
                retryable=False,
                fence_rejected=True,
            )
            self.receipts.put(receipt.receipt_id, receipt)
            return receipt

        if command.generation_seq == state.generation_seq:
            if state.fence_token != command.fence_token:
                raise GenerationFenceRejected(
                    f"fence token mismatch for {command.container_id} "
                    f"seq={command.generation_seq}"
                )
            if state.actual != command.resources:
                receipt = CgroupReceipt(
                    receipt_id=command.receipt_id,
                    command_id=command.command_id,
                    pod_id=command.pod_id,
                    container_name=command.container_name,
                    generation_seq=command.generation_seq,
                    fence_token=command.fence_token,
                    accepted=False,
                    applied=state.actual,
                    duration_s=0.0,
                    manager_incarnation=self.manager_incarnation,
                    error="same generation has conflicting resource manifest",
                    retryable=False,
                )
                self.receipts.put(receipt.receipt_id, receipt)
                return receipt

            duplicate = CgroupReceipt(
                receipt_id=command.receipt_id,
                command_id=command.command_id,
                pod_id=command.pod_id,
                container_name=command.container_name,
                generation_seq=command.generation_seq,
                fence_token=command.fence_token,
                accepted=True,
                applied=state.actual,
                duration_s=0.0,
                manager_incarnation=self.manager_incarnation,
            )
            self.receipts.put(duplicate.receipt_id, duplicate)
            return duplicate

        if command.inject_error:
            state.update_count += 1
            state.last_error = command.inject_error
            receipt = CgroupReceipt(
                receipt_id=command.receipt_id,
                command_id=command.command_id,
                pod_id=command.pod_id,
                container_name=command.container_name,
                generation_seq=command.generation_seq,
                fence_token=command.fence_token,
                accepted=False,
                applied=state.actual,
                duration_s=command.delay_s,
                manager_incarnation=self.manager_incarnation,
                error=command.inject_error,
                retryable=True,
            )
            self.receipts.put(receipt.receipt_id, receipt)
            return receipt

        state.actual = command.resources
        state.generation_seq = command.generation_seq
        state.fence_token = command.fence_token
        state.manager_incarnation = command.manager_incarnation
        state.update_count += 1
        state.last_receipt_id = command.receipt_id
        state.last_error = None

        receipt = CgroupReceipt(
            receipt_id=command.receipt_id,
            command_id=command.command_id,
            pod_id=command.pod_id,
            container_name=command.container_name,
            generation_seq=command.generation_seq,
            fence_token=command.fence_token,
            accepted=True,
            applied=state.actual,
            duration_s=command.delay_s,
            manager_incarnation=self.manager_incarnation,
        )
        self.receipts.put(receipt.receipt_id, receipt)
        return receipt

    def read_back(self, container_id: str) -> tuple[ContainerResources, int, str]:
        state = self.get(container_id)
        return state.actual, state.generation_seq, state.fence_token

    def memory_usage(self) -> dict[str, Any]:
        return {
            "cgroup_records": self.cgroups.usage(),
            "cgroup_receipts": self.receipts.usage(),
        }
