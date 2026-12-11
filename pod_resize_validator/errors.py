from __future__ import annotations


class ResizeValidatorError(Exception):
    """Base class for all validator errors."""

    code = "RESIZE_VALIDATOR_ERROR"


class MemoryCapExceeded(ResizeValidatorError):
    code = "MEMORY_CAP_EXCEEDED"


class InvalidResizeRequest(ResizeValidatorError):
    code = "INVALID_RESIZE_REQUEST"


class CapacityInfeasible(ResizeValidatorError):
    code = "CAPACITY_INFEASIBLE"


class GenerationFenceRejected(ResizeValidatorError):
    code = "GENERATION_FENCE_REJECTED"


class CheckpointError(ResizeValidatorError):
    code = "CHECKPOINT_ERROR"


class CgroupUpdateError(ResizeValidatorError):
    code = "CGROUP_UPDATE_FAILED"

    def __init__(self, message: str, *, retryable: bool = True) -> None:
        super().__init__(message)
        self.retryable = retryable


class DeadlineExceeded(ResizeValidatorError):
    code = "DEADLINE_EXCEEDED"


class InvariantViolation(ResizeValidatorError):
    code = "INVARIANT_VIOLATION"
