from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import Any


MEMORY_MIB = 1024 * 1024


def mib(value: int) -> int:
    """Convert MiB to bytes."""
    return int(value) * MEMORY_MIB


@dataclass(frozen=True, slots=True)
class ResourceSpec:
    """A pair of CPU millicores and memory bytes."""

    cpu_millis: int = 0
    memory_bytes: int = 0

    def __post_init__(self) -> None:
        if isinstance(self.cpu_millis, bool) or not isinstance(self.cpu_millis, int):
            raise TypeError("cpu_millis must be an integer")
        if isinstance(self.memory_bytes, bool) or not isinstance(self.memory_bytes, int):
            raise TypeError("memory_bytes must be an integer")
        if self.cpu_millis < 0 or self.memory_bytes < 0:
            raise ValueError("resource quantities must be non-negative")

    def __add__(self, other: ResourceSpec) -> ResourceSpec:
        return ResourceSpec(
            self.cpu_millis + other.cpu_millis,
            self.memory_bytes + other.memory_bytes,
        )

    def __sub__(self, other: ResourceSpec) -> ResourceSpec:
        if not self.component_ge(other):
            raise ValueError("resource subtraction would produce a negative quantity")
        return ResourceSpec(
            self.cpu_millis - other.cpu_millis,
            self.memory_bytes - other.memory_bytes,
        )

    def component_ge(self, other: ResourceSpec) -> bool:
        return (
            self.cpu_millis >= other.cpu_millis
            and self.memory_bytes >= other.memory_bytes
        )

    def fits_within(self, capacity: ResourceSpec) -> bool:
        return (
            self.cpu_millis <= capacity.cpu_millis
            and self.memory_bytes <= capacity.memory_bytes
        )

    def max_components(self, other: ResourceSpec) -> ResourceSpec:
        return ResourceSpec(
            max(self.cpu_millis, other.cpu_millis),
            max(self.memory_bytes, other.memory_bytes),
        )

    def min_components(self, other: ResourceSpec) -> ResourceSpec:
        return ResourceSpec(
            min(self.cpu_millis, other.cpu_millis),
            min(self.memory_bytes, other.memory_bytes),
        )

    def to_dict(self) -> dict[str, int]:
        return {
            "cpu_millis": self.cpu_millis,
            "memory_bytes": self.memory_bytes,
            "memory_mib": self.memory_bytes // MEMORY_MIB,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ResourceSpec:
        memory_bytes = data.get("memory_bytes")
        if memory_bytes is None and "memory_mib" in data:
            memory_bytes = mib(int(data["memory_mib"]))
        if memory_bytes is None:
            memory_bytes = 0
        return cls(
            cpu_millis=int(data.get("cpu_millis", 0)),
            memory_bytes=int(memory_bytes),
        )

    def canonical_json(self) -> str:
        return json.dumps(
            {
                "cpu_millis": self.cpu_millis,
                "memory_bytes": self.memory_bytes,
            },
            sort_keys=True,
            separators=(",", ":"),
        )

    def short_hash(self) -> str:
        return hashlib.sha256(self.canonical_json().encode("utf-8")).hexdigest()[:12]


@dataclass(frozen=True, slots=True)
class ContainerResources:
    """Request/limit pair for one container."""

    requests: ResourceSpec
    limits: ResourceSpec

    def __post_init__(self) -> None:
        if not self.requests.component_ge(ResourceSpec(0, 0)):
            raise ValueError("requests must be non-negative")
        if not self.limits.component_ge(self.requests):
            raise ValueError("limits must be greater than or equal to requests")

    def to_dict(self) -> dict[str, dict[str, int]]:
        return {
            "requests": self.requests.to_dict(),
            "limits": self.limits.to_dict(),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ContainerResources:
        return cls(
            requests=ResourceSpec.from_dict(data.get("requests", {})),
            limits=ResourceSpec.from_dict(data.get("limits", {})),
        )

    def canonical_json(self) -> str:
        return json.dumps(self.to_dict(), sort_keys=True, separators=(",", ":"))

    def short_hash(self) -> str:
        return hashlib.sha256(self.canonical_json().encode("utf-8")).hexdigest()[:12]
