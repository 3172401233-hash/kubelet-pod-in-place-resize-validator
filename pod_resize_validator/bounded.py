from __future__ import annotations

import dataclasses
import sys
from collections import deque
from collections import OrderedDict
from typing import Any, Generic, Iterator, TypeVar

from .errors import MemoryCapExceeded

K = TypeVar("K")
V = TypeVar("V")


def estimate_bytes(value: Any, seen: set[int] | None = None) -> int:
    """Conservative retained-metadata estimate used by the hard byte budgets."""

    if seen is None:
        seen = set()
    value_id = id(value)
    if value_id in seen:
        return 0
    seen.add(value_id)

    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        total = sys.getsizeof(value)
        for field in dataclasses.fields(value):
            total += estimate_bytes(getattr(value, field.name), seen)
        return total
    if isinstance(value, dict):
        total = sys.getsizeof(value)
        for key, item in value.items():
            total += estimate_bytes(key, seen) + estimate_bytes(item, seen)
        return total
    if isinstance(value, (list, tuple, set, frozenset)):
        total = sys.getsizeof(value)
        for item in value:
            total += estimate_bytes(item, seen)
        return total
    return sys.getsizeof(value)


class BoundedMap(Generic[K, V]):
    """Registry with hard entry-count and byte caps."""

    def __init__(self, name: str, max_entries: int, max_bytes: int | None = None):
        self.name = name
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self._data: dict[K, V] = {}
        self.used_bytes = 0
        self.peak_bytes = 0

    @staticmethod
    def _cost(key: K, value: V) -> int:
        return estimate_bytes(key) + estimate_bytes(value) + 96

    def put(self, key: K, value: V) -> V:
        cost = self._cost(key, value)
        if key in self._data:
            old_value = self._data[key]
            old_cost = self._cost(key, old_value)
            new_used = self.used_bytes - old_cost + cost
            if self.max_bytes is not None and new_used > self.max_bytes:
                raise MemoryCapExceeded(
                    f"{self.name} byte cap exceeded on replace: "
                    f"used={new_used} cap={self.max_bytes}"
                )
            self._data[key] = value
            self.used_bytes = new_used
            self.peak_bytes = max(self.peak_bytes, self.used_bytes)
            return value

        if len(self._data) >= self.max_entries:
            raise MemoryCapExceeded(
                f"{self.name} entry cap reached: {len(self._data)}/{self.max_entries}"
            )
        if self.max_bytes is not None and self.used_bytes + cost > self.max_bytes:
            raise MemoryCapExceeded(
                f"{self.name} byte cap reached: used={self.used_bytes} "
                f"cost={cost} cap={self.max_bytes}"
            )
        self._data[key] = value
        self.used_bytes += cost
        self.peak_bytes = max(self.peak_bytes, self.used_bytes)
        return value

    def get(self, key: K, default: V | None = None) -> V | None:
        return self._data.get(key, default)

    def pop(self, key: K, default: V | None = None) -> V | None:
        if key not in self._data:
            return default
        value = self._data.pop(key)
        self.used_bytes = max(0, self.used_bytes - self._cost(key, value))
        return value

    def __getitem__(self, key: K) -> V:
        return self._data[key]

    def __contains__(self, key: object) -> bool:
        return key in self._data

    def __len__(self) -> int:
        return len(self._data)

    def __iter__(self) -> Iterator[K]:
        return iter(self._data)

    def keys(self) -> Any:
        return self._data.keys()

    def values(self) -> Any:
        return self._data.values()

    def items(self) -> Any:
        return self._data.items()

    def snapshot(self) -> list[V]:
        return list(self._data.values())

    def usage(self) -> dict[str, int | str | None]:
        return {
            "name": self.name,
            "entries": len(self._data),
            "max_entries": self.max_entries,
            "used_bytes": self.used_bytes,
            "peak_bytes": self.peak_bytes,
            "max_bytes": self.max_bytes,
            "within_caps": (
                len(self._data) <= self.max_entries
                and (self.max_bytes is None or self.peak_bytes <= self.max_bytes)
            ),
        }


class BoundedRing(Generic[V]):
    """Evicting ring with fixed entry and byte bounds."""

    def __init__(self, name: str, max_entries: int, max_bytes: int | None = None):
        self.name = name
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self._items: deque[V] = deque()
        self.used_bytes = 0
        self.peak_bytes = 0
        self.evicted = 0

    @staticmethod
    def _cost(item: V) -> int:
        return estimate_bytes(item) + 64

    def append(self, item: V) -> V:
        cost = self._cost(item)
        if self.max_bytes is not None and cost > self.max_bytes and not self._items:
            raise MemoryCapExceeded(
                f"{self.name} single record exceeds byte cap: cost={cost} cap={self.max_bytes}"
            )
        while (
            len(self._items) >= self.max_entries
            or (
                self.max_bytes is not None
                and self.used_bytes + cost > self.max_bytes
                and self._items
            )
        ):
            old = self._items.popleft()
            self.used_bytes = max(0, self.used_bytes - self._cost(old))
            self.evicted += 1
        self._items.append(item)
        self.used_bytes += cost
        self.peak_bytes = max(self.peak_bytes, self.used_bytes)
        return item

    def latest(self) -> V | None:
        return self._items[-1] if self._items else None

    def snapshot(self) -> list[V]:
        return list(self._items)

    def __len__(self) -> int:
        return len(self._items)

    def __iter__(self) -> Iterator[V]:
        return iter(self._items)

    def usage(self) -> dict[str, int | str | None]:
        return {
            "name": self.name,
            "entries": len(self._items),
            "max_entries": self.max_entries,
            "used_bytes": self.used_bytes,
            "peak_bytes": self.peak_bytes,
            "max_bytes": self.max_bytes,
            "evicted": self.evicted,
            "within_caps": (
                len(self._items) <= self.max_entries
                and (self.max_bytes is None or self.peak_bytes <= self.max_bytes)
            ),
        }


class BoundedLRUMap(Generic[K, V]):
    """LRU registry with hard entry-count and byte caps and old-record eviction."""

    def __init__(self, name: str, max_entries: int, max_bytes: int | None = None):
        self.name = name
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self._data: OrderedDict[K, V] = OrderedDict()
        self.used_bytes = 0
        self.peak_bytes = 0
        self.evicted = 0

    @staticmethod
    def _cost(key: K, value: V) -> int:
        return estimate_bytes(key) + estimate_bytes(value) + 96

    def _evict_one(self) -> None:
        key, value = self._data.popitem(last=False)
        self.used_bytes = max(0, self.used_bytes - self._cost(key, value))
        self.evicted += 1

    def put(self, key: K, value: V) -> V:
        cost = self._cost(key, value)
        if key in self._data:
            old_value = self._data[key]
            old_cost = self._cost(key, old_value)
            self.used_bytes = self.used_bytes - old_cost + cost
            self._data[key] = value
            self._data.move_to_end(key)
            if self.max_bytes is not None and self.used_bytes > self.max_bytes:
                while self._data and self.used_bytes > self.max_bytes and key not in list(self._data)[:1]:
                    self._evict_one()
            self.peak_bytes = max(self.peak_bytes, self.used_bytes)
            return value

        if self.max_bytes is not None and cost > self.max_bytes:
            raise MemoryCapExceeded(
                f"{self.name} single record exceeds byte cap: cost={cost} cap={self.max_bytes}"
            )
        while len(self._data) >= self.max_entries or (
            self.max_bytes is not None and self.used_bytes + cost > self.max_bytes
        ):
            self._evict_one()
        self._data[key] = value
        self.used_bytes += cost
        self.peak_bytes = max(self.peak_bytes, self.used_bytes)
        return value

    def get(self, key: K, default: V | None = None) -> V | None:
        if key in self._data:
            self._data.move_to_end(key)
            return self._data[key]
        return default

    def __getitem__(self, key: K) -> V:
        return self._data[key]

    def __contains__(self, key: object) -> bool:
        return key in self._data

    def __len__(self) -> int:
        return len(self._data)

    def keys(self) -> Any:
        return self._data.keys()

    def values(self) -> Any:
        return self._data.values()

    def items(self) -> Any:
        return self._data.items()

    def usage(self) -> dict[str, int | str | None]:
        return {
            "name": self.name,
            "entries": len(self._data),
            "max_entries": self.max_entries,
            "used_bytes": self.used_bytes,
            "peak_bytes": self.peak_bytes,
            "max_bytes": self.max_bytes,
            "evicted": self.evicted,
            "within_caps": (
                len(self._data) <= self.max_entries
                and (self.max_bytes is None or self.peak_bytes <= self.max_bytes)
            ),
        }
