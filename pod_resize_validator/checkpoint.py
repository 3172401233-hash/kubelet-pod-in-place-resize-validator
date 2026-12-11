from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path
from typing import Any

from .bounded import BoundedRing
from .config import ValidatorConfig
from .errors import CheckpointError
from .models import CheckpointRecord


class CheckpointStore:
    """Bounded, checksummed checkpoint history with atomic file persistence."""

    def __init__(
        self,
        max_records: int = 384,
        max_bytes: int | None = 512 * 1024,
    ) -> None:
        self.ring = BoundedRing("checkpoints", max_records, max_bytes)

    def save(self, record: CheckpointRecord) -> CheckpointRecord:
        if not record.verify():
            raise CheckpointError(
                f"refusing to save unchecked checkpoint {record.checkpoint_id}"
            )
        self.ring.append(record)
        return record

    def records(self) -> list[CheckpointRecord]:
        return self.ring.snapshot()

    def latest(self, pod_id: str) -> CheckpointRecord | None:
        matches = [record for record in self.ring if record.pod_id == pod_id]
        return matches[-1] if matches else None

    def latest_by_pod(self) -> dict[str, CheckpointRecord]:
        latest: dict[str, CheckpointRecord] = {}
        for record in self.ring:
            latest[record.pod_id] = record
        return latest

    def verify_all(self) -> list[str]:
        return [
            record.checkpoint_id
            for record in self.ring
            if not record.verify()
        ]

    def usage(self) -> dict[str, Any]:
        usage = self.ring.usage()
        usage["store"] = "checkpoint"
        return usage

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema": "pod-resize-checkpoints/1",
            "records": [record.to_dict() for record in self.ring],
        }

    @classmethod
    def from_dict(
        cls,
        data: dict[str, Any],
        config: ValidatorConfig | None = None,
    ) -> CheckpointStore:
        config = config or ValidatorConfig()
        store = cls(config.max_checkpoint_records, config.checkpoint_bytes)
        for raw in data.get("records", []):
            record = CheckpointRecord.from_dict(raw)
            if not record.verify():
                raise CheckpointError(f"corrupt checkpoint {record.checkpoint_id}")
            try:
                store.save(record)
            except Exception:
                # Loading a bounded history should keep the newest recoverable
                # tail rather than failing an entire restart simulation.
                continue
        return store

    def write_file(self, path: str | Path) -> Path:
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        payload = json.dumps(self.to_dict(), ensure_ascii=False, indent=2, sort_keys=False)
        fd, temporary_name = tempfile.mkstemp(
            prefix=f".{target.name}.", suffix=".tmp", dir=str(target.parent)
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write(payload)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary_name, target)
            directory_fd = os.open(str(target.parent), os.O_RDONLY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
        except BaseException:
            try:
                os.unlink(temporary_name)
            except FileNotFoundError:
                pass
            raise
        return target

    @classmethod
    def read_file(
        cls,
        path: str | Path,
        config: ValidatorConfig | None = None,
    ) -> CheckpointStore:
        target = Path(path)
        data = json.loads(target.read_text(encoding="utf-8"))
        return cls.from_dict(data, config)
