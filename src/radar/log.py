"""A small durable, partitioned, append-only log: one JSON-lines file per partition.

An offset is the byte position of a record, so a consumer resumes with a single seek.
There must be only one writer; any number of readers can follow it.
"""

import json
import os
import zlib
from pathlib import Path


class PartitionedLog:
    def __init__(self, root: Path, partitions: int = 4):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        meta = self.root / "meta.json"
        if not meta.exists():
            meta.write_text(json.dumps({"partitions": partitions}))
        # The partition count is fixed at creation: changing it would move keys around.
        self.partitions = json.loads(meta.read_text())["partitions"]

    def path(self, partition: int) -> Path:
        return self.root / f"partition-{partition}.jsonl"

    def partition_for(self, key: str) -> int:
        return zlib.crc32(key.encode()) % self.partitions

    def recover(self) -> None:
        """Writer start-up: cut off a half-written last record left by a crash."""
        for partition in range(self.partitions):
            path = self.path(partition)
            if path.exists():
                data = path.read_bytes()
                if data and not data.endswith(b"\n"):
                    os.truncate(path, data.rfind(b"\n") + 1)

    def append(self, records: list[tuple[str, dict]]) -> None:
        """Append (key, value) records and fsync before returning."""
        by_partition: dict[int, list[str]] = {}
        for key, value in records:
            line = json.dumps(value, ensure_ascii=False) + "\n"
            by_partition.setdefault(self.partition_for(key), []).append(line)
        for partition, lines in by_partition.items():
            with self.path(partition).open("ab") as f:
                f.write("".join(lines).encode())
                f.flush()
                os.fsync(f.fileno())

    def read(self, partition: int, offset: int = 0, limit: int = 1000) -> tuple[list[dict], int]:
        """Return up to `limit` complete records from `offset`, and the next offset."""
        path = self.path(partition)
        records: list[dict] = []
        if not path.exists():
            return records, offset
        with path.open("rb") as f:
            f.seek(offset)
            while len(records) < limit:
                line = f.readline()
                if not line.endswith(b"\n"):  # end of file, or a record still being written
                    break
                records.append(json.loads(line))
                offset += len(line)
        return records, offset
