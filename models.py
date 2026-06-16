import os
import json
import time
import hashlib
from dataclasses import dataclass, field, asdict
from typing import Dict, List, Optional, Set, Tuple
from pathlib import Path
from enum import Enum


class ChangeType(Enum):
    ADDED = "added"
    MODIFIED = "modified"
    DELETED = "deleted"
    UNCHANGED = "unchanged"


@dataclass
class FileEntry:
    path: str
    size: int
    mtime: float
    sha256: str
    is_dir: bool = False
    mode: int = 0o644

    def to_dict(self) -> dict:
        d = asdict(self)
        return d

    @classmethod
    def from_dict(cls, d: dict) -> "FileEntry":
        return cls(**d)

    def content_hash(self) -> str:
        if self.is_dir:
            h = hashlib.sha256()
            h.update(f"dir:{self.path}".encode("utf-8"))
            return h.hexdigest()
        return self.sha256


@dataclass
class ChangeRecord:
    path: str
    change_type: ChangeType
    old_entry: Optional[FileEntry] = None
    new_entry: Optional[FileEntry] = None

    def to_dict(self) -> dict:
        return {
            "path": self.path,
            "change_type": self.change_type.value,
            "old_entry": self.old_entry.to_dict() if self.old_entry else None,
            "new_entry": self.new_entry.to_dict() if self.new_entry else None,
        }

    @classmethod
    def from_dict(cls, d: dict) -> "ChangeRecord":
        return cls(
            path=d["path"],
            change_type=ChangeType(d["change_type"]),
            old_entry=FileEntry.from_dict(d["old_entry"]) if d["old_entry"] else None,
            new_entry=FileEntry.from_dict(d["new_entry"]) if d["new_entry"] else None,
        )


@dataclass
class Snapshot:
    snapshot_id: str
    parent_id: Optional[str]
    timestamp: float
    source_path: str
    files: Dict[str, FileEntry] = field(default_factory=dict)
    changes: List[ChangeRecord] = field(default_factory=list)
    message: str = ""

    def to_dict(self) -> dict:
        return {
            "snapshot_id": self.snapshot_id,
            "parent_id": self.parent_id,
            "timestamp": self.timestamp,
            "source_path": self.source_path,
            "files": {k: v.to_dict() for k, v in self.files.items()},
            "changes": [c.to_dict() for c in self.changes],
            "message": self.message,
        }

    @classmethod
    def from_dict(cls, d: dict) -> "Snapshot":
        files = {k: FileEntry.from_dict(v) for k, v in d["files"].items()}
        changes = [ChangeRecord.from_dict(c) for c in d["changes"]]
        return cls(
            snapshot_id=d["snapshot_id"],
            parent_id=d["parent_id"],
            timestamp=d["timestamp"],
            source_path=d["source_path"],
            files=files,
            changes=changes,
            message=d.get("message", ""),
        )

    def summary(self) -> str:
        added = sum(1 for c in self.changes if c.change_type == ChangeType.ADDED)
        modified = sum(1 for c in self.changes if c.change_type == ChangeType.MODIFIED)
        deleted = sum(1 for c in self.changes if c.change_type == ChangeType.DELETED)
        time_str = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(self.timestamp))
        return (
            f"Snapshot {self.snapshot_id[:8]} @ {time_str} | "
            f"+{added} ~{modified} -{deleted} | {len(self.files)} files | {self.message}"
        )


@dataclass
class BlobInfo:
    sha256: str
    size: int
    ref_count: int = 0
    snapshots: Set[str] = field(default_factory=set)

    def to_dict(self) -> dict:
        return {
            "sha256": self.sha256,
            "size": self.size,
            "ref_count": self.ref_count,
            "snapshots": list(self.snapshots),
        }

    @classmethod
    def from_dict(cls, d: dict) -> "BlobInfo":
        return cls(
            sha256=d["sha256"],
            size=d["size"],
            ref_count=d["ref_count"],
            snapshots=set(d["snapshots"]),
        )


@dataclass
class RepositoryConfig:
    repo_path: str
    source_path: str
    encryption_enabled: bool = False
    compression_enabled: bool = True
    chunk_size: int = 1024 * 1024 * 4

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict) -> "RepositoryConfig":
        return cls(**d)


class RetentionPolicy:
    def __init__(
        self,
        keep_last_n: Optional[int] = None,
        keep_hourly: Optional[int] = None,
        keep_daily: Optional[int] = None,
        keep_weekly: Optional[int] = None,
        keep_monthly: Optional[int] = None,
        keep_yearly: Optional[int] = None,
    ):
        self.keep_last_n = keep_last_n
        self.keep_hourly = keep_hourly
        self.keep_daily = keep_daily
        self.keep_weekly = keep_weekly
        self.keep_monthly = keep_monthly
        self.keep_yearly = keep_yearly

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict) -> "RetentionPolicy":
        return cls(**d)

    def description(self) -> str:
        parts = []
        if self.keep_last_n:
            parts.append(f"last {self.keep_last_n}")
        if self.keep_hourly:
            parts.append(f"{self.keep_hourly} hourly")
        if self.keep_daily:
            parts.append(f"{self.keep_daily} daily")
        if self.keep_weekly:
            parts.append(f"{self.keep_weekly} weekly")
        if self.keep_monthly:
            parts.append(f"{self.keep_monthly} monthly")
        if self.keep_yearly:
            parts.append(f"{self.keep_yearly} yearly")
        return ", ".join(parts) if parts else "keep all"
