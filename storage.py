import os
import json
import uuid
import shutil
import time
import logging
import zlib
from pathlib import Path
from typing import Dict, List, Optional, Set, Tuple, Iterator
from models import (
    FileEntry,
    Snapshot,
    BlobInfo,
    RepositoryConfig,
    ChangeType,
    ChangeRecord,
)

logger = logging.getLogger(__name__)


class SnapshotStorage:
    REPO_MARKER = ".ibackup_repo"
    CONFIG_FILE = "config.json"
    INDEX_FILE = "index.json"
    SNAPSHOTS_DIR = "snapshots"
    BLOBS_DIR = "blobs"
    BLOB_INDEX = "blob_index.json"

    def __init__(self, repo_path: str):
        self.repo_path = os.path.abspath(repo_path)
        self.config: Optional[RepositoryConfig] = None
        self._blob_index: Dict[str, BlobInfo] = {}
        self._snapshot_index: Dict[str, dict] = {}
        self._snapshots_dir = os.path.join(self.repo_path, self.SNAPSHOTS_DIR)
        self._blobs_dir = os.path.join(self.repo_path, self.BLOBS_DIR)
        self._loaded = False

    @classmethod
    def init_repo(cls, repo_path: str, source_path: str,
                  compression: bool = True) -> "SnapshotStorage":
        repo_path = os.path.abspath(repo_path)
        if os.path.exists(repo_path):
            if not os.path.isdir(repo_path):
                raise ValueError(f"Repo path exists but is not a directory: {repo_path}")
            contents = os.listdir(repo_path)
            if contents and cls.REPO_MARKER not in contents:
                raise ValueError(f"Directory not empty and not a repo: {repo_path}")

        os.makedirs(repo_path, exist_ok=True)
        snapshots_dir = os.path.join(repo_path, cls.SNAPSHOTS_DIR)
        blobs_dir = os.path.join(repo_path, cls.BLOBS_DIR)
        os.makedirs(snapshots_dir, exist_ok=True)
        os.makedirs(blobs_dir, exist_ok=True)
        for i in range(256):
            sub = os.path.join(blobs_dir, f"{i:02x}")
            os.makedirs(sub, exist_ok=True)

        marker = os.path.join(repo_path, cls.REPO_MARKER)
        with open(marker, "w") as f:
            f.write("incremental-backup-repo-v1\n")

        config = RepositoryConfig(
            repo_path=repo_path,
            source_path=os.path.abspath(source_path),
            compression_enabled=compression,
        )
        config_path = os.path.join(repo_path, cls.CONFIG_FILE)
        with open(config_path, "w", encoding="utf-8") as f:
            json.dump(config.to_dict(), f, indent=2, ensure_ascii=False)

        storage = cls(repo_path)
        storage.config = config
        storage._save_blob_index()
        storage._save_snapshot_index()
        storage._loaded = True
        return storage

    @classmethod
    def open_repo(cls, repo_path: str) -> "SnapshotStorage":
        repo_path = os.path.abspath(repo_path)
        marker = os.path.join(repo_path, cls.REPO_MARKER)
        if not os.path.exists(marker):
            raise ValueError(f"Not a valid backup repository: {repo_path}")
        storage = cls(repo_path)
        storage._load_all()
        return storage

    def _load_all(self):
        config_path = os.path.join(self.repo_path, self.CONFIG_FILE)
        with open(config_path, "r", encoding="utf-8") as f:
            self.config = RepositoryConfig.from_dict(json.load(f))
        self._load_blob_index()
        self._load_snapshot_index()
        self._loaded = True

    def _blob_path(self, sha256: str) -> str:
        prefix = sha256[:2]
        return os.path.join(self._blobs_dir, prefix, sha256[2:])

    def _snapshot_path(self, snapshot_id: str) -> str:
        return os.path.join(self._snapshots_dir, f"{snapshot_id}.json")

    def _load_blob_index(self):
        path = os.path.join(self.repo_path, self.BLOB_INDEX)
        if os.path.exists(path):
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
            self._blob_index = {k: BlobInfo.from_dict(v) for k, v in data.items()}
        else:
            self._blob_index = {}

    def _save_blob_index(self):
        path = os.path.join(self.repo_path, self.BLOB_INDEX)
        data = {k: v.to_dict() for k, v in self._blob_index.items()}
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
        os.replace(tmp, path)

    def reload_indexes(self):
        self._load_snapshot_index()
        self._load_blob_index()

    def _load_snapshot_index(self):
        path = os.path.join(self.repo_path, self.INDEX_FILE)
        if os.path.exists(path):
            with open(path, "r", encoding="utf-8") as f:
                self._snapshot_index = json.load(f)
        else:
            self._snapshot_index = {}

    def _save_snapshot_index(self):
        path = os.path.join(self.repo_path, self.INDEX_FILE)
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(self._snapshot_index, f, indent=2, ensure_ascii=False)
        os.replace(tmp, path)

    def has_blob(self, sha256: str) -> bool:
        if sha256 in self._blob_index:
            return True
        blob_path = self._blob_path(sha256)
        return os.path.exists(blob_path)

    def store_blob(self, src_file: str, sha256: str, snapshot_id: str, size: int) -> bool:
        if sha256 in self._blob_index:
            info = self._blob_index[sha256]
            if snapshot_id not in info.snapshots:
                info.ref_count += 1
                info.snapshots.add(snapshot_id)
            return False

        blob_path = self._blob_path(sha256)
        os.makedirs(os.path.dirname(blob_path), exist_ok=True)

        if self.config and self.config.compression_enabled:
            with open(src_file, "rb") as f_src:
                data = f_src.read()
            compressed = zlib.compress(data, level=6)
            with open(blob_path, "wb") as f_dst:
                f_dst.write(b"IBZ1" + compressed)
        else:
            shutil.copy2(src_file, blob_path)

        info = BlobInfo(
            sha256=sha256,
            size=size,
            ref_count=1,
            snapshots={snapshot_id},
        )
        self._blob_index[sha256] = info
        return True

    def read_blob(self, sha256: str) -> Optional[bytes]:
        blob_path = self._blob_path(sha256)
        if not os.path.exists(blob_path):
            return None
        with open(blob_path, "rb") as f:
            header = f.read(4)
            f.seek(0)
            if header == b"IBZ1":
                data = f.read()
                return zlib.decompress(data[4:])
            else:
                return f.read()

    def copy_blob_to(self, sha256: str, dest_file: str) -> bool:
        data = self.read_blob(sha256)
        if data is None:
            return False
        os.makedirs(os.path.dirname(dest_file), exist_ok=True)
        with open(dest_file, "wb") as f:
            f.write(data)
        return True

    def get_blob_info(self, sha256: str) -> Optional[BlobInfo]:
        return self._blob_index.get(sha256)

    def all_blob_hashes(self) -> Set[str]:
        return set(self._blob_index.keys())

    def create_snapshot(
        self,
        files: Dict[str, FileEntry],
        changes: List[ChangeRecord],
        parent_snapshot: Optional[Snapshot],
        message: str = "",
    ) -> Snapshot:
        snapshot_id = uuid.uuid4().hex
        timestamp = time.time()
        parent_id = parent_snapshot.snapshot_id if parent_snapshot else None

        snapshot = Snapshot(
            snapshot_id=snapshot_id,
            parent_id=parent_id,
            timestamp=timestamp,
            source_path=self.config.source_path if self.config else "",
            files=files,
            changes=changes,
            message=message,
        )

        new_blobs: Set[str] = set()
        for change in changes:
            if change.change_type in (ChangeType.ADDED, ChangeType.MODIFIED):
                if change.new_entry and not change.new_entry.is_dir:
                    new_blobs.add(change.new_entry.sha256)

        inherited_blobs: Set[str] = set()
        if parent_snapshot:
            current_shas = {e.sha256 for e in files.values() if not e.is_dir}
            new_and_modified_shas = new_blobs
            for sha in current_shas - new_and_modified_shas:
                if sha in self._blob_index:
                    inherited_blobs.add(sha)

        logger.info(
            f"Snapshot {snapshot_id[:8]}: "
            f"{len(new_blobs)} new blobs, "
            f"{len(inherited_blobs)} inherited from parent"
        )

        for sha in new_blobs:
            if sha in self._blob_index:
                info = self._blob_index[sha]
                if "pending" in info.snapshots:
                    info.snapshots.discard("pending")
                info.snapshots.add(snapshot_id)

        for sha in inherited_blobs:
            info = self._blob_index[sha]
            info.ref_count += 1
            info.snapshots.add(snapshot_id)

        self._save_snapshot(snapshot)
        self._snapshot_index[snapshot_id] = {
            "timestamp": timestamp,
            "parent_id": parent_id,
            "num_files": len(files),
            "message": message,
            "source_path": snapshot.source_path,
        }
        self._save_snapshot_index()
        self._save_blob_index()
        return snapshot

    def _save_snapshot(self, snapshot: Snapshot):
        path = self._snapshot_path(snapshot.snapshot_id)
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(snapshot.to_dict(), f, indent=2, ensure_ascii=False)
        os.replace(tmp, path)

    def load_snapshot(self, snapshot_id: str) -> Optional[Snapshot]:
        path = self._snapshot_path(snapshot_id)
        if not os.path.exists(path):
            return None
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        return Snapshot.from_dict(data)

    def find_snapshot(self, identifier: str) -> Optional[Snapshot]:
        if len(identifier) >= 8 and identifier in self._snapshot_index:
            return self.load_snapshot(identifier)
        for sid in self._snapshot_index:
            if sid.startswith(identifier):
                return self.load_snapshot(sid)
        try:
            t = time.strptime(identifier, "%Y-%m-%d_%H-%M-%S")
            target = time.mktime(t)
            best = None
            best_diff = float("inf")
            for sid, info in self._snapshot_index.items():
                diff = abs(info["timestamp"] - target)
                if diff < best_diff:
                    best_diff = diff
                    best = sid
            if best and best_diff < 86400:
                return self.load_snapshot(best)
        except ValueError:
            pass
        try:
            idx = int(identifier)
            snapshots = self.list_snapshots()
            if 0 <= idx < len(snapshots):
                return snapshots[idx]
        except ValueError:
            pass
        return None

    def list_snapshots(self) -> List[Snapshot]:
        ids = sorted(
            self._snapshot_index.keys(),
            key=lambda sid: self._snapshot_index[sid]["timestamp"],
        )
        result = []
        for sid in ids:
            snap = self.load_snapshot(sid)
            if snap:
                result.append(snap)
        return result

    def latest_snapshot(self) -> Optional[Snapshot]:
        snaps = self.list_snapshots()
        return snaps[-1] if snaps else None

    def get_snapshot_chain(self, snapshot_id: str) -> List[Snapshot]:
        chain: List[Snapshot] = []
        current = self.load_snapshot(snapshot_id)
        while current:
            chain.append(current)
            if not current.parent_id:
                break
            current = self.load_snapshot(current.parent_id)
        return chain

    def delete_snapshot(self, snapshot_id: str) -> Tuple[int, int]:
        if snapshot_id not in self._snapshot_index:
            return (0, 0)

        snap = self.load_snapshot(snapshot_id)
        if not snap:
            return (0, 0)

        all_snaps = self.list_snapshots()
        other_hashes: Set[str] = set()
        for s in all_snaps:
            if s.snapshot_id == snapshot_id:
                continue
            for entry in s.files.values():
                if not entry.is_dir:
                    other_hashes.add(entry.sha256)

        unique_shas_in_snap: Set[str] = set()
        for entry in snap.files.values():
            if not entry.is_dir:
                unique_shas_in_snap.add(entry.sha256)

        orphan_blobs: List[str] = []
        freed_bytes = 0
        for sha in unique_shas_in_snap:
            if sha not in self._blob_index:
                continue
            info = self._blob_index[sha]
            info.snapshots.discard(snapshot_id)
            info.ref_count -= 1
            if info.ref_count <= 0 and sha not in other_hashes:
                orphan_blobs.append(sha)
                freed_bytes += info.size

        for sha in orphan_blobs:
            blob_path = self._blob_path(sha)
            if os.path.exists(blob_path):
                try:
                    os.remove(blob_path)
                except OSError:
                    pass
            del self._blob_index[sha]

        snap_path = self._snapshot_path(snapshot_id)
        if os.path.exists(snap_path):
            os.remove(snap_path)
        del self._snapshot_index[snapshot_id]

        self._save_snapshot_index()
        self._save_blob_index()
        return (len(orphan_blobs), freed_bytes)

    def find_file_in_snapshot(self, snapshot_id: str, file_path: str) -> Optional[FileEntry]:
        snap = self.load_snapshot(snapshot_id)
        if not snap:
            return None
        normalized = file_path.replace("\\", "/")
        if normalized in snap.files:
            return snap.files[normalized]
        return None

    def find_file_across_snapshots(self, file_path: str) -> List[Tuple[Snapshot, FileEntry]]:
        normalized = file_path.replace("\\", "/")
        results = []
        for snap in self.list_snapshots():
            if normalized in snap.files:
                results.append((snap, snap.files[normalized]))
        return results

    def total_stats(self) -> dict:
        total_size = sum(info.size for info in self._blob_index.values())
        total_unique = len(self._blob_index)
        all_snaps = self.list_snapshots()
        logical_size = 0
        for snap in all_snaps:
            for entry in snap.files.values():
                if not entry.is_dir:
                    logical_size += entry.size
        return {
            "num_snapshots": len(all_snaps),
            "unique_blobs": total_unique,
            "physical_size": total_size,
            "logical_size": logical_size,
            "dedupe_ratio": logical_size / total_size if total_size > 0 else 1.0,
        }
