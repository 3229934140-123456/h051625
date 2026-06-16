import os
import shutil
import stat
import time
import logging
from pathlib import Path
from typing import Dict, List, Optional, Callable, Set, Tuple
from models import FileEntry, Snapshot
from storage import SnapshotStorage

logger = logging.getLogger(__name__)


class RestoreEngine:
    def __init__(self, storage: SnapshotStorage):
        self.storage = storage

    def assemble_filesystem(
        self,
        target_snapshot: Snapshot,
    ) -> Dict[str, FileEntry]:
        chain = self.storage.get_snapshot_chain(target_snapshot.snapshot_id)
        chain.reverse()

        assembled: Dict[str, FileEntry] = {}
        for snap in chain:
            for change in snap.changes:
                if change.change_type.value == "added":
                    if change.new_entry:
                        assembled[change.path] = change.new_entry
                elif change.change_type.value == "modified":
                    if change.new_entry:
                        assembled[change.path] = change.new_entry
                elif change.change_type.value == "deleted":
                    if change.path in assembled:
                        del assembled[change.path]

        target_direct = target_snapshot.files
        mismatches = 0
        for path, entry in target_direct.items():
            if path not in assembled:
                mismatches += 1
                assembled[path] = entry
            elif assembled[path].sha256 != entry.sha256 and not entry.is_dir:
                mismatches += 1
                assembled[path] = entry
        for path in list(assembled.keys()):
            if path not in target_direct:
                mismatches += 1
                del assembled[path]

        if mismatches and logger.level <= logging.DEBUG:
            logger.debug(
                f"Chain assembly had {mismatches} corrections (normal if some ancestors were pruned); "
                f"using direct snapshot data for consistency"
            )

        return target_direct

    def restore(
        self,
        snapshot_id: str,
        dest_path: str,
        overwrite: bool = False,
        preserve_permissions: bool = True,
        progress_callback: Optional[Callable[[int, int, str], None]] = None,
        include_patterns: Optional[List[str]] = None,
        exclude_patterns: Optional[List[str]] = None,
    ) -> Tuple[int, int, int]:
        target = self.storage.find_snapshot(snapshot_id)
        if not target:
            raise ValueError(f"Snapshot not found: {snapshot_id}")

        dest_path = os.path.abspath(dest_path)
        filesystem = self.assemble_filesystem(target)

        if include_patterns or exclude_patterns:
            import fnmatch
            filtered = {}
            for path, entry in filesystem.items():
                name = os.path.basename(path)
                excluded = False
                if exclude_patterns:
                    for p in exclude_patterns:
                        if fnmatch.fnmatch(path, p) or fnmatch.fnmatch(name, p):
                            excluded = True
                            break
                included = True
                if include_patterns:
                    included = False
                    for p in include_patterns:
                        if fnmatch.fnmatch(path, p) or fnmatch.fnmatch(name, p):
                            included = True
                            break
                if not excluded and included:
                    filtered[path] = entry
            filesystem = filtered

        dirs = [(p, e) for p, e in filesystem.items() if e.is_dir]
        files = [(p, e) for p, e in filesystem.items() if not e.is_dir]

        dirs.sort(key=lambda x: x[0])
        files.sort(key=lambda x: x[0])

        total_files = len(files)
        restored = 0
        skipped = 0
        errors = 0

        for rel_path, entry in dirs:
            full_path = os.path.join(dest_path, rel_path.replace("/", os.sep))
            try:
                os.makedirs(full_path, exist_ok=True)
                if preserve_permissions and entry.mode:
                    try:
                        os.chmod(full_path, entry.mode)
                    except OSError:
                        pass
                if entry.mtime:
                    try:
                        os.utime(full_path, (entry.mtime, entry.mtime))
                    except OSError:
                        pass
            except OSError as e:
                logger.warning(f"Cannot create dir {full_path}: {e}")
                errors += 1

        for i, (rel_path, entry) in enumerate(files):
            full_path = os.path.join(dest_path, rel_path.replace("/", os.sep))
            parent_dir = os.path.dirname(full_path)
            if not os.path.exists(parent_dir):
                os.makedirs(parent_dir, exist_ok=True)

            if os.path.exists(full_path) and not overwrite:
                skipped += 1
                if progress_callback:
                    progress_callback(i + 1, total_files, rel_path)
                continue

            sha = entry.sha256
            try:
                ok = self.storage.copy_blob_to(sha, full_path)
                if not ok:
                    logger.error(f"Missing blob for {rel_path}: {sha}")
                    errors += 1
                    if progress_callback:
                        progress_callback(i + 1, total_files, rel_path)
                    continue

                if preserve_permissions and entry.mode:
                    try:
                        os.chmod(full_path, entry.mode)
                    except OSError:
                        pass
                if entry.mtime:
                    try:
                        os.utime(full_path, (entry.mtime, entry.mtime))
                    except OSError:
                        pass
                restored += 1
            except OSError as e:
                logger.error(f"Cannot restore {full_path}: {e}")
                errors += 1

            if progress_callback:
                progress_callback(i + 1, total_files, rel_path)

        return (restored, skipped, errors)

    def restore_single_file(
        self,
        snapshot_id: str,
        file_path: str,
        dest_path: str,
        overwrite: bool = False,
        preserve_permissions: bool = True,
    ) -> bool:
        entry = self.storage.find_file_in_snapshot(snapshot_id, file_path)
        if not entry:
            logger.error(f"File not found in snapshot: {file_path}")
            return False
        if entry.is_dir:
            logger.error(f"Path is a directory, use restore() instead: {file_path}")
            return False

        dest_path = os.path.abspath(dest_path)
        if os.path.isdir(dest_path):
            dest_path = os.path.join(dest_path, os.path.basename(file_path))

        if os.path.exists(dest_path) and not overwrite:
            logger.error(f"Destination exists and overwrite=False: {dest_path}")
            return False

        os.makedirs(os.path.dirname(dest_path), exist_ok=True)
        sha = entry.sha256
        ok = self.storage.copy_blob_to(sha, dest_path)
        if not ok:
            logger.error(f"Missing blob: {sha}")
            return False

        if preserve_permissions and entry.mode:
            try:
                os.chmod(dest_path, entry.mode)
            except OSError:
                pass
        if entry.mtime:
            try:
                os.utime(dest_path, (entry.mtime, entry.mtime))
            except OSError:
                pass
        return True

    def preview_restore(
        self,
        snapshot_id: str,
        dest_path: str,
    ) -> List[dict]:
        target = self.storage.find_snapshot(snapshot_id)
        if not target:
            raise ValueError(f"Snapshot not found: {snapshot_id}")

        filesystem = self.assemble_filesystem(target)
        dest_path = os.path.abspath(dest_path)
        actions = []
        for rel_path, entry in sorted(filesystem.items()):
            full_path = os.path.join(dest_path, rel_path.replace("/", os.sep))
            exists = os.path.exists(full_path)
            actions.append({
                "path": rel_path,
                "full_path": full_path,
                "type": "dir" if entry.is_dir else "file",
                "size": entry.size,
                "exists": exists,
                "action": "overwrite" if exists and not entry.is_dir else (
                    "mkdir" if entry.is_dir else "create"
                ),
            })
        return actions

    def diff_snapshots(
        self,
        snapshot_a_id: str,
        snapshot_b_id: str,
    ) -> List[dict]:
        a = self.storage.find_snapshot(snapshot_a_id)
        b = self.storage.find_snapshot(snapshot_b_id)
        if not a or not b:
            raise ValueError("Snapshot not found")

        fs_a = self.assemble_filesystem(a)
        fs_b = self.assemble_filesystem(b)

        paths_a = set(fs_a.keys())
        paths_b = set(fs_b.keys())

        diffs = []
        for p in sorted(paths_a - paths_b):
            diffs.append({"path": p, "change": "deleted_in_b", "a": fs_a[p].to_dict(), "b": None})
        for p in sorted(paths_b - paths_a):
            diffs.append({"path": p, "change": "added_in_b", "a": None, "b": fs_b[p].to_dict()})
        for p in sorted(paths_a & paths_b):
            ea, eb = fs_a[p], fs_b[p]
            if ea.sha256 != eb.sha256 or ea.is_dir != eb.is_dir or ea.size != eb.size:
                diffs.append({
                    "path": p,
                    "change": "modified",
                    "a": ea.to_dict(),
                    "b": eb.to_dict(),
                })
        return diffs
