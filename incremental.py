import logging
from typing import Dict, List, Optional, Tuple, Set
from models import FileEntry, ChangeRecord, ChangeType, Snapshot

logger = logging.getLogger(__name__)


class IncrementalCalculator:
    def __init__(self):
        pass

    def compute_changes(
        self,
        current_entries: Dict[str, FileEntry],
        previous_snapshot: Optional[Snapshot],
    ) -> Tuple[Dict[str, FileEntry], List[ChangeRecord]]:
        previous_files: Dict[str, FileEntry] = {}
        if previous_snapshot is not None:
            previous_files = previous_snapshot.files

        changes: List[ChangeRecord] = []
        current_paths: Set[str] = set(current_entries.keys())
        previous_paths: Set[str] = set(previous_files.keys())

        added_paths = current_paths - previous_paths
        deleted_paths = previous_paths - current_paths
        common_paths = current_paths & previous_paths

        for path in sorted(added_paths):
            entry = current_entries[path]
            changes.append(ChangeRecord(
                path=path,
                change_type=ChangeType.ADDED,
                old_entry=None,
                new_entry=entry,
            ))
            logger.debug(f"[ADD] {path}")

        for path in sorted(deleted_paths):
            old_entry = previous_files[path]
            changes.append(ChangeRecord(
                path=path,
                change_type=ChangeType.DELETED,
                old_entry=old_entry,
                new_entry=None,
            ))
            logger.debug(f"[DEL] {path}")

        for path in sorted(common_paths):
            old_entry = previous_files[path]
            new_entry = current_entries[path]
            if self._entries_differ(old_entry, new_entry):
                changes.append(ChangeRecord(
                    path=path,
                    change_type=ChangeType.MODIFIED,
                    old_entry=old_entry,
                    new_entry=new_entry,
                ))
                logger.debug(f"[MOD] {path}")

        snapshot_files = self._build_snapshot_files(
            current_entries, previous_files, changes
        )
        return snapshot_files, changes

    def _entries_differ(self, old: FileEntry, new: FileEntry) -> bool:
        if old.is_dir != new.is_dir:
            return True
        if old.is_dir:
            return False
        if old.sha256 != new.sha256:
            return True
        if old.size != new.size:
            return True
        return False

    def _build_snapshot_files(
        self,
        current_entries: Dict[str, FileEntry],
        previous_files: Dict[str, FileEntry],
        changes: List[ChangeRecord],
    ) -> Dict[str, FileEntry]:
        result: Dict[str, FileEntry] = {}
        changed_paths: Set[str] = {c.path for c in changes}

        for path, entry in current_entries.items():
            result[path] = entry

        if previous_files:
            deleted_paths = {
                c.path for c in changes if c.change_type == ChangeType.DELETED
            }
            modified_or_added = {
                c.path for c in changes
                if c.change_type in (ChangeType.ADDED, ChangeType.MODIFIED)
            }
            for path, entry in previous_files.items():
                if path in result:
                    continue
                if path in deleted_paths:
                    continue
                result[path] = entry

        return result

    def compute_new_blobs(
        self,
        changes: List[ChangeRecord],
        existing_blob_hashes: Set[str],
    ) -> Set[str]:
        new_blobs: Set[str] = set()
        for change in changes:
            if change.change_type in (ChangeType.ADDED, ChangeType.MODIFIED):
                if change.new_entry and not change.new_entry.is_dir:
                    h = change.new_entry.sha256
                    if h not in existing_blob_hashes:
                        new_blobs.add(h)
        return new_blobs

    def stats(self, changes: List[ChangeRecord]) -> Dict[str, int]:
        stats = {"added": 0, "modified": 0, "deleted": 0, "unchanged": 0}
        for c in changes:
            if c.change_type == ChangeType.ADDED:
                stats["added"] += 1
            elif c.change_type == ChangeType.MODIFIED:
                stats["modified"] += 1
            elif c.change_type == ChangeType.DELETED:
                stats["deleted"] += 1
        return stats
