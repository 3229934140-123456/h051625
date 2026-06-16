import os
import json
import logging
import hashlib
import glob
import shutil
from typing import List, Dict, Set, Tuple, Optional
from models import Snapshot, BlobInfo
from storage import SnapshotStorage
from retention import RetentionManager

logger = logging.getLogger(__name__)


class RepositoryMaintainer:
    def __init__(self, storage: SnapshotStorage):
        self.storage = storage
        self.retention = RetentionManager(storage)

    def verify(self, deep: bool = False) -> dict:
        report = {
            "ok": True,
            "checks": {},
            "issues": [],
            "repairs_available": 0,
            "affected_snapshots": set(),
            "affected_files": [],
            "summary": "",
        }

        integrity = self.retention.verify_chain_integrity()
        report["checks"]["chain_integrity"] = {
            "total_snapshots": integrity["total_snapshots"],
            "missing_blobs": integrity["missing_blobs"],
            "orphan_blobs": integrity["orphan_blobs"],
            "missing_indexes": integrity["missing_indexes"],
            "broken_parents": integrity["broken_parents"],
            "healthy": integrity["is_healthy"],
        }
        if not integrity["is_healthy"]:
            report["ok"] = False
        for issue in integrity["issues"]:
            report["issues"].append(issue)
            if issue.get("repairable"):
                report["repairs_available"] += 1
            if issue.get("snapshot"):
                report["affected_snapshots"].add(issue["snapshot"])
            if issue.get("file"):
                report["affected_files"].append({
                    "snapshot": issue.get("snapshot"),
                    "file": issue.get("file"),
                    "issue": issue.get("issue"),
                    "detail": issue.get("detail"),
                })
        for warn in integrity["warnings"]:
            report["issues"].append(warn)

        blob_dirs_ok, blob_dir_issues = self._check_blob_dirs()
        report["checks"]["blob_dirs"] = {
            "ok": blob_dirs_ok,
            "unexpected_files": len(blob_dir_issues),
        }
        report["issues"].extend(blob_dir_issues)

        orphan_disk = self._find_orphan_disk_blobs()
        report["checks"]["orphan_disk_blobs"] = {
            "count": len(orphan_disk),
            "repairable": True,
        }
        for sha, size in orphan_disk.items():
            report["issues"].append({
                "issue": "orphan_disk_blob",
                "severity": "info",
                "detail": f"Blob {sha[:12]}... on disk but not referenced by any snapshot ({self._human_size(size)})",
                "repairable": True,
                "blob_sha256": sha,
                "size": size,
            })
            report["repairs_available"] += 1

        orphan_tmp = self._find_temp_files()
        report["checks"]["temp_files"] = {
            "count": len(orphan_tmp),
            "repairable": True,
        }
        for p in orphan_tmp:
            try:
                sz = os.path.getsize(p)
            except OSError:
                sz = 0
            report["issues"].append({
                "issue": "stale_temp_file",
                "severity": "info",
                "detail": f"Stale temp file: {p} ({self._human_size(sz)})",
                "repairable": True,
                "path": p,
                "size": sz,
            })
            report["repairs_available"] += 1

        ref_mismatches = self._check_refcount_consistency()
        report["checks"]["refcount"] = {
            "mismatches": len(ref_mismatches),
            "repairable": True,
        }
        for sha, (expected, actual) in ref_mismatches.items():
            report["issues"].append({
                "issue": "refcount_mismatch",
                "severity": "warning",
                "detail": f"Blob {sha[:12]}... ref_count={actual} but referenced by {expected} snapshots",
                "repairable": True,
                "blob_sha256": sha,
                "expected": expected,
                "actual": actual,
            })
            report["repairs_available"] += 1

        if deep:
            corrupt = self._deep_check_blob_content()
            report["checks"]["content_hash"] = {
                "corrupt": len(corrupt),
            }
            for sha in corrupt:
                report["issues"].append({
                    "issue": "corrupt_blob",
                    "severity": "error",
                    "detail": f"Blob {sha[:12]}... content does not match its SHA-256 hash",
                    "repairable": False,
                    "blob_sha256": sha,
                })
                report["ok"] = False

        report["affected_snapshots"] = sorted(report["affected_snapshots"])
        summary_parts = []
        if integrity["missing_blobs"]:
            summary_parts.append(f"{integrity['missing_blobs']} missing blobs (UNRECOVERABLE)")
        if integrity["orphan_blobs"]:
            summary_parts.append(f"{integrity['orphan_blobs']} index orphans")
        if integrity["missing_indexes"]:
            summary_parts.append(f"{integrity['missing_indexes']} missing index entries")
        if orphan_tmp:
            summary_parts.append(f"{len(orphan_tmp)} stale temp files")
        if orphan_disk:
            summary_parts.append(f"{len(orphan_disk)} unreferenced disk blobs")
        if ref_mismatches:
            summary_parts.append(f"{len(ref_mismatches)} refcount mismatches")
        report["summary"] = "; ".join(summary_parts) if summary_parts else "All checks passed"
        return report

    def _check_blob_dirs(self) -> Tuple[bool, List[dict]]:
        issues = []
        blobs_dir = os.path.join(self.storage.repo_path, SnapshotStorage.BLOBS_DIR)
        expected_dirs = {f"{i:02x}" for i in range(256)}
        try:
            entries = os.listdir(blobs_dir)
        except OSError as e:
            return False, [{
                "issue": "blobs_dir_missing",
                "severity": "error",
                "detail": f"Cannot list blobs directory: {e}",
                "repairable": True,
            }]
        for e in entries:
            if e not in expected_dirs:
                full = os.path.join(blobs_dir, e)
                issues.append({
                    "issue": "unexpected_blob_dir_entry",
                    "severity": "info",
                    "detail": f"Unexpected entry in blobs dir: {e}",
                    "repairable": False,
                    "path": full,
                })
        return len(issues) == 0, issues

    def _find_orphan_disk_blobs(self) -> Dict[str, int]:
        all_refs: Set[str] = set()
        for snap in self.storage.list_snapshots():
            for entry in snap.files.values():
                if not entry.is_dir:
                    all_refs.add(entry.sha256)
        orphan: Dict[str, int] = {}
        blobs_dir = os.path.join(self.storage.repo_path, SnapshotStorage.BLOBS_DIR)
        for prefix_dir in os.listdir(blobs_dir):
            full_prefix = os.path.join(blobs_dir, prefix_dir)
            if not os.path.isdir(full_prefix):
                continue
            for fname in os.listdir(full_prefix):
                if fname.endswith(".tmp"):
                    continue
                sha = prefix_dir + fname
                if len(sha) != 64:
                    continue
                if sha not in all_refs:
                    try:
                        sz = os.path.getsize(os.path.join(full_prefix, fname))
                    except OSError:
                        sz = 0
                    orphan[sha] = sz
        return orphan

    def _find_temp_files(self) -> List[str]:
        result = []
        for root, _, files in os.walk(self.storage.repo_path):
            for fn in files:
                if fn.endswith(".tmp"):
                    result.append(os.path.join(root, fn))
        return result

    def _check_refcount_consistency(self) -> Dict[str, Tuple[int, int]]:
        actual_refs: Dict[str, Set[str]] = {}
        for snap in self.storage.list_snapshots():
            for entry in snap.files.values():
                if not entry.is_dir:
                    actual_refs.setdefault(entry.sha256, set()).add(snap.snapshot_id)
        mismatches: Dict[str, Tuple[int, int]] = {}
        for sha, info in self.storage._blob_index.items():
            expected = len(actual_refs.get(sha, set()))
            actual = info.ref_count
            if expected != actual:
                mismatches[sha] = (expected, actual)
        for sha in actual_refs:
            if sha not in self.storage._blob_index:
                mismatches[sha] = (len(actual_refs[sha]), 0)
        return mismatches

    def _deep_check_blob_content(self) -> List[str]:
        corrupt = []
        for snap in self.storage.list_snapshots():
            for entry in snap.files.values():
                if entry.is_dir:
                    continue
                data = self.storage.read_blob(entry.sha256)
                if data is None:
                    continue
                actual_sha = hashlib.sha256(data).hexdigest()
                if actual_sha != entry.sha256:
                    corrupt.append(entry.sha256)
        return list(set(corrupt))

    def repair(self, dry_run: bool = False) -> dict:
        verify_report = self.verify(deep=False)
        repair_report = {
            "dry_run": dry_run,
            "actions": [],
            "temp_files_removed": 0,
            "temp_bytes_freed": 0,
            "orphan_blobs_removed": 0,
            "orphan_bytes_freed": 0,
            "index_entries_fixed": 0,
            "refcounts_corrected": 0,
            "unrecoverable_issues": 0,
            "summary": "",
        }

        for issue in verify_report["issues"]:
            if not issue.get("repairable", False):
                if issue.get("severity") == "error":
                    repair_report["unrecoverable_issues"] += 1
                continue

            issue_type = issue["issue"]
            if issue_type == "stale_temp_file":
                path = issue["path"]
                size = issue.get("size", 0)
                repair_report["actions"].append({
                    "action": "remove_temp_file",
                    "path": path,
                    "size": size,
                })
                if not dry_run:
                    try:
                        if os.path.isfile(path):
                            os.remove(path)
                        repair_report["temp_files_removed"] += 1
                        repair_report["temp_bytes_freed"] += size
                    except OSError as e:
                        logger.warning(f"Cannot remove temp {path}: {e}")

            elif issue_type == "orphan_disk_blob":
                sha = issue["blob_sha256"]
                size = issue.get("size", 0)
                blob_path = self.storage._blob_path(sha)
                repair_report["actions"].append({
                    "action": "remove_orphan_blob",
                    "blob_sha256": sha,
                    "path": blob_path,
                    "size": size,
                })
                if not dry_run:
                    try:
                        if os.path.isfile(blob_path):
                            os.remove(blob_path)
                        repair_report["orphan_blobs_removed"] += 1
                        repair_report["orphan_bytes_freed"] += size
                    except OSError as e:
                        logger.warning(f"Cannot remove blob {blob_path}: {e}")

            elif issue_type == "missing_blob_index":
                sha = issue["blob_sha256"]
                blob_path = self.storage._blob_path(sha)
                try:
                    size = os.path.getsize(blob_path)
                except OSError:
                    size = 0
                repair_report["actions"].append({
                    "action": "rebuild_blob_index",
                    "blob_sha256": sha,
                    "size": size,
                })
                if not dry_run:
                    ref_count = 0
                    snapshots = set()
                    for snap in self.storage.list_snapshots():
                        for entry in snap.files.values():
                            if not entry.is_dir and entry.sha256 == sha:
                                ref_count += 1
                                snapshots.add(snap.snapshot_id)
                                break
                    if ref_count > 0:
                        self.storage._blob_index[sha] = BlobInfo(
                            sha256=sha,
                            size=size,
                            ref_count=ref_count,
                            snapshots=snapshots,
                        )
                        repair_report["index_entries_fixed"] += 1

            elif issue_type == "orphan_blob" or issue_type == "refcount_mismatch":
                sha = issue["blob_sha256"]
                expected_refs: Set[str] = set()
                for snap in self.storage.list_snapshots():
                    for entry in snap.files.values():
                        if not entry.is_dir and entry.sha256 == sha:
                            expected_refs.add(snap.snapshot_id)
                repair_report["actions"].append({
                    "action": "correct_refcount",
                    "blob_sha256": sha,
                    "old_refcount": issue.get("actual", 0),
                    "new_refcount": len(expected_refs),
                })
                if not dry_run:
                    if len(expected_refs) == 0:
                        if sha in self.storage._blob_index:
                            del self.storage._blob_index[sha]
                        blob_path = self.storage._blob_path(sha)
                        try:
                            if os.path.isfile(blob_path):
                                os.remove(blob_path)
                        except OSError:
                            pass
                    else:
                        if sha in self.storage._blob_index:
                            self.storage._blob_index[sha].ref_count = len(expected_refs)
                            self.storage._blob_index[sha].snapshots = expected_refs
                        else:
                            blob_path = self.storage._blob_path(sha)
                            try:
                                size = os.path.getsize(blob_path)
                            except OSError:
                                size = 0
                            self.storage._blob_index[sha] = BlobInfo(
                                sha256=sha,
                                size=size,
                                ref_count=len(expected_refs),
                                snapshots=expected_refs,
                            )
                    repair_report["refcounts_corrected"] += 1

        if not dry_run:
            self.storage._save_blob_index()

        total_freed = repair_report["temp_bytes_freed"] + repair_report["orphan_bytes_freed"]
        parts = []
        if repair_report["temp_files_removed"]:
            parts.append(f"removed {repair_report['temp_files_removed']} temp files")
        if repair_report["orphan_blobs_removed"]:
            parts.append(f"removed {repair_report['orphan_blobs_removed']} orphan blobs")
        if repair_report["index_entries_fixed"]:
            parts.append(f"rebuilt {repair_report['index_entries_fixed']} blob index entries")
        if repair_report["refcounts_corrected"]:
            parts.append(f"corrected {repair_report['refcounts_corrected']} refcounts")
        if total_freed:
            parts.append(f"freed {self._human_size(total_freed)}")
        if repair_report["unrecoverable_issues"]:
            parts.append(f"{repair_report['unrecoverable_issues']} UNRECOVERABLE issues remain")
        repair_report["summary"] = "; ".join(parts) if parts else "Nothing to repair"
        return repair_report

    def format_verify_report(self, report: dict) -> str:
        lines = []
        lines.append("=" * 60)
        lines.append("REPOSITORY VERIFICATION REPORT")
        lines.append("=" * 60)
        lines.append(f"Overall status: {'PASS [OK]' if report['ok'] else 'FAIL [ERR]'}")
        lines.append(f"Summary: {report['summary']}")
        lines.append("")
        for check_name, check_data in report["checks"].items():
            status = "OK"
            if isinstance(check_data, dict):
                if "healthy" in check_data and not check_data["healthy"]:
                    status = "FAIL"
                if "ok" in check_data and not check_data["ok"]:
                    status = "WARN"
                if check_data.get("mismatches") or check_data.get("corrupt") or check_data.get("count"):
                    status = "WARN"
                lines.append(f"  [{status}] {check_name}: {json.dumps(check_data)}")
            else:
                lines.append(f"  [{status}] {check_name}: {check_data}")

        if report["issues"]:
            lines.append("")
            lines.append(f"Issues ({len(report['issues'])}):")
            by_sev: Dict[str, List[dict]] = {"error": [], "warning": [], "info": []}
            for issue in report["issues"]:
                by_sev.setdefault(issue.get("severity", "info"), []).append(issue)
            for sev in ("error", "warning", "info"):
                for issue in by_sev.get(sev, []):
                    tag = {"error": "X", "warning": "!", "info": "i"}.get(sev, "?")
                    repair = " [REPAIRABLE]" if issue.get("repairable") else " [UNRECOVERABLE]"
                    lines.append(f"    [{tag}] ({sev.upper()}) {issue['issue']}{repair}: {issue['detail']}")

        if report["affected_snapshots"]:
            lines.append("")
            lines.append(f"Affected snapshots ({len(report['affected_snapshots'])}):")
            for sid in report["affected_snapshots"]:
                lines.append(f"  - {sid}")

        if report["affected_files"]:
            lines.append("")
            lines.append(f"Affected files ({len(report['affected_files'])}):")
            for af in report["affected_files"][:50]:
                lines.append(f"  - {af['snapshot'][:10]}  {af['file']}  ({af['issue']})")

        lines.append("")
        lines.append(f"Repairs available: {report['repairs_available']}")
        return "\n".join(lines)

    def _human_size(self, n: int) -> str:
        for unit in ["B", "KB", "MB", "GB", "TB"]:
            if n < 1024:
                return f"{n:.1f}{unit}"
            n /= 1024
        return f"{n:.1f}PB"


class Exporter:
    def __init__(self, storage: SnapshotStorage):
        self.storage = storage

    def export_manifest(
        self,
        snapshot_id: str,
        fmt: str = "json",
        include_changes: bool = True,
        include_files: bool = True,
    ) -> str:
        snap = self.storage.find_snapshot(snapshot_id)
        if not snap:
            raise ValueError(f"Snapshot not found: {snapshot_id}")

        if fmt == "json":
            return self._export_json(snap, include_changes, include_files)
        elif fmt == "text":
            return self._export_text(snap, include_changes, include_files)
        elif fmt == "csv":
            return self._export_csv(snap, include_changes, include_files)
        else:
            raise ValueError(f"Unsupported format: {fmt}")

    def _export_json(
        self, snap: Snapshot, include_changes: bool, include_files: bool
    ) -> str:
        import time
        data = {
            "snapshot_id": snap.snapshot_id,
            "parent_id": snap.parent_id,
            "timestamp": snap.timestamp,
            "timestamp_human": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(snap.timestamp)),
            "source_path": snap.source_path,
            "message": snap.message,
            "num_files": len(snap.files),
            "stats": self._snapshot_stats(snap),
        }
        if include_changes:
            data["changes"] = [c.to_dict() for c in snap.changes]
            data["change_stats"] = self._change_stats(snap)
        if include_files:
            data["files"] = [
                {
                    "path": p,
                    "type": "dir" if e.is_dir else "file",
                    "size": e.size,
                    "mtime": e.mtime,
                    "mtime_human": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(e.mtime)),
                    "sha256": e.sha256,
                    "mode": oct(e.mode),
                }
                for p, e in sorted(snap.files.items())
            ]
            total_size = sum(e.size for e in snap.files.values() if not e.is_dir)
            data["total_size"] = total_size
        return json.dumps(data, indent=2, ensure_ascii=False)

    def _export_text(
        self, snap: Snapshot, include_changes: bool, include_files: bool
    ) -> str:
        import time
        lines = []
        lines.append("=" * 70)
        lines.append(f"SNAPSHOT MANIFEST: {snap.snapshot_id}")
        lines.append("=" * 70)
        lines.append(f"Date:        {time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(snap.timestamp))}")
        lines.append(f"Parent:      {snap.parent_id[:12] + '...' if snap.parent_id else '(root)'}")
        lines.append(f"Source:      {snap.source_path}")
        lines.append(f"Message:     {snap.message}")
        stats = self._snapshot_stats(snap)
        lines.append(f"Files:       {stats['total_files']} ({stats['num_dirs']} dirs, {stats['num_regular']} files)")
        lines.append(f"Total size:  {self._human_size(stats['total_size'])}")
        lines.append("")

        if include_changes:
            cstats = self._change_stats(snap)
            lines.append(f"Changes vs parent: +{cstats['added']} ~{cstats['modified']} -{cstats['deleted']}")
            lines.append("-" * 70)
            for c in sorted(snap.changes, key=lambda x: x.path):
                mark = {"added": "+", "modified": "~", "deleted": "-", "unchanged": " "}[c.change_type.value]
                size = ""
                if c.new_entry and not c.new_entry.is_dir:
                    size = f"  {self._human_size(c.new_entry.size)}"
                lines.append(f"  {mark} {c.path}{size}")
            lines.append("")

        if include_files:
            lines.append("File listing:")
            lines.append("-" * 70)
            lines.append(f"  {'Type':<4} {'Size':>10} {'Modified':<20} {'SHA256':<16} Path")
            lines.append(f"  {'----':<4} {'----------':>10} {'--------------------':<20} {'----------------':<16} ----")
            for p in sorted(snap.files.keys()):
                e = snap.files[p]
                t = "DIR" if e.is_dir else "FILE"
                size = self._human_size(e.size) if not e.is_dir else "-"
                mt = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(e.mtime))
                sha = (e.sha256[:16] + "...") if e.sha256 else "-"
                lines.append(f"  {t:<4} {size:>10} {mt:<20} {sha:<16} {p}")
            lines.append("")
            total_size = sum(e.size for e in snap.files.values() if not e.is_dir)
            lines.append(f"  Total file size: {self._human_size(total_size)}")
        return "\n".join(lines)

    def _export_csv(
        self, snap: Snapshot, include_changes: bool, include_files: bool
    ) -> str:
        import time
        import csv
        import io
        out = io.StringIO()
        writer = csv.writer(out)
        writer.writerow(["# Snapshot", snap.snapshot_id])
        writer.writerow(["# Date", time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(snap.timestamp))])
        writer.writerow(["# Parent", snap.parent_id or ""])
        writer.writerow(["# Message", snap.message])
        writer.writerow([])

        if include_changes:
            writer.writerow(["CHANGES"])
            writer.writerow(["path", "change_type", "old_size", "new_size", "old_sha256", "new_sha256"])
            for c in sorted(snap.changes, key=lambda x: x.path):
                old_size = c.old_entry.size if c.old_entry and not c.old_entry.is_dir else ""
                new_size = c.new_entry.size if c.new_entry and not c.new_entry.is_dir else ""
                old_sha = c.old_entry.sha256 if c.old_entry else ""
                new_sha = c.new_entry.sha256 if c.new_entry else ""
                writer.writerow([c.path, c.change_type.value, old_size, new_size, old_sha, new_sha])
            writer.writerow([])

        if include_files:
            writer.writerow(["FILES"])
            writer.writerow(["path", "type", "size", "mtime", "sha256", "mode"])
            for p in sorted(snap.files.keys()):
                e = snap.files[p]
                t = "dir" if e.is_dir else "file"
                mt = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(e.mtime))
                writer.writerow([p, t, e.size, mt, e.sha256, oct(e.mode)])
        return out.getvalue()

    def _snapshot_stats(self, snap: Snapshot) -> dict:
        num_dirs = sum(1 for e in snap.files.values() if e.is_dir)
        num_regular = sum(1 for e in snap.files.values() if not e.is_dir)
        total_size = sum(e.size for e in snap.files.values() if not e.is_dir)
        return {
            "total_files": len(snap.files),
            "num_dirs": num_dirs,
            "num_regular": num_regular,
            "total_size": total_size,
        }

    def _change_stats(self, snap: Snapshot) -> dict:
        from models import ChangeType
        return {
            "added": sum(1 for c in snap.changes if c.change_type == ChangeType.ADDED),
            "modified": sum(1 for c in snap.changes if c.change_type == ChangeType.MODIFIED),
            "deleted": sum(1 for c in snap.changes if c.change_type == ChangeType.DELETED),
            "unchanged": sum(1 for c in snap.changes if c.change_type == ChangeType.UNCHANGED),
        }

    def _human_size(self, n: int) -> str:
        for unit in ["B", "KB", "MB", "GB", "TB"]:
            if n < 1024:
                return f"{n:.1f}{unit}"
            n /= 1024
        return f"{n:.1f}PB"


class DiffExporter:
    def __init__(self, storage: SnapshotStorage):
        self.storage = storage

    def export_diff(
        self,
        snapshot_a_id: str,
        snapshot_b_id: str,
        fmt: str = "json",
    ) -> str:
        from restore import RestoreEngine
        engine = RestoreEngine(self.storage)
        diffs = engine.diff_snapshots(snapshot_a_id, snapshot_b_id)
        snap_a = self.storage.find_snapshot(snapshot_a_id)
        snap_b = self.storage.find_snapshot(snapshot_b_id)
        if not snap_a or not snap_b:
            raise ValueError("Snapshot not found")

        if fmt == "json":
            return self._export_diff_json(snap_a, snap_b, diffs)
        elif fmt == "text":
            return self._export_diff_text(snap_a, snap_b, diffs)
        elif fmt == "csv":
            return self._export_diff_csv(snap_a, snap_b, diffs)
        else:
            raise ValueError(f"Unsupported format: {fmt}")

    def _summarize_diffs(self, diffs: List[dict]) -> dict:
        added = 0
        modified = 0
        deleted = 0
        added_bytes = 0
        modified_old_bytes = 0
        modified_new_bytes = 0
        deleted_bytes = 0
        for d in diffs:
            if d["change"] == "added_in_b":
                added += 1
                if d["b"] and not d["b"].get("is_dir"):
                    added_bytes += d["b"].get("size", 0)
            elif d["change"] == "deleted_in_b":
                deleted += 1
                if d["a"] and not d["a"].get("is_dir"):
                    deleted_bytes += d["a"].get("size", 0)
            elif d["change"] == "modified":
                modified += 1
                if d["a"] and not d["a"].get("is_dir"):
                    modified_old_bytes += d["a"].get("size", 0)
                if d["b"] and not d["b"].get("is_dir"):
                    modified_new_bytes += d["b"].get("size", 0)
        return {
            "added": added,
            "modified": modified,
            "deleted": deleted,
            "added_bytes": added_bytes,
            "modified_old_bytes": modified_old_bytes,
            "modified_new_bytes": modified_new_bytes,
            "deleted_bytes": deleted_bytes,
            "total_changed_bytes": added_bytes + abs(modified_new_bytes - modified_old_bytes) + deleted_bytes,
        }

    def _export_diff_json(self, snap_a, snap_b, diffs: List[dict]) -> str:
        import time
        summary = self._summarize_diffs(diffs)
        data = {
            "snapshot_a": {
                "snapshot_id": snap_a.snapshot_id,
                "timestamp": snap_a.timestamp,
                "timestamp_human": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(snap_a.timestamp)),
                "message": snap_a.message,
            },
            "snapshot_b": {
                "snapshot_id": snap_b.snapshot_id,
                "timestamp": snap_b.timestamp,
                "timestamp_human": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(snap_b.timestamp)),
                "message": snap_b.message,
            },
            "summary": summary,
            "changes": [],
        }
        for d in diffs:
            entry = {
                "path": d["path"],
                "change": d["change"],
            }
            if d.get("a"):
                entry["old"] = {
                    "type": "dir" if d["a"].get("is_dir") else "file",
                    "size": d["a"].get("size", 0),
                    "sha256": d["a"].get("sha256", ""),
                }
            if d.get("b"):
                entry["new"] = {
                    "type": "dir" if d["b"].get("is_dir") else "file",
                    "size": d["b"].get("size", 0),
                    "sha256": d["b"].get("sha256", ""),
                }
            data["changes"].append(entry)
        return json.dumps(data, indent=2, ensure_ascii=False)

    def _export_diff_text(self, snap_a, snap_b, diffs: List[dict]) -> str:
        import time
        summary = self._summarize_diffs(diffs)
        lines = []
        lines.append("=" * 70)
        lines.append("SNAPSHOT DIFF REPORT")
        lines.append("=" * 70)
        lines.append(f"Snapshot A: {snap_a.snapshot_id}  ({time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(snap_a.timestamp))})")
        lines.append(f"  Message:    {snap_a.message}")
        lines.append(f"Snapshot B: {snap_b.snapshot_id}  ({time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(snap_b.timestamp))})")
        lines.append(f"  Message:    {snap_b.message}")
        lines.append("")
        lines.append(f"Summary: +{summary['added']} added  ~{summary['modified']} modified  -{summary['deleted']} deleted")
        lines.append(f"  Added bytes:    {self._human_size(summary['added_bytes'])}")
        lines.append(f"  Modified (old): {self._human_size(summary['modified_old_bytes'])} -> {self._human_size(summary['modified_new_bytes'])}")
        lines.append(f"  Deleted bytes:  {self._human_size(summary['deleted_bytes'])}")
        lines.append(f"  Net change:     {self._human_size(summary['total_changed_bytes'])}")
        lines.append("")
        lines.append("-" * 70)
        lines.append(f"  {'Change':<12} {'Size':>14} {'Path'}")
        lines.append(f"  {'------------':<12} {'--------------':>14} {'----'}")
        for d in sorted(diffs, key=lambda x: x["path"]):
            mark = {"added_in_b": "+", "deleted_in_b": "-", "modified": "~"}.get(d["change"], "?")
            label = {"added_in_b": "ADDED", "deleted_in_b": "DELETED", "modified": "MODIFIED"}.get(d["change"], d["change"])
            size_str = ""
            if d["change"] == "added_in_b" and d["b"]:
                sz = d["b"].get("size", 0) if not d["b"].get("is_dir") else 0
                size_str = f"+{self._human_size(sz)}" if sz else "DIR"
            elif d["change"] == "deleted_in_b" and d["a"]:
                sz = d["a"].get("size", 0) if not d["a"].get("is_dir") else 0
                size_str = f"-{self._human_size(sz)}" if sz else "DIR"
            elif d["change"] == "modified":
                sa = d["a"].get("size", 0) if d["a"] and not d["a"].get("is_dir") else 0
                sb = d["b"].get("size", 0) if d["b"] and not d["b"].get("is_dir") else 0
                delta = sb - sa
                sign = "+" if delta >= 0 else ""
                size_str = f"{sign}{self._human_size(delta)}" if sa or sb else "DIR"
            lines.append(f"  {label:<12} {size_str:>14} {mark} {d['path']}")
        return "\n".join(lines)

    def _export_diff_csv(self, snap_a, snap_b, diffs: List[dict]) -> str:
        import time
        import csv
        import io
        out = io.StringIO()
        writer = csv.writer(out)
        writer.writerow(["# Diff report"])
        writer.writerow(["# Snapshot A", snap_a.snapshot_id, time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(snap_a.timestamp)), snap_a.message])
        writer.writerow(["# Snapshot B", snap_b.snapshot_id, time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(snap_b.timestamp)), snap_b.message])
        writer.writerow([])
        writer.writerow(["path", "change_type", "old_size", "new_size", "old_sha256", "new_sha256"])
        for d in sorted(diffs, key=lambda x: x["path"]):
            old_size = d["a"]["size"] if d["a"] and not d["a"].get("is_dir") else ""
            new_size = d["b"]["size"] if d["b"] and not d["b"].get("is_dir") else ""
            old_sha = d["a"]["sha256"] if d["a"] else ""
            new_sha = d["b"]["sha256"] if d["b"] else ""
            writer.writerow([d["path"], d["change"], old_size, new_size, old_sha, new_sha])
        return out.getvalue()

    def _human_size(self, n: int) -> str:
        for unit in ["B", "KB", "MB", "GB", "TB"]:
            if n < 1024:
                return f"{n:.1f}{unit}"
            n /= 1024
        return f"{n:.1f}PB"
