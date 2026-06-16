import time
import logging
import calendar
import datetime
from typing import List, Set, Optional, Tuple, Dict
from models import Snapshot, RetentionPolicy
from storage import SnapshotStorage

logger = logging.getLogger(__name__)


class RetentionManager:
    def __init__(self, storage: SnapshotStorage):
        self.storage = storage

    def _bucket_hourly(self, ts: float) -> str:
        t = time.localtime(ts)
        return time.strftime("%Y-%m-%d_%H", t)

    def _bucket_daily(self, ts: float) -> str:
        t = time.localtime(ts)
        return time.strftime("%Y-%m-%d", t)

    def _bucket_weekly(self, ts: float) -> str:
        dt = datetime.datetime.fromtimestamp(ts)
        iso_cal = dt.isocalendar()
        year = iso_cal[0]
        week = iso_cal[1]
        return f"{year}-W{week:02d}"

    def _bucket_monthly(self, ts: float) -> str:
        t = time.localtime(ts)
        return time.strftime("%Y-%m", t)

    def _bucket_yearly(self, ts: float) -> str:
        t = time.localtime(ts)
        return time.strftime("%Y", t)

    def _select_by_bucket(
        self,
        snapshots: List[Snapshot],
        bucket_fn,
        count: int,
    ) -> Set[str]:
        buckets: Dict[str, List[Snapshot]] = {}
        for snap in snapshots:
            try:
                bucket = bucket_fn(snap.timestamp)
            except Exception as e:
                logger.warning(f"Bucket function failed for ts={snap.timestamp}: {e}")
                continue
            buckets.setdefault(bucket, []).append(snap)
        selected: Set[str] = set()
        sorted_buckets = sorted(buckets.keys(), reverse=True)
        for bucket in sorted_buckets[:count]:
            bucket_snaps = sorted(
                buckets[bucket],
                key=lambda s: s.timestamp,
                reverse=True,
            )
            if bucket_snaps:
                selected.add(bucket_snaps[0].snapshot_id)
        return selected

    def plan_retention(
        self,
        policy: RetentionPolicy,
        snapshots: Optional[List[Snapshot]] = None,
    ) -> Tuple[Set[str], Set[str]]:
        if snapshots is None:
            snapshots = self.storage.list_snapshots()

        if not snapshots:
            return (set(), set())

        snapshots_sorted = sorted(snapshots, key=lambda s: s.timestamp, reverse=True)
        all_ids: Set[str] = {s.snapshot_id for s in snapshots}
        keep: Set[str] = set()

        if policy.keep_last_n is not None:
            for s in snapshots_sorted[:policy.keep_last_n]:
                keep.add(s.snapshot_id)

        if policy.keep_hourly is not None:
            keep |= self._select_by_bucket(
                snapshots_sorted, self._bucket_hourly, policy.keep_hourly
            )

        if policy.keep_daily is not None:
            keep |= self._select_by_bucket(
                snapshots_sorted, self._bucket_daily, policy.keep_daily
            )

        if policy.keep_weekly is not None:
            keep |= self._select_by_bucket(
                snapshots_sorted, self._bucket_weekly, policy.keep_weekly
            )

        if policy.keep_monthly is not None:
            keep |= self._select_by_bucket(
                snapshots_sorted, self._bucket_monthly, policy.keep_monthly
            )

        if policy.keep_yearly is not None:
            keep |= self._select_by_bucket(
                snapshots_sorted, self._bucket_yearly, policy.keep_yearly
            )

        if (
            policy.keep_last_n is None
            and policy.keep_hourly is None
            and policy.keep_daily is None
            and policy.keep_weekly is None
            and policy.keep_monthly is None
            and policy.keep_yearly is None
        ):
            keep = all_ids.copy()

        delete = all_ids - keep
        return (keep, delete)

    def _estimate_orphan_blobs(
        self, target_id: str, keep_ids: Set[str]
    ) -> Tuple[int, int]:
        target = self.storage.load_snapshot(target_id)
        if not target:
            return (0, 0)
        other_hashes: Set[str] = set()
        for sid in keep_ids:
            if sid == target_id:
                continue
            snap = self.storage.load_snapshot(sid)
            if snap:
                for entry in snap.files.values():
                    if not entry.is_dir:
                        other_hashes.add(entry.sha256)
        count = 0
        freed = 0
        for entry in target.files.values():
            if not entry.is_dir and entry.sha256 not in other_hashes:
                count += 1
                info = self.storage.get_blob_info(entry.sha256)
                if info:
                    freed += info.size
                else:
                    freed += entry.size
        return (count, freed)

    def _estimate_total_orphans(
        self, delete_ids: Set[str], keep_ids: Set[str]
    ) -> Tuple[int, int, Dict[str, Tuple[int, int]]]:
        keep_hashes: Set[str] = set()
        for sid in keep_ids:
            snap = self.storage.load_snapshot(sid)
            if snap:
                for entry in snap.files.values():
                    if not entry.is_dir:
                        keep_hashes.add(entry.sha256)

        delete_hashes_total: Set[str] = set()
        per_snapshot: Dict[str, Tuple[int, int]] = {}

        for sid in delete_ids:
            snap = self.storage.load_snapshot(sid)
            if not snap:
                per_snapshot[sid] = (0, 0)
                continue
            snap_orphan_hashes: Set[str] = set()
            for entry in snap.files.values():
                if not entry.is_dir and entry.sha256 not in keep_hashes:
                    snap_orphan_hashes.add(entry.sha256)
                    delete_hashes_total.add(entry.sha256)
            snap_count = 0
            snap_bytes = 0
            for sha in snap_orphan_hashes:
                info = self.storage.get_blob_info(sha)
                snap_count += 1
                if info:
                    snap_bytes += info.size
                else:
                    snap_bytes += 0
            per_snapshot[sid] = (snap_count, snap_bytes)

        total_count = len(delete_hashes_total)
        total_bytes = 0
        for sha in delete_hashes_total:
            info = self.storage.get_blob_info(sha)
            if info:
                total_bytes += info.size
        return (total_count, total_bytes, per_snapshot)

    def format_summary(
        self,
        policy: RetentionPolicy,
        keep: Set[str],
        delete: Set[str],
        snapshots: List[Snapshot],
    ) -> str:
        snap_by_id = {s.snapshot_id: s for s in snapshots}
        lines = []
        lines.append(f"Retention policy: {policy.description()}")
        lines.append(f"  Total snapshots:    {len(snapshots)}")
        lines.append(f"  Will keep:          {len(keep)}")
        lines.append(f"  Will delete:        {len(delete)}")

        total_blobs, total_bytes, per_snap = self._estimate_total_orphans(delete, keep)
        lines.append(f"  Expected blobs freed:  {total_blobs}")
        lines.append(f"  Expected space freed:  {self._human_size(total_bytes)}")

        if keep:
            lines.append("")
            lines.append("Snapshots to KEEP:")
            keep_order = sorted(keep, key=lambda sid: snap_by_id[sid].timestamp)
            for sid in keep_order:
                s = snap_by_id[sid]
                ts = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(s.timestamp))
                lines.append(f"  [KEEP]  {sid[:10]}  {ts}  ({len(s.files)} files)  {s.message}")

        if delete:
            lines.append("")
            lines.append("Snapshots to DELETE:")
            delete_order = sorted(
                delete, key=lambda sid: snap_by_id[sid].timestamp
            )
            for sid in delete_order:
                s = snap_by_id[sid]
                ts = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(s.timestamp))
                blobs, bts = per_snap.get(sid, (0, 0))
                lines.append(
                    f"  [DEL]   {sid[:10]}  {ts}  ({len(s.files)} files)  "
                    f"unique ~{blobs} blobs / {self._human_size(bts)}  {s.message}"
                )
        return "\n".join(lines)

    def _human_size(self, n: int) -> str:
        for unit in ["B", "KB", "MB", "GB", "TB"]:
            if n < 1024:
                return f"{n:.1f}{unit}"
            n /= 1024
        return f"{n:.1f}PB"

    def apply_retention(
        self,
        policy: RetentionPolicy,
        dry_run: bool = False,
    ) -> dict:
        snapshots = self.storage.list_snapshots()
        keep, delete = self.plan_retention(policy, snapshots)

        summary = self.format_summary(policy, keep, delete, snapshots)

        result = {
            "policy": policy.description(),
            "total_snapshots": len(snapshots),
            "keep_count": len(keep),
            "delete_count": len(delete),
            "deleted_snapshots": [],
            "kept_snapshots": sorted(keep),
            "blobs_removed": 0,
            "bytes_freed": 0,
            "expected_blobs_freed": 0,
            "expected_bytes_freed": 0,
            "dry_run": dry_run,
            "summary": summary,
        }

        total_exp_blobs, total_exp_bytes, per_snap_exp = self._estimate_total_orphans(delete, keep)
        result["expected_blobs_freed"] = total_exp_blobs
        result["expected_bytes_freed"] = total_exp_bytes

        snap_by_id = {s.snapshot_id: s for s in snapshots}
        delete_order = sorted(
            delete,
            key=lambda sid: snap_by_id[sid].timestamp,
        )

        for sid in delete_order:
            snap = snap_by_id[sid]
            info = {
                "snapshot_id": sid,
                "timestamp": snap.timestamp,
                "time_str": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(snap.timestamp)),
                "num_files": len(snap.files),
            }
            if not dry_run:
                blobs, bytes_freed = self.storage.delete_snapshot(sid)
                info["blobs_removed"] = blobs
                info["bytes_freed"] = bytes_freed
                result["blobs_removed"] += blobs
                result["bytes_freed"] += bytes_freed
            else:
                blobs, bts = per_snap_exp.get(sid, (0, 0))
                info["would_remove_blobs"] = blobs
                info["would_free_bytes"] = bts
            result["deleted_snapshots"].append(info)

        if not dry_run and delete:
            remaining = self.storage.list_snapshots()
            recoverable = 0
            for s in remaining:
                missing = self._count_missing_blobs(s)
                recoverable += missing
            result["remaining_snapshots"] = len(remaining)
            result["remaining_missing_blobs"] = recoverable
            result["remaining_healthy"] = recoverable == 0

        return result

    def _count_missing_blobs(self, snap: Snapshot) -> int:
        missing = 0
        for entry in snap.files.values():
            if entry.is_dir:
                continue
            info = self.storage.get_blob_info(entry.sha256)
            blob_path = self.storage._blob_path(entry.sha256)
            if not info or not os.path.exists(blob_path):
                missing += 1
        return missing

    def verify_chain_integrity(self) -> dict:
        import os
        snapshots = self.storage.list_snapshots()
        issues = []
        warnings = []
        snapshot_ids = {s.snapshot_id for s in snapshots}
        for snap in snapshots:
            if snap.parent_id:
                if snap.parent_id not in snapshot_ids:
                    warnings.append({
                        "snapshot": snap.snapshot_id,
                        "issue": "pruned_parent",
                        "severity": "warning",
                        "detail": f"Parent {snap.parent_id[:8]} was pruned (non-critical, snapshot is self-contained)",
                        "repairable": False,
                    })
            for entry in snap.files.values():
                if entry.is_dir:
                    continue
                info = self.storage.get_blob_info(entry.sha256)
                blob_path = self.storage._blob_path(entry.sha256)
                if not os.path.exists(blob_path):
                    issues.append({
                        "snapshot": snap.snapshot_id,
                        "file": entry.path,
                        "issue": "missing_blob",
                        "severity": "error",
                        "detail": f"Blob file missing on disk: {entry.sha256[:12]}... (file={entry.path})",
                        "repairable": False,
                        "blob_sha256": entry.sha256,
                    })
                elif not info:
                    issues.append({
                        "snapshot": snap.snapshot_id,
                        "file": entry.path,
                        "issue": "missing_blob_index",
                        "severity": "warning",
                        "detail": f"Blob exists on disk but missing from index: {entry.sha256[:12]}...",
                        "repairable": True,
                        "blob_sha256": entry.sha256,
                    })
                else:
                    if info.ref_count <= 0:
                        issues.append({
                            "snapshot": None,
                            "issue": "orphan_blob",
                            "severity": "warning",
                            "detail": f"Blob {entry.sha256[:12]}... has ref_count={info.ref_count} but is still referenced",
                            "repairable": True,
                            "blob_sha256": entry.sha256,
                        })
        return {
            "total_snapshots": len(snapshots),
            "issues": issues,
            "warnings": warnings,
            "broken_parents": len([w for w in warnings if w["issue"] == "pruned_parent"]),
            "missing_blobs": len([i for i in issues if i["issue"] == "missing_blob"]),
            "orphan_blobs": len([i for i in issues if i["issue"] == "orphan_blob"]),
            "missing_indexes": len([i for i in issues if i["issue"] == "missing_blob_index"]),
            "is_healthy": len([i for i in issues if i["severity"] == "error"]) == 0,
        }


import os
