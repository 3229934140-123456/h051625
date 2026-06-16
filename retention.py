import time
import logging
import calendar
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
        t = time.localtime(ts)
        year, week, _ = time.strptime(time.strftime("%Y %W %w", t), "%Y %W %w")[:3]
        iso_year, iso_week, _ = time.isocalendar(time.mktime(t))
        return f"{iso_year}-W{iso_week:02d}"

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
            bucket = bucket_fn(snap.timestamp)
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

    def apply_retention(
        self,
        policy: RetentionPolicy,
        dry_run: bool = False,
    ) -> dict:
        snapshots = self.storage.list_snapshots()
        keep, delete = self.plan_retention(policy, snapshots)

        result = {
            "policy": policy.description(),
            "total_snapshots": len(snapshots),
            "keep_count": len(keep),
            "delete_count": len(delete),
            "deleted_snapshots": [],
            "blobs_removed": 0,
            "bytes_freed": 0,
            "dry_run": dry_run,
        }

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
                info["would_remove_blobs"] = self._estimate_orphan_blobs(sid, keep)
                info["would_free_bytes"] = self._estimate_freed_bytes(sid, keep)
            result["deleted_snapshots"].append(info)

        return result

    def _estimate_orphan_blobs(
        self, target_id: str, keep_ids: Set[str]
    ) -> int:
        target = self.storage.load_snapshot(target_id)
        if not target:
            return 0
        other_hashes: Set[str] = set()
        for sid in keep_ids:
            snap = self.storage.load_snapshot(sid)
            if snap:
                for entry in snap.files.values():
                    if not entry.is_dir:
                        other_hashes.add(entry.sha256)
        count = 0
        for entry in target.files.values():
            if not entry.is_dir and entry.sha256 not in other_hashes:
                count += 1
        return count

    def _estimate_freed_bytes(
        self, target_id: str, keep_ids: Set[str]
    ) -> int:
        target = self.storage.load_snapshot(target_id)
        if not target:
            return 0
        other_hashes: Set[str] = set()
        for sid in keep_ids:
            snap = self.storage.load_snapshot(sid)
            if snap:
                for entry in snap.files.values():
                    if not entry.is_dir:
                        other_hashes.add(entry.sha256)
        freed = 0
        for entry in target.files.values():
            if not entry.is_dir and entry.sha256 not in other_hashes:
                info = self.storage.get_blob_info(entry.sha256)
                if info:
                    freed += info.size
        return freed

    def verify_chain_integrity(self) -> dict:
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
                        "detail": f"Parent {snap.parent_id[:8]} was pruned (non-critical, snapshot is self-contained)",
                    })
            for entry in snap.files.values():
                if entry.is_dir:
                    continue
                info = self.storage.get_blob_info(entry.sha256)
                if not info:
                    blob_path = self.storage._blob_path(entry.sha256)
                    import os
                    if not os.path.exists(blob_path):
                        issues.append({
                            "snapshot": snap.snapshot_id,
                            "issue": "missing_blob",
                            "detail": f"Blob {entry.sha256[:12]}... for file {entry.path}",
                        })
        return {
            "total_snapshots": len(snapshots),
            "issues": issues,
            "warnings": warnings,
            "broken_parents": len(warnings),
            "missing_blobs": len(issues),
            "is_healthy": len(issues) == 0,
        }
