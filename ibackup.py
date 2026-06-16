import os
import sys
import json
import time
import logging
import argparse
from typing import Optional, List

from models import RetentionPolicy, FileEntry
from scanner import FileScanner
from incremental import IncrementalCalculator
from storage import SnapshotStorage
from restore import RestoreEngine
from retention import RetentionManager

logger = logging.getLogger(__name__)


def setup_logging(verbose: bool = False):
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%H:%M:%S",
    )


def human_size(n: int) -> str:
    for unit in ["B", "KB", "MB", "GB", "TB"]:
        if n < 1024:
            return f"{n:.1f}{unit}"
        n /= 1024
    return f"{n:.1f}PB"


def progress_scan(current: int, total: int, path: str):
    if total == 0:
        total = 1
    pct = current * 100 // total
    bar = "#" * (pct // 2) + "-" * (50 - pct // 2)
    sys.stdout.write(f"\r  Scanning [{bar}] {current}/{total} ({pct}%) {path[:50]:<50}")
    sys.stdout.flush()
    if current == total:
        sys.stdout.write("\n")


def progress_restore(current: int, total: int, path: str):
    if total == 0:
        total = 1
    pct = current * 100 // total
    bar = "#" * (pct // 2) + "-" * (50 - pct // 2)
    sys.stdout.write(f"\r  Restoring [{bar}] {current}/{total} ({pct}%) {path[:50]:<50}")
    sys.stdout.flush()
    if current == total:
        sys.stdout.write("\n")


def cmd_init(args):
    repo_path = os.path.abspath(args.repo)
    source_path = os.path.abspath(args.source)
    if not os.path.isdir(source_path):
        print(f"Error: source directory does not exist: {source_path}")
        return 1
    try:
        storage = SnapshotStorage.init_repo(
            repo_path, source_path, compression=not args.no_compression
        )
        print(f"Repository initialized at: {repo_path}")
        print(f"  Source path: {source_path}")
        print(f"  Compression: {'enabled' if not args.no_compression else 'disabled'}")
        return 0
    except Exception as e:
        print(f"Error: {e}")
        return 1


def cmd_backup(args):
    try:
        storage = SnapshotStorage.open_repo(args.repo)
    except Exception as e:
        print(f"Error opening repo: {e}")
        return 1

    scanner = FileScanner(
        storage.config.source_path,
        exclude_patterns=args.exclude or [],
        progress_callback=progress_scan if not args.quiet else None,
    )

    last_snap = storage.latest_snapshot()
    if last_snap and not args.full_scan:
        print("Quick scan (using mtime/size for unchanged files)...")
        entries = scanner.scan_quick(last_snap.files)
    else:
        print("Full scan (hashing all files)...")
        entries = scanner.scan()

    print(f"  Found {len(entries)} entries")

    calc = IncrementalCalculator()
    snapshot_files, changes = calc.compute_changes(entries, last_snap)
    stats = calc.stats(changes)
    print(f"  Changes: +{stats['added']} ~{stats['modified']} -{stats['deleted']}")

    existing_hashes = storage.all_blob_hashes()
    new_blobs = calc.compute_new_blobs(changes, existing_hashes)
    print(f"  New unique blobs to store: {len(new_blobs)}")

    if args.dry_run:
        print("Dry run complete, no changes written.")
        return 0

    stored = 0
    for change in changes:
        if change.change_type.value in ("added", "modified"):
            entry = change.new_entry
            if entry and not entry.is_dir:
                src_file = os.path.join(
                    storage.config.source_path,
                    entry.path.replace("/", os.sep),
                )
                was_new = storage.store_blob(
                    src_file, entry.sha256, "pending", entry.size
                )
                if was_new:
                    stored += 1

    snap = storage.create_snapshot(
        snapshot_files,
        changes,
        last_snap,
        message=args.message or "",
    )

    print(f"\nBackup complete:")
    print(f"  Snapshot ID: {snap.snapshot_id}")
    print(f"  Timestamp:   {time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(snap.timestamp))}")
    print(f"  Files:       {len(snap.files)}")
    print(f"  Blobs stored:{stored}")
    return 0


def cmd_list(args):
    try:
        storage = SnapshotStorage.open_repo(args.repo)
    except Exception as e:
        print(f"Error opening repo: {e}")
        return 1

    snapshots = storage.list_snapshots()
    if not snapshots:
        print("No snapshots yet.")
        return 0

    print(f"{'#':<4} {'ID':<10} {'Date':<20} {'Files':<8} {'Δ Add/Mod/Del':<16} Message")
    print("-" * 90)
    for i, snap in enumerate(snapshots):
        added = sum(1 for c in snap.changes if c.change_type.value == "added")
        modified = sum(1 for c in snap.changes if c.change_type.value == "modified")
        deleted = sum(1 for c in snap.changes if c.change_type.value == "deleted")
        date_str = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(snap.timestamp))
        print(
            f"{i:<4} {snap.snapshot_id[:8]:<10} {date_str:<20} "
            f"{len(snap.files):<8} +{added}/~{modified}/-{deleted:<8} {snap.message}"
        )
    print(f"\nTotal: {len(snapshots)} snapshot(s)")

    if args.verbose:
        stats = storage.total_stats()
        print(f"\nRepository stats:")
        print(f"  Unique blobs:    {stats['unique_blobs']}")
        print(f"  Physical size:   {human_size(stats['physical_size'])}")
        print(f"  Logical size:    {human_size(stats['logical_size'])}")
        print(f"  Dedupe ratio:    {stats['dedupe_ratio']:.2f}x")
    return 0


def cmd_show(args):
    try:
        storage = SnapshotStorage.open_repo(args.repo)
    except Exception as e:
        print(f"Error opening repo: {e}")
        return 1

    snap = storage.find_snapshot(args.snapshot)
    if not snap:
        print(f"Snapshot not found: {args.snapshot}")
        return 1

    date_str = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(snap.timestamp))
    print(f"Snapshot:      {snap.snapshot_id}")
    print(f"Date:          {date_str}")
    print(f"Source:        {snap.source_path}")
    print(f"Parent:        {snap.parent_id[:8] + '...' if snap.parent_id else '(root)'}")
    print(f"Files:         {len(snap.files)}")
    print(f"Message:       {snap.message}")

    if args.changes:
        print(f"\nChanges:")
        for change in snap.changes:
            mark = {
                "added": "+",
                "modified": "~",
                "deleted": "-",
                "unchanged": " ",
            }[change.change_type.value]
            size = ""
            if change.new_entry and not change.new_entry.is_dir:
                size = f" ({human_size(change.new_entry.size)})"
            print(f"  {mark} {change.path}{size}")

    if args.files:
        print(f"\nFiles:")
        for path, entry in sorted(snap.files.items()):
            t = "d" if entry.is_dir else "f"
            size = human_size(entry.size) if not entry.is_dir else "     "
            print(f"  {t} {size:<8} {path}")

    return 0


def cmd_restore(args):
    try:
        storage = SnapshotStorage.open_repo(args.repo)
    except Exception as e:
        print(f"Error opening repo: {e}")
        return 1

    engine = RestoreEngine(storage)

    if args.preview:
        actions = engine.preview_restore(args.snapshot, args.dest)
        print(f"Restore preview ({len(actions)} items):")
        for a in actions:
            size = human_size(a["size"]) if a["type"] == "file" else "     "
            print(f"  {a['action']:<10} {a['type']} {size:<8} {a['path']}")
        return 0

    try:
        restored, skipped, errors = engine.restore(
            args.snapshot,
            args.dest,
            overwrite=args.overwrite,
            preserve_permissions=not args.no_perms,
            progress_callback=progress_restore if not args.quiet else None,
            include_patterns=args.include,
            exclude_patterns=args.exclude,
        )
        print(f"\nRestore complete:")
        print(f"  Restored: {restored}")
        print(f"  Skipped:  {skipped}")
        print(f"  Errors:   {errors}")
        return 0 if errors == 0 else 2
    except ValueError as e:
        print(f"Error: {e}")
        return 1


def cmd_restore_file(args):
    try:
        storage = SnapshotStorage.open_repo(args.repo)
    except Exception as e:
        print(f"Error opening repo: {e}")
        return 1

    engine = RestoreEngine(storage)
    ok = engine.restore_single_file(
        args.snapshot,
        args.file,
        args.dest,
        overwrite=args.overwrite,
        preserve_permissions=not args.no_perms,
    )
    if ok:
        print(f"Restored: {args.file} -> {args.dest}")
        return 0
    else:
        print("Restore failed.")
        return 1


def cmd_retention(args):
    try:
        storage = SnapshotStorage.open_repo(args.repo)
    except Exception as e:
        print(f"Error opening repo: {e}")
        return 1

    policy = RetentionPolicy(
        keep_last_n=args.keep_last,
        keep_hourly=args.keep_hourly,
        keep_daily=args.keep_daily,
        keep_weekly=args.keep_weekly,
        keep_monthly=args.keep_monthly,
        keep_yearly=args.keep_yearly,
    )

    manager = RetentionManager(storage)
    result = manager.apply_retention(policy, dry_run=args.dry_run)

    print(f"Retention policy: {result['policy']}")
    print(f"  Total snapshots:    {result['total_snapshots']}")
    print(f"  Will keep:          {result['keep_count']}")
    print(f"  Will delete:        {result['delete_count']}")
    if result["dry_run"]:
        print("\n(DRY RUN) Scheduled for deletion:")
    else:
        print("\nDeleted snapshots:")

    total_bytes = 0
    for info in result["deleted_snapshots"]:
        if result["dry_run"]:
            blobs = info.get("would_remove_blobs", 0)
            bts = info.get("would_free_bytes", 0)
        else:
            blobs = info.get("blobs_removed", 0)
            bts = info.get("bytes_freed", 0)
        total_bytes += bts
        print(f"  {info['snapshot_id'][:8]}  {info['time_str']}  "
              f"{info['num_files']} files  {blobs} blobs  {human_size(bts)}")

    if result["delete_count"] > 0:
        print(f"\nTotal storage freed: {human_size(total_bytes)}")
    return 0


def cmd_diff(args):
    try:
        storage = SnapshotStorage.open_repo(args.repo)
    except Exception as e:
        print(f"Error opening repo: {e}")
        return 1

    engine = RestoreEngine(storage)
    try:
        diffs = engine.diff_snapshots(args.a, args.b)
    except ValueError as e:
        print(f"Error: {e}")
        return 1

    if not diffs:
        print("No differences.")
        return 0

    for d in diffs:
        if d["change"] == "deleted_in_b":
            size = human_size(d["a"]["size"]) if not d["a"]["is_dir"] else "DIR"
            print(f"  - {d['path']}  [{size}]")
        elif d["change"] == "added_in_b":
            size = human_size(d["b"]["size"]) if not d["b"]["is_dir"] else "DIR"
            print(f"  + {d['path']}  [{size}]")
        else:
            sa = human_size(d["a"]["size"]) if not d["a"]["is_dir"] else "DIR"
            sb = human_size(d["b"]["size"]) if not d["b"]["is_dir"] else "DIR"
            print(f"  ~ {d['path']}  [{sa} -> {sb}]")
    print(f"\n{len(diffs)} difference(s)")
    return 0


def cmd_stats(args):
    try:
        storage = SnapshotStorage.open_repo(args.repo)
    except Exception as e:
        print(f"Error opening repo: {e}")
        return 1

    stats = storage.total_stats()
    print(f"Repository statistics:")
    print(f"  Snapshots:       {stats['num_snapshots']}")
    print(f"  Unique blobs:    {stats['unique_blobs']}")
    print(f"  Physical size:   {human_size(stats['physical_size'])}")
    print(f"  Logical size:    {human_size(stats['logical_size'])}")
    print(f"  Dedupe ratio:    {stats['dedupe_ratio']:.2f}x")

    if args.verbose:
        manager = RetentionManager(storage)
        integrity = manager.verify_chain_integrity()
        print(f"\nIntegrity check:")
        print(f"  Healthy:         {integrity['is_healthy']}")
        print(f"  Missing blobs:   {integrity['missing_blobs']}")
        print(f"  Pruned parents:  {integrity['broken_parents']} (non-critical)")
        for issue in integrity["issues"][:20]:
            print(f"    ERROR [{issue['issue']}] {issue['detail']}")
        for warn in integrity["warnings"][:20]:
            print(f"    WARN  [{warn['issue']}] {warn['detail']}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="ibackup",
        description="Incremental Backup and Snapshot Tool",
    )
    parser.add_argument("-v", "--verbose", action="store_true", help="Verbose output")
    parser.add_argument("-q", "--quiet", action="store_true", help="Suppress progress")
    parser.add_argument("-R", "--repo", default="./backup_repo", help="Repository path")

    sub = parser.add_subparsers(dest="command", required=True)

    p_init = sub.add_parser("init", help="Initialize backup repository")
    p_init.add_argument("source", help="Source directory to back up")
    p_init.add_argument("--no-compression", action="store_true", help="Disable blob compression")
    p_init.set_defaults(func=cmd_init)

    p_backup = sub.add_parser("backup", help="Create new backup snapshot")
    p_backup.add_argument("-m", "--message", default="", help="Snapshot message")
    p_backup.add_argument("--full-scan", action="store_true", help="Force full hash scan")
    p_backup.add_argument("--exclude", action="append", help="Exclude pattern (fnmatch)")
    p_backup.add_argument("--dry-run", action="store_true", help="Do not write changes")
    p_backup.set_defaults(func=cmd_backup)

    p_list = sub.add_parser("list", help="List snapshots")
    p_list.add_argument("-v", "--verbose", action="store_true")
    p_list.set_defaults(func=cmd_list)

    p_show = sub.add_parser("show", help="Show snapshot details")
    p_show.add_argument("snapshot", help="Snapshot ID, prefix, index, or date")
    p_show.add_argument("--changes", action="store_true", help="Show change list")
    p_show.add_argument("--files", action="store_true", help="Show all files")
    p_show.set_defaults(func=cmd_show)

    p_restore = sub.add_parser("restore", help="Restore files from snapshot")
    p_restore.add_argument("snapshot", help="Snapshot to restore")
    p_restore.add_argument("dest", help="Destination directory")
    p_restore.add_argument("--overwrite", action="store_true", help="Overwrite existing files")
    p_restore.add_argument("--no-perms", action="store_true", help="Don't restore permissions")
    p_restore.add_argument("--include", action="append", help="Include pattern")
    p_restore.add_argument("--exclude", action="append", help="Exclude pattern")
    p_restore.add_argument("--preview", action="store_true", help="Preview actions only")
    p_restore.set_defaults(func=cmd_restore)

    p_rf = sub.add_parser("restore-file", help="Restore single file")
    p_rf.add_argument("snapshot", help="Snapshot to restore from")
    p_rf.add_argument("file", help="File path within snapshot")
    p_rf.add_argument("dest", help="Destination file or directory")
    p_rf.add_argument("--overwrite", action="store_true")
    p_rf.add_argument("--no-perms", action="store_true")
    p_rf.set_defaults(func=cmd_restore_file)

    p_ret = sub.add_parser("prune", help="Apply retention policy and delete old snapshots")
    p_ret.add_argument("--keep-last", type=int, default=None, help="Keep last N snapshots")
    p_ret.add_argument("--keep-hourly", type=int, default=None, help="Keep N hourly")
    p_ret.add_argument("--keep-daily", type=int, default=None, help="Keep N daily")
    p_ret.add_argument("--keep-weekly", type=int, default=None, help="Keep N weekly")
    p_ret.add_argument("--keep-monthly", type=int, default=None, help="Keep N monthly")
    p_ret.add_argument("--keep-yearly", type=int, default=None, help="Keep N yearly")
    p_ret.add_argument("--dry-run", action="store_true", help="Preview only")
    p_ret.set_defaults(func=cmd_retention)

    p_diff = sub.add_parser("diff", help="Compare two snapshots")
    p_diff.add_argument("a", help="Snapshot A (earlier)")
    p_diff.add_argument("b", help="Snapshot B (later)")
    p_diff.set_defaults(func=cmd_diff)

    p_stats = sub.add_parser("stats", help="Repository statistics")
    p_stats.add_argument("-v", "--verbose", action="store_true")
    p_stats.set_defaults(func=cmd_stats)

    return parser


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    setup_logging(getattr(args, "verbose", False))
    return args.func(args) or 0


if __name__ == "__main__":
    sys.exit(main())
