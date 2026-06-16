import os
import sys
import json
import time
import logging
import argparse
from typing import Optional, List

from models import RetentionPolicy, FileEntry
from scanner import FileScanner, ScanStrategy
from incremental import IncrementalCalculator
from storage import SnapshotStorage
from restore import RestoreEngine
from retention import RetentionManager
from maintenance import RepositoryMaintainer, Exporter, DiffExporter

logger = logging.getLogger(__name__)


def _configure_stdio_encoding():
    for stream in (sys.stdout, sys.stderr):
        try:
            reconfig = getattr(stream, "reconfigure", None)
            if reconfig:
                reconfig(encoding="utf-8", errors="replace")
        except Exception:
            pass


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
        print(f"  Default scan strategy: {ScanStrategy.default().value}")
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

    strategy = ScanStrategy(args.strategy)
    scanner = FileScanner(
        storage.config.source_path,
        exclude_patterns=args.exclude or [],
        progress_callback=progress_scan if not args.quiet else None,
        strategy=strategy,
    )

    last_snap = storage.latest_snapshot()
    strategy_desc = strategy.value
    if args.full_scan:
        strategy_desc = "strict (--full-scan)"
    print(f"Scan strategy: {strategy_desc}")

    if args.full_scan or strategy == ScanStrategy.STRICT:
        print("Full scan (hashing every file)...")
        entries = scanner.scan_strict()
    elif last_snap:
        print(f"Incremental scan (strategy={strategy.value})...")
        entries = scanner.scan(last_snap.files)
    else:
        print("First backup: scanning all files...")
        entries = scanner.scan(None)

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
    if stats['added'] == 0 and stats['modified'] == 0 and stats['deleted'] == 0:
        print("  (no changes detected since previous snapshot)")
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

    total_size = sum(e.size for e in snap.files.values() if not e.is_dir)
    print(f"Total size:    {human_size(total_size)}")

    if args.changes:
        print(f"\nChanges:")
        for change in sorted(snap.changes, key=lambda c: c.path):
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
            sha_short = entry.sha256[:12] if entry.sha256 else "            "
            print(f"  {t} {size:<8} {sha_short}  {path}")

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


def cmd_prune(args):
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

    print(result["summary"])
    print()

    if args.dry_run:
        print("(DRY RUN - no changes applied)")
    else:
        print(f"Deleted {result['delete_count']} snapshot(s):")
        print(f"  Blobs removed: {result['blobs_removed']}")
        print(f"  Space freed:   {human_size(result['bytes_freed'])}")
        if "remaining_healthy" in result:
            status = "[OK] HEALTHY" if result["remaining_healthy"] else "[ERR] ISSUES DETECTED"
            print(f"  Remaining:     {result['remaining_snapshots']} snapshots ({status})")

    if args.dry_run:
        print("\nRun without --dry-run to apply these changes.")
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

    added = modified = deleted = 0
    for d in diffs:
        if d["change"] == "deleted_in_b":
            deleted += 1
            size = human_size(d["a"]["size"]) if not d["a"]["is_dir"] else "DIR"
            print(f"  - {d['path']}  [{size}]")
        elif d["change"] == "added_in_b":
            added += 1
            size = human_size(d["b"]["size"]) if not d["b"]["is_dir"] else "DIR"
            print(f"  + {d['path']}  [{size}]")
        else:
            modified += 1
            sa = human_size(d["a"]["size"]) if not d["a"]["is_dir"] else "DIR"
            sb = human_size(d["b"]["size"]) if not d["b"]["is_dir"] else "DIR"
            print(f"  ~ {d['path']}  [{sa} -> {sb}]")
    print(f"\n{len(diffs)} difference(s): +{added} ~{modified} -{deleted}")
    return 0


def cmd_stats(args):
    try:
        storage = SnapshotStorage.open_repo(args.repo)
    except Exception as e:
        print(f"Error opening repo: {e}")
        return 1

    stats = storage.total_stats()
    print(f"Repository statistics:")
    print(f"  Path:            {storage.repo_path}")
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
        print(f"  Orphan blobs:    {integrity['orphan_blobs']}")
        print(f"  Missing indexes: {integrity['missing_indexes']}")
        print(f"  Pruned parents:  {integrity['broken_parents']} (non-critical)")
        for issue in integrity["issues"][:20]:
            sev = issue.get("severity", "info").upper()
            print(f"    [{sev}] {issue['issue']}: {issue['detail']}")
    return 0


def cmd_verify(args):
    try:
        storage = SnapshotStorage.open_repo(args.repo)
    except Exception as e:
        print(f"Error opening repo: {e}")
        return 1

    maintainer = RepositoryMaintainer(storage)
    report = maintainer.verify(deep=args.deep)
    print(maintainer.format_verify_report(report))

    if report["repairs_available"] > 0:
        print(f"\n{report['repairs_available']} repairs available. Run 'repair' command to fix.")
    return 0 if report["ok"] else 2


def cmd_repair(args):
    try:
        storage = SnapshotStorage.open_repo(args.repo)
    except Exception as e:
        print(f"Error opening repo: {e}")
        return 1

    maintainer = RepositoryMaintainer(storage)

    verify_report = maintainer.verify(deep=False)
    print(maintainer.format_verify_report(verify_report))
    print()

    if not verify_report["repairs_available"]:
        print("Nothing to repair.")
        if not verify_report["ok"]:
            print("Warning: unrecoverable errors remain (see above).")
            return 2
        return 0

    repair_report = maintainer.repair(dry_run=args.dry_run)

    if args.dry_run:
        print("=== REPAIR PREVIEW (DRY RUN) ===")
    else:
        print("=== REPAIR RESULT ===")

    print(f"Summary: {repair_report['summary']}")

    if args.verbose or repair_report["actions"]:
        print(f"\nActions ({len(repair_report['actions'])}):")
        for action in repair_report["actions"]:
            print(f"  - {action['action']}: {json.dumps({k: v for k, v in action.items() if k != 'action'})}")

    if args.dry_run:
        print("\nRun without --dry-run to perform these repairs.")
    else:
        print(f"\nPost-repair verification...")
        post = maintainer.verify(deep=False)
        post_ok = "[OK] PASS" if post["ok"] else "[ERR] STILL HAS ISSUES"
        print(f"  Status: {post_ok}")
        print(f"  Remaining issues: {len(post['issues'])}")
        if post["unrecoverable_issues"] if "unrecoverable_issues" in post else 0:
            print("  Note: Some issues are unrecoverable (e.g. missing blobs)")
    return 0 if verify_report["ok"] or repair_report["actions"] else 2


def cmd_export(args):
    try:
        storage = SnapshotStorage.open_repo(args.repo)
    except Exception as e:
        print(f"Error opening repo: {e}")
        return 1

    exporter = Exporter(storage)
    try:
        content = exporter.export_manifest(
            args.snapshot,
            fmt=args.format,
            include_changes=not args.no_changes,
            include_files=not args.no_files,
        )
    except ValueError as e:
        print(f"Error: {e}")
        return 1

    if args.output:
        out_path = os.path.abspath(args.output)
        os.makedirs(os.path.dirname(out_path) or ".", exist_ok=True)
        with open(out_path, "w", encoding="utf-8") as f:
            f.write(content)
        print(f"Exported {args.format.upper()} manifest to: {out_path}")
        print(f"  Size: {human_size(len(content))}")
    else:
        print(content)
    return 0


def cmd_diff_export(args):
    try:
        storage = SnapshotStorage.open_repo(args.repo)
    except Exception as e:
        print(f"Error opening repo: {e}")
        return 1

    exporter = DiffExporter(storage)
    try:
        content = exporter.export_diff(
            args.a,
            args.b,
            fmt=args.format,
        )
    except ValueError as e:
        print(f"Error: {e}")
        return 1

    if args.output:
        out_path = os.path.abspath(args.output)
        os.makedirs(os.path.dirname(out_path) or ".", exist_ok=True)
        with open(out_path, "w", encoding="utf-8") as f:
            f.write(content)
        print(f"Exported diff ({args.format.upper()}) to: {out_path}")
        print(f"  Size: {human_size(len(content))}")
    else:
        print(content)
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
    p_backup.add_argument(
        "--strategy", choices=[s.value for s in ScanStrategy],
        default=ScanStrategy.default().value,
        help="Scan strategy: strict (hash all), auto (reliable), quick (mtime+size only)"
    )
    p_backup.add_argument("--full-scan", action="store_true", help="Force full hash scan (alias for --strategy=strict)")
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
    p_ret.add_argument("--dry-run", action="store_true", help="Preview only, do not delete")
    p_ret.set_defaults(func=cmd_prune)

    p_diff = sub.add_parser("diff", help="Compare two snapshots")
    p_diff.add_argument("a", help="Snapshot A (earlier)")
    p_diff.add_argument("b", help="Snapshot B (later)")
    p_diff.set_defaults(func=cmd_diff)

    p_stats = sub.add_parser("stats", help="Repository statistics")
    p_stats.add_argument("-v", "--verbose", action="store_true")
    p_stats.set_defaults(func=cmd_stats)

    p_verify = sub.add_parser("verify", help="Verify repository integrity")
    p_verify.add_argument("--deep", action="store_true", help="Verify SHA-256 of every blob (slow)")
    p_verify.set_defaults(func=cmd_verify)

    p_repair = sub.add_parser("repair", help="Repair repository issues")
    p_repair.add_argument("--dry-run", action="store_true", help="Preview repairs")
    p_repair.add_argument("-v", "--verbose", action="store_true")
    p_repair.set_defaults(func=cmd_repair)

    p_export = sub.add_parser("export", help="Export snapshot manifest to JSON/text/CSV")
    p_export.add_argument("snapshot", help="Snapshot to export")
    p_export.add_argument("-f", "--format", choices=["json", "text", "csv"], default="text",
                          help="Output format (default: text)")
    p_export.add_argument("-o", "--output", default=None, help="Output file (default: stdout)")
    p_export.add_argument("--no-changes", action="store_true", help="Omit change list")
    p_export.add_argument("--no-files", action="store_true", help="Omit full file listing")
    p_export.set_defaults(func=cmd_export)

    p_diff_export = sub.add_parser("diff-export", help="Export diff between two snapshots as JSON/text/CSV")
    p_diff_export.add_argument("a", help="Snapshot A (earlier)")
    p_diff_export.add_argument("b", help="Snapshot B (later)")
    p_diff_export.add_argument("-f", "--format", choices=["json", "text", "csv"], default="text",
                               help="Output format (default: text)")
    p_diff_export.add_argument("-o", "--output", default=None, help="Output file (default: stdout)")
    p_diff_export.set_defaults(func=cmd_diff_export)

    return parser


def main(argv=None):
    _configure_stdio_encoding()
    parser = build_parser()
    args = parser.parse_args(argv)
    setup_logging(getattr(args, "verbose", False))
    return args.func(args) or 0


if __name__ == "__main__":
    sys.exit(main())
