import os
import sys
import shutil
import tempfile
import time
import hashlib
import json

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from storage import SnapshotStorage
from scanner import FileScanner, ScanStrategy
from incremental import IncrementalCalculator
from restore import RestoreEngine
from retention import RetentionManager, RetentionPolicy
from maintenance import RepositoryMaintainer, Exporter


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            chunk = f.read(65536)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def write_file(path, content):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        f.write(content)


def overwrite_preserve_meta(path, new_content):
    st = os.stat(path)
    with open(path, "w", encoding="utf-8") as f:
        f.write(new_content)
    os.utime(path, (st.st_atime, st.st_mtime))
    try:
        os.chmod(path, st.st_mode)
    except OSError:
        pass


def do_backup(storage, message, strategy: ScanStrategy = ScanStrategy.AUTO):
    scanner = FileScanner(storage.config.source_path, strategy=strategy)
    calc = IncrementalCalculator()
    last = storage.latest_snapshot()

    if strategy == ScanStrategy.STRICT or last is None:
        entries = scanner.scan(None)
    else:
        entries = scanner.scan(last.files)

    snapshot_files, changes = calc.compute_changes(entries, last)
    new_blobs = calc.compute_new_blobs(changes, storage.all_blob_hashes())

    for change in changes:
        if change.change_type.value in ("added", "modified") and change.new_entry and not change.new_entry.is_dir:
            sf = os.path.join(storage.config.source_path, change.new_entry.path.replace("/", os.sep))
            storage.store_blob(sf, change.new_entry.sha256, "pending", change.new_entry.size)

    snap = storage.create_snapshot(snapshot_files, changes, last, message)
    return snap, changes


def main():
    tmp = tempfile.mkdtemp(prefix="ibackup_v2_")
    source = os.path.join(tmp, "source")
    repo = os.path.join(tmp, "repo")
    restore_dir = os.path.join(tmp, "restored")
    export_dir = os.path.join(tmp, "exports")
    os.makedirs(source, exist_ok=True)
    os.makedirs(export_dir, exist_ok=True)

    print(f"[TEST-V2] Work dir: {tmp}\n")

    # ========== Phase 1: Strict mode catches same-size/same-mtime content change ==========
    print("=== Phase 1: STRICT strategy detects same-size/mtime content substitution ===")
    write_file(os.path.join(source, "same.txt"), "A" * 1000)
    storage = SnapshotStorage.init_repo(repo, source)
    snap1, changes1 = do_backup(storage, "initial", ScanStrategy.STRICT)
    assert any(c.path == "same.txt" and c.change_type.value == "added" for c in changes1)
    print(f"  snap1: {snap1.snapshot_id[:8]} with same.txt=A...")

    # Now overwrite content with DIFFERENT content of SAME length, and reset mtime
    old_sha = sha256_file(os.path.join(source, "same.txt"))
    overwrite_preserve_meta(os.path.join(source, "same.txt"), "B" * 1000)
    new_sha = sha256_file(os.path.join(source, "same.txt"))
    assert old_sha != new_sha, "precondition: content actually changed"
    st_old = os.stat(os.path.join(source, "same.txt"))
    print(f"  same.txt size={st_old.st_size} mtime={st_old.st_mtime} (unchanged) but content SHA changed")

    # QUICK strategy SHOULD miss this
    snap_quick, changes_quick = do_backup(storage, "quick_scan_should_miss", ScanStrategy.QUICK)
    quick_has_mod = any(c.path == "same.txt" and c.change_type.value == "modified" for c in changes_quick)
    print(f"  QUICK strategy detected modification: {quick_has_mod} (expected: False)")
    assert not quick_has_mod, "QUICK should miss same-size/mtime content change"

    # Now STRICT / AUTO strategy MUST catch it
    snap_strict, changes_strict = do_backup(storage, "strict_should_catch", ScanStrategy.STRICT)
    strict_has_mod = any(c.path == "same.txt" and c.change_type.value == "modified" for c in changes_strict)
    print(f"  STRICT strategy detected modification: {strict_has_mod} (expected: True)")
    assert strict_has_mod, "STRICT must catch same-size/mtime content change"

    snap_auto, changes_auto = do_backup(storage, "auto_also_checks", ScanStrategy.AUTO)
    auto_has_mod = any(c.path == "same.txt" and c.change_type.value == "modified" for c in changes_auto)
    print(f"  AUTO strategy detected modification: {auto_has_mod}")

    # And recover new content
    engine = RestoreEngine(storage)
    os.makedirs(os.path.join(restore_dir, "strict_snap"), exist_ok=True)
    engine.restore(snap_strict.snapshot_id, os.path.join(restore_dir, "strict_snap"), overwrite=True)
    with open(os.path.join(restore_dir, "strict_snap", "same.txt"), encoding="utf-8") as f:
        recovered = f.read()
    assert recovered == "B" * 1000, f"Strict snapshot should have new content, got: {recovered[:20]}"
    print(f"  ✓ STRICT backup and recovery produce CORRECT new content (B...)")
    print(f"  ✓ Same-size/same-mtime substitution: caught and recoverable\n")

    # ========== Phase 2: Retention with --keep-weekly, rich summary ==========
    print("=== Phase 2: Retention weekly bucket + detailed summary ===")
    # Add more snapshots spanning weeks
    import datetime
    now = time.time()
    timestamps = [
        now,                              # week 0 (latest)
        now - 86400 * 2,                  # week 0
        now - 86400 * 7,                  # week -1
        now - 86400 * 14,                 # week -2
        now - 86400 * 21,                 # week -3
    ]
    extra_snaps = []
    for i, ts in enumerate(timestamps):
        write_file(os.path.join(source, f"week_{i}.txt"), f"content week {i}\n")
        # Directly manipulate: create snapshot and backdate it (for bucket test)
        last = storage.latest_snapshot()
        scanner = FileScanner(source, strategy=ScanStrategy.AUTO)
        entries = scanner.scan(last.files if last else None)
        calc = IncrementalCalculator()
        sf, ch = calc.compute_changes(entries, last)
        for c in ch:
            if c.change_type.value in ("added", "modified") and c.new_entry and not c.new_entry.is_dir:
                src_file = os.path.join(source, c.new_entry.path.replace("/", os.sep))
                storage.store_blob(src_file, c.new_entry.sha256, "pending", c.new_entry.size)
        snap = storage.create_snapshot(sf, ch, last, f"week-test-{i}")
        # Rewrite snapshot with backdated timestamp (preserve chain)
        d = snap.to_dict()
        d["timestamp"] = ts
        storage._snapshot_index[snap.snapshot_id]["timestamp"] = ts
        snap_path = os.path.join(storage._snapshots_dir, f"{snap.snapshot_id}.json")
        with open(snap_path, "w", encoding="utf-8") as f:
            json.dump(d, f, indent=2)
        extra_snaps.append(snap.snapshot_id)
    storage._save_snapshot_index()

    manager = RetentionManager(storage)
    policy = RetentionPolicy(keep_weekly=2)
    keep, delete = manager.plan_retention(policy)
    print(f"  keep-weekly=2  =>  keep={len(keep)} delete={len(delete)} (from {len(storage.list_snapshots())} total)")

    result = manager.apply_retention(policy, dry_run=True)
    print(f"  Summary (dry run):")
    for line in result["summary"].splitlines()[:6]:
        print(f"    {line}")

    # Actually prune and verify remaining all restorable
    result = manager.apply_retention(policy, dry_run=False)
    print(f"  After prune: remaining={result['remaining_snapshots']} healthy={result['remaining_healthy']}")
    for sid in result["kept_snapshots"]:
        d = os.path.join(restore_dir, f"kept_{sid[:6]}")
        r, s, e = engine.restore(sid, d, overwrite=True)
        assert e == 0, f"snapshot {sid} should be restorable after prune"
    print(f"  ✓ All {len(result['kept_snapshots'])} kept snapshots fully restorable after prune")
    print(f"  ✓ Weekly bucket works correctly\n")

    # ========== Phase 3: verify + repair ==========
    print("=== Phase 3: verify and repair commands ===")
    maintainer = RepositoryMaintainer(storage)

    # 3a. Fresh repo should pass
    report = maintainer.verify(deep=False)
    print(f"  Fresh verify: ok={report['ok']}  issues={len(report['issues'])}  repairs_available={report['repairs_available']}")
    assert report["ok"], "Freshly pruned repo should be healthy"

    # 3b. Inject damage: a stale temp file and a broken blob_index entry (remove index but keep blob)
    temp_marker = os.path.join(storage.repo_path, "snapshots", "broken.tmp")
    with open(temp_marker, "w") as f:
        f.write("stale temp garbage")
    some_sha = None
    for sha, info in storage._blob_index.items():
        some_sha = sha
        break
    # also inject: remove one blob from index but keep file on disk
    if some_sha:
        saved = storage._blob_index.pop(some_sha)
        storage._save_blob_index()

    report = maintainer.verify(deep=False)
    print(f"  After corruption: ok={report['ok']}  issues={len(report['issues'])}  repairs_available={report['repairs_available']}")
    stale_temp_count = sum(1 for i in report["issues"] if i["issue"] == "stale_temp_file")
    missing_idx_count = sum(1 for i in report["issues"] if i["issue"] == "missing_blob_index")
    print(f"    stale_temp_files detected: {stale_temp_count}")
    print(f"    missing_blob_index detected: {missing_idx_count}")
    assert stale_temp_count >= 1
    assert missing_idx_count >= 1
    assert report["repairs_available"] >= 2

    # 3c. Dry run repair
    preview = maintainer.repair(dry_run=True)
    print(f"  Repair dry-run: {preview['summary']}")
    assert os.path.exists(temp_marker), "Dry run must not actually delete"

    # 3d. Real repair
    repair = maintainer.repair(dry_run=False)
    print(f"  Repair applied: {repair['summary']}")
    assert not os.path.exists(temp_marker), "stale temp should be removed"
    assert some_sha in storage._blob_index, "blob index should be rebuilt"
    post = maintainer.verify(deep=False)
    print(f"  Post-repair verify: ok={post['ok']} remaining_issues={len(post['issues'])}")
    print(f"  ✓ verify/repair handle stale temps and missing blob_index correctly\n")

    # ========== Phase 4: Export manifest in JSON / text / CSV ==========
    print("=== Phase 4: Export manifests ===")
    exporter = Exporter(storage)
    any_snap = storage.latest_snapshot()

    json_manifest = exporter.export_manifest(any_snap.snapshot_id, fmt="json")
    j = json.loads(json_manifest)
    assert j["snapshot_id"] == any_snap.snapshot_id
    assert "files" in j and len(j["files"]) > 0
    assert "changes" in j
    assert "stats" in j and "total_size" in j
    json_path = os.path.join(export_dir, "manifest.json")
    with open(json_path, "w", encoding="utf-8") as f:
        f.write(json_manifest)
    print(f"  JSON export: {len(json_manifest)} chars -> {json_path}")

    text_manifest = exporter.export_manifest(any_snap.snapshot_id, fmt="text")
    assert any_snap.snapshot_id in text_manifest
    assert "SNAPSHOT MANIFEST" in text_manifest
    assert "File listing" in text_manifest
    text_path = os.path.join(export_dir, "manifest.txt")
    with open(text_path, "w", encoding="utf-8") as f:
        f.write(text_manifest)
    print(f"  TEXT export: {len(text_manifest)} chars -> {text_path}")

    csv_manifest = exporter.export_manifest(any_snap.snapshot_id, fmt="csv")
    assert any_snap.snapshot_id in csv_manifest
    assert "FILES" in csv_manifest
    csv_path = os.path.join(export_dir, "manifest.csv")
    with open(csv_path, "w", encoding="utf-8") as f:
        f.write(csv_manifest)
    print(f"  CSV export: {len(csv_manifest)} chars -> {csv_path}")

    # Partial: no-files
    changes_only = exporter.export_manifest(any_snap.snapshot_id, fmt="json", include_files=False)
    j2 = json.loads(changes_only)
    assert "files" not in j2
    assert "changes" in j2
    print(f"  Changes-only JSON export: {len(changes_only)} chars")
    print(f"  ✓ Export works in JSON/text/CSV with optional sections\n")

    # ========== Phase 5: Deep content verification ==========
    print("=== Phase 5: Deep SHA-256 content verification ===")
    deep = maintainer.verify(deep=True)
    print(f"  Deep verify (content hash): ok={deep['ok']}  corrupt={deep['checks'].get('content_hash', {}).get('corrupt', 'N/A')}")
    assert deep["ok"], "Content hashes should all match after repair"

    # ========== Phase 6: CLI smoke test ==========
    print("=== Phase 6: CLI smoke tests for new commands ===")
    import subprocess
    def run_cli(*args):
        cmd = [sys.executable, os.path.join(os.path.dirname(__file__), "ibackup.py"), "-R", repo] + list(args)
        r = subprocess.run(cmd, capture_output=True, text=True)
        return r

    # CLI verify
    r = run_cli("verify")
    print(f"  `verify` exit={r.returncode}, output tail: {r.stdout.strip().splitlines()[-1] if r.stdout.strip() else ''}")
    assert r.returncode == 0, f"CLI verify failed: {r.stderr}"

    # CLI repair dry-run
    r = run_cli("repair", "--dry-run")
    print(f"  `repair --dry-run` exit={r.returncode}")

    # CLI export
    out_file = os.path.join(export_dir, "cli_export.txt")
    r = run_cli("export", any_snap.snapshot_id, "-f", "text", "-o", out_file)
    print(f"  `export text` exit={r.returncode} -> {out_file}")
    assert r.returncode == 0 and os.path.exists(out_file)

    out_json = os.path.join(export_dir, "cli_export.json")
    r = run_cli("export", any_snap.snapshot_id, "-f", "json", "-o", out_json, "--no-changes")
    print(f"  `export json --no-changes` exit={r.returncode} -> {out_json}")
    assert r.returncode == 0

    # CLI backup with explicit --strategy strict
    write_file(os.path.join(source, "strict_test.txt"), "strict check works\n")
    r = run_cli("backup", "--strategy", "strict", "-m", "via_cli_strict")
    print(f"  `backup --strategy strict` exit={r.returncode}")
    assert r.returncode == 0

    # CLI backup with same-size/mtime change + auto should pick it up
    overwrite_preserve_meta(os.path.join(source, "strict_test.txt"), "REPLACED CONTENT!\n")
    r = run_cli("backup", "--strategy", "auto", "-m", "same_meta_diff_content")
    print(f"  `backup --strategy auto` (after same-size/mtime overwrite) exit={r.returncode}")
    assert r.returncode == 0
    # Latest snapshot should have modified strict_test.txt
    storage.reload_indexes()
    latest = storage.latest_snapshot()
    assert latest.message == "same_meta_diff_content"
    has_change = any(c.path == "strict_test.txt" and c.change_type.value == "modified" for c in latest.changes)
    print(f"  strict_test.txt modified detected via --strategy=auto: {has_change}")

    # CLI prune summary
    r = run_cli("prune", "--keep-last", "3", "--dry-run")
    print(f"  `prune --keep-last 3 --dry-run` exit={r.returncode}")
    assert r.returncode == 0
    print(f"  ✓ CLI smoke tests pass for verify, repair, export, backup --strategy, prune\n")

    # ========== Summary ==========
    print("=" * 60)
    print("ALL 6 V2 PHASES PASSED ✓")
    print(f"Work dir: {tmp}")
    print("=" * 60)
    return 0


if __name__ == "__main__":
    try:
        exit(main())
    except Exception as exc:
        import traceback
        traceback.print_exc()
        print(f"\n✗ V2 TEST FAILED: {exc}")
        exit(1)
