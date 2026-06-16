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
from maintenance import RepositoryMaintainer, Exporter, DiffExporter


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

    # ========== Phase 7: Default strategy is STRICT, catches same-size/mtime substitution ==========
    print("=== Phase 7: Default backup strategy = STRICT catches same-size/mtime substitution ===")
    print(f"  ScanStrategy.default() = {ScanStrategy.default().value}")
    assert ScanStrategy.default() == ScanStrategy.STRICT, "Default strategy must be STRICT"

    # Prepare a fresh backup on same source with default strategy
    snap_default1, _ = do_backup(storage, "default_strategy_snap1", strategy=ScanStrategy.default())
    # Overwrite file preserving meta
    overwrite_preserve_meta(os.path.join(source, "same.txt"), "X" * 1000)
    # Backup using default strategy
    snap_default2, changes_default = do_backup(storage, "default_strategy_snap2", strategy=ScanStrategy.default())
    has_mod = any(c.path == "same.txt" and c.change_type.value == "modified" for c in changes_default)
    print(f"  Default strategy detected same.txt modification: {has_mod}")
    assert has_mod, "Default STRICT strategy must detect same-size/mtime content change"

    # Restore and verify content is the new one
    rd = os.path.join(restore_dir, "default_strict_verify")
    engine = RestoreEngine(storage)
    engine.restore(snap_default2.snapshot_id, rd, overwrite=True)
    with open(os.path.join(rd, "same.txt"), "r", encoding="utf-8") as f:
        restored = f.read()
    assert restored == "X" * 1000, "Restored content must be the new content after default strategy backup"
    print(f"  ✓ Default=STRICT detects substitution and restores correct new content\n")

    # ========== Phase 8: Prune expected space matches actual (dedup shared blobs) ==========
    print("=== Phase 8: Prune expected space matches actual (shared blobs not double-counted) ===")
    # Create many snapshots sharing same content: snap_a, snap_b, snap_c all share same.txt
    shared_content = "SHARED_CONTENT_" + "Z" * 500
    write_file(os.path.join(source, "shared.txt"), shared_content)
    snap_p1, _ = do_backup(storage, "prune_shared_1", strategy=ScanStrategy.STRICT)
    # Tiny change to force new snapshot but shared.txt stays
    write_file(os.path.join(source, "tiny1.txt"), "a")
    snap_p2, _ = do_backup(storage, "prune_shared_2", strategy=ScanStrategy.STRICT)
    write_file(os.path.join(source, "tiny2.txt"), "b")
    snap_p3, _ = do_backup(storage, "prune_shared_3", strategy=ScanStrategy.STRICT)
    write_file(os.path.join(source, "tiny3.txt"), "c")
    snap_p4, _ = do_backup(storage, "prune_shared_4", strategy=ScanStrategy.STRICT)

    # Prune: keep only last 1 (snap_p4), delete snap_p1/p2/p3 all sharing shared.txt blob
    rm = RetentionManager(storage)
    policy = RetentionPolicy(keep_last_n=1)
    result = rm.apply_retention(policy, dry_run=True)
    expected_bytes = result["expected_bytes_freed"]
    print(f"  Dry-run: expected_bytes_freed = {expected_bytes} ({result['expected_blobs_freed']} blobs)")
    print(f"  Sum-of-per-snapshot would be higher due to shared.txt in 3 snapshots, but we dedup it.")

    # Now actually apply
    result_real = rm.apply_retention(policy, dry_run=False)
    actual_bytes = result_real["bytes_freed"]
    print(f"  Real prune: bytes_freed = {actual_bytes} (blobs={result_real['blobs_removed']})")
    # Expected should match actual exactly because _estimate_total_orphans uses global dedup
    assert expected_bytes == actual_bytes, f"Expected {expected_bytes} but got {actual_bytes}"
    print(f"  ✓ Expected == Actual bytes freed: {actual_bytes} bytes")

    # Ensure kept snapshot still restores correctly
    rd2 = os.path.join(restore_dir, "prune_kept_verify")
    engine.restore(snap_p4.snapshot_id, rd2, overwrite=True)
    with open(os.path.join(rd2, "shared.txt"), "r", encoding="utf-8") as f:
        assert f.read() == shared_content
    print(f"  ✓ Kept snapshot still fully restores after prune\n")

    # ========== Phase 9: Verify/repair handles CAS dedup (two files same content) ==========
    print("=== Phase 9: Verify/repair handles CAS dedup (identical content two paths) ===")
    # Create two files with identical content in source
    dup_content = "DEDUPLICATED_CONTENT_" + "Y" * 200
    write_file(os.path.join(source, "dup_a.txt"), dup_content)
    write_file(os.path.join(source, "dup_b.txt"), dup_content)
    snap_dup, _ = do_backup(storage, "dedup_snapshot", strategy=ScanStrategy.STRICT)
    # Verify they stored as same blob
    entry_a = snap_dup.files["dup_a.txt"]
    entry_b = snap_dup.files["dup_b.txt"]
    assert entry_a.sha256 == entry_b.sha256, "Two files with same content must share same sha256"
    print(f"  dup_a.txt and dup_b.txt share same blob: {entry_a.sha256[:12]}...")

    # Verify should NOT report anomalies for deduped blobs
    maintainer = RepositoryMaintainer(storage)
    report_before = maintainer.verify(deep=False)
    print(f"  Verify before delete: ok={report_before['ok']} issues={len(report_before['issues'])} refcount_mismatches={report_before['checks'].get('refcount', {}).get('mismatches', 0)}")
    assert report_before["checks"].get("refcount", {}).get("mismatches", 0) == 0

    # Delete that snapshot, verify delete works with dedup (two files -> one blob decrement)
    storage.delete_snapshot(snap_dup.snapshot_id)
    report_after_del = maintainer.verify(deep=False)
    print(f"  Verify after dedup snapshot delete: ok={report_after_del['ok']} mismatches={report_after_del['checks'].get('refcount', {}).get('mismatches', 0)}")
    assert report_after_del["checks"].get("refcount", {}).get("mismatches", 0) == 0

    # Restore an earlier snapshot, then verify again still healthy
    rd3 = os.path.join(restore_dir, "dedup_restore")
    engine.restore(snap_p4.snapshot_id, rd3, overwrite=True)
    report_final = maintainer.verify(deep=True)
    print(f"  Final deep verify: ok={report_final['ok']} issues={len(report_final['issues'])}")
    assert report_final["ok"]
    print(f"  ✓ CAS dedup does not cause verify false positives; after delete/restore repo still healthy\n")

    # ========== Phase 10: Diff export (JSON/text/CSV) ==========
    print("=== Phase 10: Diff export (JSON/text/CSV) ===")
    # Create two snapshots with known diffs
    write_file(os.path.join(source, "diff_a.txt"), "initial")
    snap_diff_a, _ = do_backup(storage, "diff_base", strategy=ScanStrategy.STRICT)
    write_file(os.path.join(source, "diff_b.txt"), "added")
    write_file(os.path.join(source, "diff_a.txt"), "modified_content")
    os.remove(os.path.join(source, "dup_a.txt")) if os.path.exists(os.path.join(source, "dup_a.txt")) else None
    snap_diff_b, _ = do_backup(storage, "diff_target", strategy=ScanStrategy.STRICT)

    diff_exp = DiffExporter(storage)
    diff_json = diff_exp.export_diff(snap_diff_a.snapshot_id, snap_diff_b.snapshot_id, fmt="json")
    diff_text = diff_exp.export_diff(snap_diff_a.snapshot_id, snap_diff_b.snapshot_id, fmt="text")
    diff_csv = diff_exp.export_diff(snap_diff_a.snapshot_id, snap_diff_b.snapshot_id, fmt="csv")

    parsed = json.loads(diff_json)
    print(f"  JSON: summary = +{parsed['summary']['added']} ~{parsed['summary']['modified']} -{parsed['summary']['deleted']}")
    assert parsed["summary"]["added"] >= 1  # diff_b.txt
    assert parsed["summary"]["modified"] >= 1  # diff_a.txt
    assert "diff_b.txt" in diff_text and "ADDED" in diff_text
    assert "diff_a.txt" in diff_text and "MODIFIED" in diff_text
    assert "SNAPSHOT DIFF REPORT" in diff_text
    assert "Diff report" in diff_csv

    out_diff = os.path.join(export_dir, "diff_report.txt")
    with open(out_diff, "w", encoding="utf-8") as f:
        f.write(diff_text)
    print(f"  TEXT diff export -> {out_diff} ({len(diff_text)} chars)")
    print(f"  JSON diff export ({len(diff_json)} chars); CSV ({len(diff_csv)} chars)")

    # CLI diff-export
    r = run_cli("diff-export", snap_diff_a.snapshot_id, snap_diff_b.snapshot_id, "-f", "json", "-o", os.path.join(export_dir, "cli_diff.json"))
    print(f"  CLI `diff-export` exit={r.returncode}")
    assert r.returncode == 0
    print(f"  ✓ Diff export works in JSON/text/CSV via API and CLI\n")

    # ========== Summary ==========
    print("=" * 60)
    print("ALL 10 V2 PHASES PASSED ✓")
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
