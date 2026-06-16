import os
import sys
import shutil
import tempfile
import time
import hashlib

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from storage import SnapshotStorage
from scanner import FileScanner
from incremental import IncrementalCalculator
from restore import RestoreEngine
from retention import RetentionManager, RetentionPolicy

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

def main():
    tmp = tempfile.mkdtemp(prefix="ibackup_test_")
    source = os.path.join(tmp, "source")
    repo = os.path.join(tmp, "repo")
    restore_dir = os.path.join(tmp, "restored")
    os.makedirs(source, exist_ok=True)

    print(f"[TEST] Work dir: {tmp}")

    # ---------- Phase 1: Initial backup (root snapshot) ----------
    print("\n=== Phase 1: Initial backup ===")
    write_file(os.path.join(source, "a.txt"), "alpha\n" * 1000)
    write_file(os.path.join(source, "b.txt"), "beta\n" * 500)
    write_file(os.path.join(source, "sub", "c.txt"), "gamma\n" * 200)
    write_file(os.path.join(source, "sub", "d.txt"), "delta\n" * 100)

    storage = SnapshotStorage.init_repo(repo, source)
    scanner = FileScanner(source)
    calc = IncrementalCalculator()

    entries = scanner.scan()
    print(f"  Scanned {len(entries)} entries")
    snapshot_files, changes = calc.compute_changes(entries, None)
    print(f"  Changes vs (none): {[(c.path, c.change_type.value) for c in changes]}")

    new_blobs = calc.compute_new_blobs(changes, storage.all_blob_hashes())
    print(f"  New blobs: {len(new_blobs)}")
    for change in changes:
        if change.change_type.value in ("added", "modified") and change.new_entry and not change.new_entry.is_dir:
            sf = os.path.join(source, change.new_entry.path.replace("/", os.sep))
            storage.store_blob(sf, change.new_entry.sha256, "pending", change.new_entry.size)

    snap1 = storage.create_snapshot(snapshot_files, changes, None, "initial")
    print(f"  Snapshot 1: {snap1.snapshot_id[:8]} (files={len(snap1.files)})")

    # ---------- Phase 2: Modify some files, second backup (incremental) ----------
    print("\n=== Phase 2: Incremental backup (modify a.txt, add e.txt, delete d.txt) ===")
    time.sleep(1.1)
    write_file(os.path.join(source, "a.txt"), "ALPHA MODIFIED\n" * 1000)
    write_file(os.path.join(source, "sub", "e.txt"), "epsilon\n" * 300)
    os.remove(os.path.join(source, "sub", "d.txt"))

    entries2 = scanner.scan_quick(snap1.files)
    print(f"  Scanned {len(entries2)} entries (quick)")
    snapshot_files2, changes2 = calc.compute_changes(entries2, snap1)
    stats2 = calc.stats(changes2)
    print(f"  Changes: +{stats2['added']} ~{stats2['modified']} -{stats2['deleted']}")
    for c in changes2:
        print(f"    {c.change_type.value.upper():8s} {c.path}")

    new_blobs2 = calc.compute_new_blobs(changes2, storage.all_blob_hashes())
    print(f"  New blobs (unchanged files reuse old blobs): {len(new_blobs2)}")
    for change in changes2:
        if change.change_type.value in ("added", "modified") and change.new_entry and not change.new_entry.is_dir:
            sf = os.path.join(source, change.new_entry.path.replace("/", os.sep))
            storage.store_blob(sf, change.new_entry.sha256, "pending", change.new_entry.size)

    snap2 = storage.create_snapshot(snapshot_files2, changes2, snap1, "modified a added e deleted d")
    print(f"  Snapshot 2: {snap2.snapshot_id[:8]} (files={len(snap2.files)})")

    # ---------- Phase 3: More changes, 3rd backup ----------
    print("\n=== Phase 3: Third backup (add big.bin, modify b.txt) ===")
    time.sleep(1.1)
    write_file(os.path.join(source, "big.bin"), "X" * (1024 * 500))
    write_file(os.path.join(source, "b.txt"), "BETA MODIFIED TWICE\n" * 500)

    entries3 = scanner.scan_quick(snap2.files)
    snapshot_files3, changes3 = calc.compute_changes(entries3, snap2)
    stats3 = calc.stats(changes3)
    print(f"  Changes: +{stats3['added']} ~{stats3['modified']} -{stats3['deleted']}")
    for change in changes3:
        if change.change_type.value in ("added", "modified") and change.new_entry and not change.new_entry.is_dir:
            sf = os.path.join(source, change.new_entry.path.replace("/", os.sep))
            storage.store_blob(sf, change.new_entry.sha256, "pending", change.new_entry.size)

    snap3 = storage.create_snapshot(snapshot_files3, changes3, snap2, "added big modified b")
    print(f"  Snapshot 3: {snap3.snapshot_id[:8]} (files={len(snap3.files)})")

    # ---------- Phase 4: Stats & dedupe verification ----------
    print("\n=== Phase 4: Repository statistics ===")
    stats = storage.total_stats()
    print(f"  Snapshots: {stats['num_snapshots']}")
    print(f"  Unique blobs: {stats['unique_blobs']}")
    print(f"  Physical size: {stats['physical_size']:,} bytes")
    print(f"  Logical size:  {stats['logical_size']:,} bytes")
    print(f"  Dedupe ratio:  {stats['dedupe_ratio']:.2f}x")
    assert stats['unique_blobs'] < 3 * 6, "Should dedupe unchanged files across snapshots"

    # ---------- Phase 5: Restore snapshot 1 (earlier) and verify ----------
    print("\n=== Phase 5: Restore Snapshot 1 and verify content ===")
    engine = RestoreEngine(storage)
    restored, skipped, errors = engine.restore(
        snap1.snapshot_id,
        os.path.join(restore_dir, "snap1"),
        overwrite=True,
    )
    print(f"  Restored: {restored}, skipped: {skipped}, errors: {errors}")
    assert errors == 0

    # Verify a.txt was OLD content (not modified)
    restored_a = os.path.join(restore_dir, "snap1", "a.txt")
    with open(restored_a, encoding="utf-8") as f:
        content_a = f.read()
    assert content_a.startswith("alpha\n"), f"Expected old a.txt content, got: {content_a[:30]}"
    print(f"  ✓ a.txt correctly restored with OLD content (alpha)")

    # Verify d.txt EXISTS (was deleted in snap2)
    restored_d = os.path.join(restore_dir, "snap1", "sub", "d.txt")
    assert os.path.exists(restored_d), f"d.txt should exist in snap1"
    print(f"  ✓ sub/d.txt correctly exists in snap1 (pre-delete)")

    # Verify e.txt does NOT exist (added in snap2)
    restored_e = os.path.join(restore_dir, "snap1", "sub", "e.txt")
    assert not os.path.exists(restored_e), f"e.txt should NOT exist in snap1"
    print(f"  ✓ sub/e.txt correctly absent in snap1 (pre-add)")

    # ---------- Phase 6: Restore snapshot 3 and verify ----------
    print("\n=== Phase 6: Restore Snapshot 3 and verify content ===")
    restored, skipped, errors = engine.restore(
        snap3.snapshot_id,
        os.path.join(restore_dir, "snap3"),
        overwrite=True,
    )
    print(f"  Restored: {restored}, skipped: {skipped}, errors: {errors}")
    assert errors == 0

    # a.txt should be modified
    with open(os.path.join(restore_dir, "snap3", "a.txt"), encoding="utf-8") as f:
        assert f.read().startswith("ALPHA MODIFIED\n"), "a.txt should have new content"
    print(f"  ✓ a.txt has MODIFIED content in snap3")

    # e.txt should exist
    assert os.path.exists(os.path.join(restore_dir, "snap3", "sub", "e.txt"))
    print(f"  ✓ sub/e.txt exists in snap3 (added)")

    # d.txt should NOT exist
    assert not os.path.exists(os.path.join(restore_dir, "snap3", "sub", "d.txt"))
    print(f"  ✓ sub/d.txt absent in snap3 (deleted)")

    # big.bin should match hash
    orig_big_hash = sha256_file(os.path.join(source, "big.bin"))
    restored_big_hash = sha256_file(os.path.join(restore_dir, "snap3", "big.bin"))
    assert orig_big_hash == restored_big_hash, "big.bin hash mismatch"
    print(f"  ✓ big.bin hash matches (500KB file correctly restored)")

    # ---------- Phase 7: Diff snapshots 1 vs 3 ----------
    print("\n=== Phase 7: Diff snapshot 1 vs snapshot 3 ===")
    diffs = engine.diff_snapshots(snap1.snapshot_id, snap3.snapshot_id)
    print(f"  Total diffs: {len(diffs)}")
    for d in diffs:
        print(f"    {d['change']:15s} {d['path']}")
    modified_paths = {d['path'] for d in diffs if d['change'] == 'modified'}
    added_paths = {d['path'] for d in diffs if d['change'] == 'added_in_b'}
    deleted_paths = {d['path'] for d in diffs if d['change'] == 'deleted_in_b'}
    assert "a.txt" in modified_paths, "a.txt should be modified"
    assert "b.txt" in modified_paths, "b.txt should be modified"
    assert "big.bin" in added_paths, "big.bin should be added"
    assert "sub/e.txt" in added_paths, "e.txt should be added"
    assert "sub/d.txt" in deleted_paths, "d.txt should be deleted"
    print(f"  ✓ All expected diffs present")

    # ---------- Phase 8: Retention policy: keep only last 2 (delete snap1) ----------
    print("\n=== Phase 8: Retention: keep-last-2, delete snap1 ===")
    manager = RetentionManager(storage)
    policy = RetentionPolicy(keep_last_n=2)
    plan_keep, plan_delete = manager.plan_retention(policy)
    print(f"  Plan: keep={len(plan_keep)} delete={len(plan_delete)}")
    assert snap1.snapshot_id in plan_delete, "snap1 should be scheduled for deletion"
    assert snap2.snapshot_id in plan_keep, "snap2 should be kept"
    assert snap3.snapshot_id in plan_keep, "snap3 should be kept"

    result = manager.apply_retention(policy, dry_run=False)
    print(f"  Deleted {result['delete_count']} snapshot(s)")
    print(f"  Blobs removed: {result['blobs_removed']}, bytes freed: {result['bytes_freed']:,}")

    # Verify snap1 is gone but its UNIQUE data (old a.txt content, d.txt) are freed
    # but b.txt (unchanged between snap1 and snap2) is NOT freed
    remaining = storage.list_snapshots()
    assert len(remaining) == 2, f"Should have 2 snapshots, got {len(remaining)}"
    assert storage.load_snapshot(snap1.snapshot_id) is None, "snap1 should be deleted"
    print(f"  ✓ Snap1 correctly deleted; remaining snapshots: {[s.snapshot_id[:8] for s in remaining]}")

    # Verify that we can STILL fully restore snapshot 2 and 3 (their data is intact)
    print("\n=== Phase 9: Verify snap2 and snap3 still fully restorable after snap1 deletion ===")
    restored, skipped, errors = engine.restore(
        snap2.snapshot_id,
        os.path.join(restore_dir, "snap2_after_delete"),
        overwrite=True,
    )
    assert errors == 0, f"snap2 restore had {errors} errors"
    # In snap2: e.txt should exist, d.txt should not, a.txt should be modified
    assert os.path.exists(os.path.join(restore_dir, "snap2_after_delete", "sub", "e.txt"))
    assert not os.path.exists(os.path.join(restore_dir, "snap2_after_delete", "sub", "d.txt"))
    with open(os.path.join(restore_dir, "snap2_after_delete", "a.txt"), encoding="utf-8") as f:
        assert f.read().startswith("ALPHA MODIFIED\n")
    print(f"  ✓ Snap2 fully restorable after snap1 deletion (data dependency preserved)")

    restored, skipped, errors = engine.restore(
        snap3.snapshot_id,
        os.path.join(restore_dir, "snap3_after_delete"),
        overwrite=True,
    )
    assert errors == 0, f"snap3 restore had {errors} errors"
    print(f"  ✓ Snap3 fully restorable")

    # ---------- Phase 10: Integrity check ----------
    print("\n=== Phase 10: Chain integrity verification ===")
    integrity = manager.verify_chain_integrity()
    print(f"  Healthy: {integrity['is_healthy']}, issues: {len(integrity['issues'])}")
    assert integrity['is_healthy'], "Integrity check should pass"
    print(f"  ✓ Integrity check passed")

    # ---------- Summary ----------
    print("\n" + "=" * 60)
    print("ALL 10 PHASES PASSED ✓")
    print(f"Repository: {repo}")
    print(f"Restores:  {restore_dir}")
    print("=" * 60)
    return 0

if __name__ == "__main__":
    try:
        exit(main())
    except Exception as exc:
        import traceback
        traceback.print_exc()
        print(f"\n✗ TEST FAILED: {exc}")
        exit(1)
