use super::relocation::{DELETED_RECONCILIATION_QUERY, FAULTS};
use super::*;
fn fixture() -> (tempfile::TempDir, Inventory, PathBuf, PathBuf) {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("downloads");
    let ordinary = temp.path().join("ordinary");
    std::fs::create_dir(&source).unwrap();
    std::fs::create_dir(&ordinary).unwrap();
    let inventory = Inventory::open(&temp.path().join("state")).unwrap();
    let path = source.join("job");
    // These cases exercise the post-upgrade automatic retirement path. The
    // legacy cohort remains covered separately and must stay fenced.
    inventory
        .allocate_for_delivery(91, &source, &path, true, false)
        .unwrap();
    std::fs::write(path.join("media.mkv"), b"PAR_FAILURE retained input").unwrap();
    (temp, inventory, path, ordinary.join("job"))
}
#[test]
fn unsupported_publication_copies_zero_payload_and_repeated_review_is_one_claim() {
    for code in [libc::EINVAL, libc::ENOSYS, libc::EOPNOTSUPP] {
        let (temp, inventory, source, target) = fixture();
        FAULTS.with(|f| f.borrow_mut().insert("before_move", code));
        assert!(inventory.relocate(91, &target).is_err());
        assert!(source.join("media.mkv").exists());
        assert!(!target.exists());
        for _ in 0..3 {
            assert!(inventory.relocate(91, &target).is_err());
        }
        let count: i64 = inventory
            .db
            .lock()
            .unwrap()
            .query_row(
                "SELECT count(*) FROM operations WHERE json_extract(data,'$.kind')='relocate'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(count, 1);
        drop(inventory);
        let reopened = Inventory::open(&temp.path().join("state")).unwrap();
        reopened.reconcile_startup(&[91]).unwrap();
        assert!(reopened.relocate(91, &target).is_err());
        assert!(source.exists());
        assert_eq!(
            std::fs::read_dir(target.parent().unwrap()).unwrap().count(),
            0
        );
    }
}
#[test]
fn unsupported_flagged_rename_publishes_without_a_registry_or_feature_gate() {
    let (_temp, inventory, source, target) = fixture();
    fs::RENAME_FAILURE.with(|f| f.set(Some(libc::EINVAL)));
    let result = inventory.relocate(91, &target).unwrap();
    assert_eq!(result.published_path, target);
    assert_eq!(
        std::fs::read(target.join("media.mkv")).unwrap(),
        b"PAR_FAILURE retained input"
    );
    assert!(!source.exists(), "verified duplicate source is retired");
    let repeated = inventory.relocate(91, &target).unwrap();
    assert_eq!(result.operation_id, repeated.operation_id);
    assert_eq!(result.generation, repeated.generation);
}

#[test]
fn hardlink_fallback_retires_nested_source_with_private_target_directories() {
    let temp = tempfile::tempdir().unwrap();
    let source_root = temp.path().join("downloads");
    let target_root = temp.path().join("ordinary");
    std::fs::create_dir(&source_root).unwrap();
    std::fs::create_dir(&target_root).unwrap();
    let inventory = Inventory::open(&temp.path().join("state")).unwrap();
    let source = source_root.join("job");
    inventory
        .allocate_for_delivery(93, &source_root, &source, true, false)
        .unwrap();
    std::fs::create_dir(source.join("Season 1")).unwrap();
    std::fs::write(source.join("Season 1/episode.mkv"), b"nested payload").unwrap();
    inventory
        .finish(93, &source, &source_root, "active")
        .unwrap();

    fs::RENAME_FAILURE.with(|f| f.set(Some(libc::EINVAL)));
    let target = target_root.join("job");
    inventory.relocate(93, &target).unwrap();
    assert_eq!(
        std::fs::read(target.join("Season 1/episode.mkv")).unwrap(),
        b"nested payload"
    );
    assert!(!source.exists());
}

#[test]
fn restart_refreshes_hardlink_identity_after_source_unlink() {
    let (temp, inventory, source, target) = fixture();
    fs::RENAME_FAILURE.with(|f| f.set(Some(libc::EINVAL)));
    super::relocation::FAIL_SOURCE_UNLINK_REFRESH.with(|fail| fail.set(true));
    let relocation = inventory.relocate(91, &target).unwrap();
    assert!(
        !source.exists(),
        "source unlink completed before injected crash"
    );
    assert_eq!(
        inventory.operation(&relocation.operation_id).unwrap().state,
        "succeeded"
    );
    drop(inventory);

    let reopened = Inventory::open(&temp.path().join("state")).unwrap();
    // This injected I/O failure is a durable scheduled retry, not an actual
    // process kill. Restart must preserve its deadline; advance it explicitly.
    let mut operation = reopened.operation(&relocation.operation_id).unwrap();
    let mut movement: serde_json::Value = serde_json::from_str(&operation.request).unwrap();
    assert!(movement["cleanup"]["next_retry"].as_i64().unwrap() > now());
    movement["cleanup"]["next_retry"] = 0.into();
    operation.request = serde_json::to_string(&movement).unwrap();
    save_operation(&reopened.db.lock().unwrap(), &operation).unwrap();
    reopened.reconcile_relocations().unwrap();
    let artifact = reopened.for_job(91).unwrap().unwrap();
    let observed = fs::manifest(&fs::open_dir(&target).unwrap(), 100_000).unwrap();
    assert_eq!(artifact.files, observed);
    let operation = reopened.operation(&relocation.operation_id).unwrap();
    let movement: serde_json::Value = serde_json::from_str(&operation.request).unwrap();
    assert_eq!(movement["cleanup_done"], true);
}

#[test]
fn lost_commit_acknowledgement_reconciles_same_publication() {
    let (_temp, inventory, _source, target) = fixture();
    FAULTS.with(|f| f.borrow_mut().insert("registry_commit", libc::EIO));
    assert!(inventory.relocate(91, &target).is_err());
    assert!(target.join("media.mkv").exists());
    let operation = inventory
        .pending_relocations(&inventory.for_job(91).unwrap().unwrap().id)
        .unwrap()
        .remove(0);
    inventory
        .db
        .lock()
        .unwrap()
        .execute(
            "UPDATE operations SET data=json_set(data,'$.next_retry',0) WHERE id=?1",
            [&operation.id],
        )
        .unwrap();
    inventory.reconcile_relocations().unwrap();
    assert_eq!(
        inventory.relocate(91, &target).unwrap().published_path,
        target
    );
}

#[test]
fn deleted_move_source_stays_deleted_when_its_path_is_reused() {
    let (temp, inventory, source, target) = fixture();
    // Keep the old inode allocated so reuse of the pathname cannot disguise
    // the generation change on filesystems that recycle inodes immediately.
    let _old_directory = File::open(&source).unwrap();
    FAULTS.with(|f| f.borrow_mut().insert("before_move", libc::EINVAL));
    assert!(inventory.relocate(91, &target).is_err());
    let old = inventory
        .finish(91, &source, source.parent().unwrap(), "retained")
        .unwrap();
    let deletion = inventory
        .request_delete(&old.id, old.revision, "delete-failed-source", 0)
        .unwrap();
    assert_eq!(
        inventory.execute_delete(&deletion.id).unwrap().state,
        "succeeded"
    );
    let replacement = inventory
        .allocate(92, source.parent().unwrap(), &source)
        .unwrap();
    std::fs::write(source.join("replacement.mkv"), b"new generation").unwrap();
    drop(inventory);

    let reopened = Inventory::open(&temp.path().join("state")).unwrap();
    reopened.reconcile_startup(&[92]).unwrap();
    assert_eq!(reopened.get(&old.id).unwrap().state, "deleted");
    assert_eq!(
        serde_json::to_value(reopened.get(&replacement.id).unwrap()).unwrap(),
        serde_json::to_value(&replacement).unwrap()
    );
    assert_eq!(
        std::fs::read(source.join("replacement.mkv")).unwrap(),
        b"new generation"
    );
    assert!(reopened
        .release_review(&old.id, reopened.get(&old.id).unwrap().revision)
        .is_err());
}

#[test]
fn startup_fences_a_legacy_delete_without_generation_authority() {
    let (temp, inventory, source, target) = fixture();
    FAULTS.with(|f| f.borrow_mut().insert("before_move", libc::EINVAL));
    assert!(inventory.relocate(91, &target).is_err());
    let old = inventory
        .finish(91, &source, source.parent().unwrap(), "retained")
        .unwrap();
    let deletion = inventory
        .request_delete(&old.id, old.revision, "legacy-deletion", 0)
        .unwrap();
    let stale_move: Operation = {
        let db = inventory.db.lock().unwrap();
        let raw: String = db.query_row(
            "SELECT data FROM operations WHERE artifact=?1 AND json_extract(data,'$.kind')='relocate'",
            [&old.id], |r| r.get(0),
        ).unwrap();
        serde_json::from_str(&raw).unwrap()
    };
    inventory.execute_delete(&deletion.id).unwrap();
    // Reproduce a real legacy journal, including independently ordered dates.
    let mut legacy = inventory.operation(&deletion.id).unwrap();
    legacy.request = serde_json::to_string(&(&old.id, old.revision, 0u64, false)).unwrap();
    legacy.created_at = stale_move.created_at + 1;
    save_operation(&inventory.db.lock().unwrap(), &legacy).unwrap();
    // Persist exactly the inconsistent state produced by the old reconciler.
    let mut zombie = inventory.get(&old.id).unwrap();
    zombie.state = "retained".into();
    zombie.hold = Some("review: interrupted move".into());
    zombie.revision += 1;
    save_artifact(&inventory.db.lock().unwrap(), &zombie).unwrap();
    save_operation(&inventory.db.lock().unwrap(), &stale_move).unwrap();
    let replacement = inventory
        .allocate(92, source.parent().unwrap(), &source)
        .unwrap();
    std::fs::write(source.join("replacement.mkv"), b"keep me").unwrap();
    drop(inventory);

    let reopened = Inventory::open(&temp.path().join("state")).unwrap();
    reopened.reconcile_startup(&[92]).unwrap();
    let restored = reopened.get(&old.id).unwrap();
    assert_eq!(restored.state, "retained");
    assert!(restored.hold.is_some());
    assert_ne!(
        reopened.operation(&stale_move.id).unwrap().state,
        "succeeded",
        "a stale relocation cannot reauthorize legacy deletion"
    );
    assert_eq!(
        serde_json::to_value(reopened.get(&replacement.id).unwrap()).unwrap(),
        serde_json::to_value(&replacement).unwrap()
    );
    reopened.reconcile_startup(&[92]).unwrap();
    assert_eq!(
        serde_json::to_value(reopened.get(&old.id).unwrap()).unwrap(),
        serde_json::to_value(restored).unwrap(),
        "recovery is idempotent"
    );
    assert_eq!(
        std::fs::read(source.join("replacement.mkv")).unwrap(),
        b"keep me"
    );
}

#[test]
fn relocation_cannot_commit_after_source_authority_has_ended() {
    for state in ["deleted", "source_gone", "deleting", "delete_failed"] {
        let (_temp, inventory, _source, target) = fixture();
        FAULTS.with(|f| f.borrow_mut().insert("registry_commit", libc::EIO));
        assert!(inventory.relocate(91, &target).is_err());
        // Publication is valid, so only the source lifecycle check prevents
        // the old move from winning over a newer terminal/deletion transition.
        assert!(target.join("media.mkv").exists());
        let mut current = inventory.for_job(91).unwrap().unwrap();
        current.state = state.into();
        current.revision += 1;
        save_artifact(&inventory.db.lock().unwrap(), &current).unwrap();
        inventory.reconcile_relocations().unwrap();
        assert_eq!(
            serde_json::to_value(inventory.get(&current.id).unwrap()).unwrap(),
            serde_json::to_value(&current).unwrap(),
        );
        assert_eq!(
            std::fs::read(target.join("media.mkv")).unwrap(),
            b"PAR_FAILURE retained input"
        );
    }
}

#[test]
fn pending_deletion_survives_relocation_reconciliation_without_losing_authorization() {
    for cancel in [false, true] {
        let (_temp, inventory, source, target) = fixture();
        FAULTS.with(|f| f.borrow_mut().insert("before_move", libc::EINVAL));
        assert!(inventory.relocate(91, &target).is_err());
        let old = inventory
            .finish(91, &source, source.parent().unwrap(), "retained")
            .unwrap();
        let deletion = inventory
            .request_delete(&old.id, old.revision, "pending-delete", 0)
            .unwrap();
        inventory.reconcile_relocations().unwrap();
        assert_eq!(inventory.get(&old.id).unwrap().revision, old.revision);
        if cancel {
            inventory.cancel_delete(&deletion.id).unwrap();
            let pending = inventory.pending_relocations(&old.id).unwrap();
            for operation in pending {
                inventory
                    .db
                    .lock()
                    .unwrap()
                    .execute(
                        "UPDATE operations SET data=json_set(data,'$.next_retry',0) WHERE id=?1",
                        [&operation.id],
                    )
                    .unwrap();
            }
            inventory.reconcile_relocations().unwrap();
            assert_eq!(
                inventory.get(&old.id).unwrap().path,
                source,
                "cancelling deletion must not authorize a failed move or remove its source"
            );
            assert!(source.join("media.mkv").exists());
            assert!(!target.exists());
        } else {
            assert_eq!(
                inventory.execute_delete(&deletion.id).unwrap().state,
                "succeeded"
            );
            inventory.reconcile_relocations().unwrap();
            assert_eq!(inventory.get(&old.id).unwrap().state, "deleted");
        }
    }
}

#[test]
fn successful_delete_never_tombstones_a_recreated_artifact_id() {
    let (_temp, inventory, source, _target) = fixture();
    let old = inventory
        .finish(91, &source, source.parent().unwrap(), "retained")
        .unwrap();
    let op = inventory
        .request_delete(&old.id, old.revision, "old-generation", 0)
        .unwrap();
    inventory.execute_delete(&op.id).unwrap();
    let mut next = inventory
        .allocate(92, source.parent().unwrap(), &source)
        .unwrap();
    // Workspace/scratch IDs can be deterministic. Simulate their legitimate
    // recreation with a fresh generation, without rewriting the old journal.
    next.id = old.id.clone();
    next.job = None;
    next.state = "retained".into();
    inventory.sidecar(&next).unwrap();
    save_artifact(&inventory.db.lock().unwrap(), &next).unwrap();
    inventory
        .reconcile_deleted_artifacts_snapshot(None)
        .unwrap();
    assert_eq!(
        serde_json::to_value(inventory.get(&next.id).unwrap()).unwrap(),
        serde_json::to_value(&next).unwrap()
    );
    assert!(source.exists());
}

#[test]
fn pending_delete_cannot_cross_generations_and_legacy_success_cannot_repair_them() {
    let (_temp, inventory, source, _target) = fixture();
    let old = inventory
        .finish(91, &source, source.parent().unwrap(), "retained")
        .unwrap();
    let op = inventory
        .request_delete(&old.id, old.revision, "generation-check", 0)
        .unwrap();
    let mut changed = old.clone();
    changed.generation = "new-generation".into();
    save_artifact(&inventory.db.lock().unwrap(), &changed).unwrap();
    assert_eq!(inventory.execute_delete(&op.id).unwrap().state, "review");
    assert!(source.join("media.mkv").exists());
    let mut legacy = op;
    legacy.state = "succeeded".into();
    legacy.request = serde_json::to_string(&(&old.id, old.revision, 0u64, false)).unwrap();
    save_operation(&inventory.db.lock().unwrap(), &legacy).unwrap();
    inventory
        .reconcile_deleted_artifacts_snapshot(None)
        .unwrap();
    assert_eq!(
        inventory.get(&old.id).unwrap().generation,
        changed.generation
    );
    assert_eq!(inventory.get(&old.id).unwrap().state, "retained");
}

#[test]
fn abandoned_move_cannot_resurrect_and_a_new_move_uses_a_new_operation() {
    let (_tmp, db, _source, target) = fixture();
    FAULTS.with(|f| f.borrow_mut().insert("before_move", libc::EIO));
    assert!(db.relocate(91, &target).is_err());
    let op = db
        .pending_relocations(&db.for_job(91).unwrap().unwrap().id)
        .unwrap()
        .remove(0);
    let a = db.for_job(91).unwrap().unwrap();
    assert!(db
        .abandon_relocation(&op.id, a.revision + 1, &a.generation)
        .is_err());
    let a = db
        .abandon_relocation(&op.id, a.revision, &a.generation)
        .unwrap();
    assert!(a.hold.is_none());
    db.reconcile_startup(&[91]).unwrap();
    assert_eq!(db.operation(&op.id).unwrap().state, "cancelled");
    assert!(db.for_job(91).unwrap().unwrap().hold.is_none());
    let next = db.relocate(91, &target).unwrap();
    assert_ne!(next.operation_id, op.id);
    assert_eq!(
        std::fs::read(target.join("media.mkv")).unwrap(),
        b"PAR_FAILURE retained input"
    );
}

#[test]
fn a_relocation_in_review_is_abandoned_automatically_and_keeps_the_original() {
    let (_tmp, db, _source, target) = fixture();
    FAULTS.with(|f| f.borrow_mut().insert("before_move", libc::EINVAL));
    assert!(db.relocate(91, &target).is_err());
    let source = db.for_job(91).unwrap().unwrap();
    let op = db.pending_relocations(&source.id).unwrap().remove(0);
    assert_eq!(op.state, "review", "{:?}", op.error);
    let mut aged = db.get(&source.id).unwrap();
    aged.updated_at = now() - 2 * super::exits::HOLD_EXIT_SECONDS;
    save_artifact(&db.db.lock().unwrap(), &aged).unwrap();
    // Database-only at open: a relocation is never touched there.
    assert_eq!(db.exit_wedged_states(0, false).unwrap().abandoned, 0);
    let report = db
        .exit_wedged_states(super::exits::HOLD_EXIT_SECONDS, true)
        .unwrap();
    assert_eq!(report.abandoned, 1, "{report:?}");
    assert_eq!(db.operation(&op.id).unwrap().state, "cancelled");
    let after = db.for_job(91).unwrap().unwrap();
    assert!(after.hold.is_none());
    assert_eq!(
        std::fs::read(after.path.join("media.mkv")).unwrap(),
        b"PAR_FAILURE retained input",
        "the original stays where it was"
    );
    // Idempotent.
    assert_eq!(db.exit_wedged_states(0, true).unwrap().abandoned, 0);
}

/// nuc4, 2 rows: "published generation changed during source unlink". A
/// hard-link park whose source was already unlinked, and whose parked
/// publication is since gone (`source_gone`): there is nothing left to
/// refresh. The cleanup blocked before 0.9.1 is re-run on its timed exit
/// and closes with no operator action.
#[test]
fn a_hardlink_cleanup_blocked_on_a_vanished_publication_completes() {
    let (_temp, inventory, source, target) = fixture();
    fs::RENAME_FAILURE.with(|f| f.set(Some(libc::EINVAL)));
    super::relocation::FAIL_SOURCE_UNLINK_REFRESH.with(|fail| fail.set(true));
    let relocation = inventory.relocate(91, &target).unwrap();
    assert!(!source.exists());
    let mut published = inventory.for_job(91).unwrap().unwrap();
    published.state = "source_gone".into();
    save_artifact(&inventory.db.lock().unwrap(), &published).unwrap();
    let mut operation = inventory.operation(&relocation.operation_id).unwrap();
    let mut movement: serde_json::Value = serde_json::from_str(&operation.request).unwrap();
    assert_eq!(movement["cleanup_done"], false);
    movement["cleanup"]["state"] = "blocked".into();
    movement["cleanup"]["error"] = "published generation changed during source unlink".into();
    operation.request = serde_json::to_string(&movement).unwrap();
    save_operation(&inventory.db.lock().unwrap(), &operation).unwrap();

    inventory.exit_wedged_states(0, true).unwrap();
    inventory.reconcile_relocations().unwrap();
    let operation = inventory.operation(&relocation.operation_id).unwrap();
    let movement: serde_json::Value = serde_json::from_str(&operation.request).unwrap();
    assert_eq!(movement["cleanup_done"], true, "{}", movement["cleanup"]);
}

/// Startup runs this once per root under the database lock. Through the kind
/// index each deletion walked every relocation: 45 s a root on a live node.
#[test]
fn deletion_reconciliation_looks_up_journals_by_artifact() {
    let tmp = tempfile::tempdir().unwrap();
    let inventory = Inventory::open(tmp.path()).unwrap();
    let db = inventory.db.lock().unwrap();
    let plan = db
        .prepare(&format!(
            "EXPLAIN QUERY PLAN {DELETED_RECONCILIATION_QUERY}"
        ))
        .unwrap()
        .query_map([], |row| row.get::<_, String>(3))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    for journal in ["proof", "m"] {
        let lookup = format!("SEARCH {journal} USING INDEX operations_artifact (artifact=?)");
        assert!(plan.contains(&lookup), "{journal}: {plan:?}");
    }
}
