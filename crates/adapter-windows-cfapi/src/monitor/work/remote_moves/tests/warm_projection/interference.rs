use super::super::super::MoveRoute;
use super::*;

#[test]
fn durable_anchor_same_revision_repeated_legs_rotate_occurrence_without_rewriting_history() {
    let (root, mut work, initial, snapshot, fingerprint) = super::recovery::fixture();
    work.enqueue_remote_file_moves(&initial, &snapshot).unwrap();
    work.drain_remote_namespace().unwrap();
    std::fs::create_dir(root.root_path.join("other")).unwrap();
    let physical = PhysicalSourceProof::capture(&root.root_path, "destination/B")
        .unwrap()
        .unwrap()
        .physical_identity;
    let mut frozen = None;
    for (source, target) in [
        ("destination/B", "other/A"),
        ("other/A", "destination/B"),
        ("destination/B", "other/A"),
    ] {
        let (plan, mut snapshot) = plan(&work, source, target, "R2");
        snapshot.remote[0].size_bytes = Some(8193);
        snapshot.remote[0].content_fingerprint = Some(fingerprint.clone());
        let key = work
            .enqueue_remote_file_moves(&plan, &snapshot)
            .unwrap()
            .remove(0);
        assert!(
            work.enqueue_remote_file_moves(&plan, &snapshot)
                .unwrap()
                .is_empty()
        );
        work.drain_remote_namespace().unwrap();
        if frozen.is_none() {
            let db = rusqlite::Connection::open_with_flags(
                work.store.path(),
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .unwrap();
            let state: (String, String) = db
                .query_row(
                    "SELECT payload,progress FROM sync_work WHERE scope=?1 AND key=?2",
                    rusqlite::params![REMOTE_NAMESPACE_SCOPE, key],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .unwrap();
            frozen = Some((key, state));
        }
        let current = PhysicalSourceProof::capture(&root.root_path, target)
            .unwrap()
            .unwrap();
        assert_eq!(current.physical_identity, physical);
        assert_eq!(current.on_disk_data_size, 8193);
        assert_eq!(current.revision.as_deref(), Some("R2"));
        work = super::super::recovery::reopen(work);
        let (key, expected) = frozen.as_ref().unwrap();
        let db = rusqlite::Connection::open_with_flags(
            work.store.path(),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let actual: (String, String) = db
            .query_row(
                "SELECT payload,progress FROM sync_work WHERE scope=?1 AND key=?2",
                rusqlite::params![REMOTE_NAMESPACE_SCOPE, key],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(
            &actual, expected,
            "accepted immutable occurrence/checkpoint must remain unchanged"
        );
    }
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().completed,
        4
    );
}

#[test]
fn malformed_anchor_cannot_occupy_the_final_file_slot() {
    let (root, work, plan, snapshot, _) = super::recovery::fixture();
    work.enqueue_remote_file_moves(&plan, &snapshot).unwrap();
    let mut row = work.store.work(REMOTE_NAMESPACE_SCOPE).unwrap().remove(0);
    let mut job: FileMove = serde_json::from_value(row.payload.clone()).unwrap();
    let MoveRoute::Anchored { path, .. } = &job.route else {
        panic!("expected anchor")
    };
    let path = path.clone();
    job.target.path = path.clone();
    job.target_placement.path = path.clone();
    let NamespaceEffectKind::MoveFile { target_path, .. } = &mut job.effect.kind else {
        unreachable!()
    };
    *target_path = path.clone();
    let mut payload = serde_json::to_value(job).unwrap();
    payload["operation"] = "Move".into();
    payload["prerequisites"] = row.payload["prerequisites"].clone();
    row.payload = payload;
    assert!(super::super::super::validate_payload(&row).is_err());
    work.store.enqueue(REMOTE_NAMESPACE_SCOPE, &[row]).unwrap();
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
        1
    );
    assert!(!root.root_path.join(path).exists());
    assert!(root.root_path.join("cold").exists());
}

#[test]
fn durable_anchor_preserves_changed_source_target_origin_and_new_children() {
    for change in [
        "source-bytes",
        "source-replaced",
        "target-collision",
        "origin-moved",
        "origin-replaced",
        "origin-child",
        "target-edit",
        "source-reappeared",
        "deleted-origin-reappeared",
    ] {
        let (root, work, plan, snapshot, _) = super::recovery::fixture();
        work.enqueue_remote_file_moves(&plan, &snapshot).unwrap();
        let source = root.root_path.join("cold");
        let target = root.root_path.join("destination/B");
        if change.starts_with("origin-") {
            let anchor = super::recovery::stop_at(&work, 3);
            if change == "origin-child" {
                std::fs::write(
                    root.root_path.join(&anchor).join("user-child"),
                    b"user data",
                )
                .unwrap();
            } else {
                std::fs::rename(
                    root.root_path.join(&anchor),
                    root.root_path.join("moved-origin"),
                )
                .unwrap();
                if change == "origin-replaced" {
                    std::fs::create_dir(root.root_path.join(&anchor)).unwrap();
                }
            }
        } else if change == "target-edit" || change == "source-reappeared" {
            super::recovery::stop_at(&work, 6);
            if change == "target-edit" {
                std::fs::write(&target, vec![0x77; 8193]).unwrap();
                crate::cfapi::cf_set_in_sync_metadata_only(&target).unwrap();
            } else {
                std::fs::write(&source, b"new local source").unwrap();
            }
        } else if change == "deleted-origin-reappeared" {
            let anchor = super::recovery::stop_at(&work, 10);
            std::fs::create_dir(root.root_path.join(anchor)).unwrap();
        } else if change == "source-bytes" {
            std::fs::write(&source, vec![0x77; 8193]).unwrap();
            crate::cfapi::cf_set_in_sync_metadata_only(&source).unwrap();
        } else if change == "source-replaced" {
            std::fs::rename(&source, root.root_path.join("user-original")).unwrap();
            create_clean_provider_placeholder(
                &root.root_path,
                work.provider,
                "cold",
                "replacement-R2",
                "other",
                8193,
            );
        } else {
            std::fs::write(&target, b"collision sentinel").unwrap();
        }
        let work = super::super::recovery::reopen(work);
        let (_connection, calls) =
            crate::monitor::work::remote_namespace::tests::warm_files::connect_counting(
                &root.root_path,
                work.provider,
            );
        work.drain_remote_namespace().unwrap();
        assert_eq!(
            work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
            1,
            "change={change}: {:?}",
            work.store.conflict_details(REMOTE_NAMESPACE_SCOPE).unwrap()
        );
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        if change == "source-replaced" {
            assert_eq!(
                PhysicalSourceProof::capture(&root.root_path, "cold")
                    .unwrap()
                    .unwrap()
                    .on_disk_data_size,
                0
            );
            assert!(root.root_path.join("user-original").exists());
        } else if change == "target-edit" {
            assert_eq!(std::fs::read(&target).unwrap(), vec![0x77; 8193]);
        } else if change == "source-reappeared" {
            assert_eq!(std::fs::read(&source).unwrap(), b"new local source");
        } else if change == "target-collision" {
            assert_eq!(std::fs::read(&target).unwrap(), b"collision sentinel");
        } else if change == "source-bytes" {
            assert_eq!(std::fs::read(&source).unwrap(), vec![0x77; 8193]);
        }
        assert!(
            work.store
                .path_observations::<PriorPath>(BASELINE_SCOPE)
                .unwrap()
                .contains_key("cold")
        );
    }
}

#[test]
fn durable_anchor_fetch_and_sharing_retries_do_not_need_another_snapshot() {
    use std::os::windows::fs::OpenOptionsExt;
    use windows_sys::Win32::Storage::FileSystem::*;
    let (root, work, plan, snapshot, _) = super::recovery::fixture();
    let original = PhysicalSourceProof::capture(&root.root_path, "cold")
        .unwrap()
        .unwrap();
    work.enqueue_remote_file_moves(&plan, &snapshot).unwrap();
    let registry = crate::namespace_fetches::NamespaceFetches::for_root(&root.root_path);
    let queued = registry.admit(original.physical_identity.1).unwrap();
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().pending,
        1
    );
    drop(queued);
    super::super::make_retry_due(&work);
    let reader = std::fs::OpenOptions::new()
        .access_mode(FILE_READ_DATA)
        .share_mode(FILE_SHARE_READ)
        .open(root.root_path.join("cold"))
        .unwrap();
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().pending,
        1
    );
    drop(reader);
    super::super::make_retry_due(&work);
    let writer = std::fs::OpenOptions::new()
        .access_mode(FILE_WRITE_DATA)
        .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(root.root_path.join("destination"))
        .unwrap();
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().pending,
        1
    );
    drop(writer);
    super::super::make_retry_due(&work);
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().completed,
        1,
        "{:?}",
        work.store.conflict_details(REMOTE_NAMESPACE_SCOPE).unwrap()
    );
    assert_eq!(
        PhysicalSourceProof::capture(&root.root_path, "destination/B")
            .unwrap()
            .unwrap()
            .physical_identity,
        original.physical_identity
    );
}

#[test]
fn durable_anchor_recovery_keeps_independent_observation_after_physical_effects() {
    let (root, work, plan, snapshot, _) = super::recovery::fixture();
    work.enqueue_remote_file_moves(&plan, &snapshot).unwrap();
    super::recovery::stop_at(&work, 10);
    let independent = PriorPath {
        is_dir: false,
        object_id: Some("independent-object".into()),
        revision: Some("newer-revision".into()),
    };
    work.store
        .observe_paths(
            BASELINE_SCOPE,
            &[("destination/B".to_owned(), independent.clone())],
            &[],
        )
        .unwrap();
    let work = super::super::recovery::reopen(work);
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
        1
    );
    assert_eq!(
        work.store
            .path_observations::<PriorPath>(BASELINE_SCOPE)
            .unwrap()
            .get("destination/B"),
        Some(&independent)
    );
    assert_eq!(
        std::fs::read(root.root_path.join("destination/B")).unwrap(),
        vec![0x5a; 8193]
    );
}
