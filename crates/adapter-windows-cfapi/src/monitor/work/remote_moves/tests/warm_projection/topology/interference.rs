use super::*;
use crate::cfapi_safe_wrap::namespace_handles::{NamespacePathGuard, ParentTransition};
use std::os::windows::fs::OpenOptionsExt;
use windows_sys::Win32::Storage::FileSystem::*;

#[test]
fn ancestor_and_root_fetch_reader_and_restore_writer_retry_without_a_snapshot() {
    for (source, target) in [("d/sub/A", "d/A"), ("d/A", "A")] {
        let (root, work, plan, snapshot) = fixture(source, target);
        let id = plan.effects[0].source.physical_identity;
        let (_connection, calls) =
            crate::monitor::work::remote_namespace::tests::warm_files::connect_counting(
                &root.root_path,
                work.provider,
            );
        work.enqueue_remote_file_moves(&plan, &snapshot).unwrap();
        let fetches = crate::namespace_fetches::NamespaceFetches::for_root(&root.root_path);
        let queued = fetches.admit(id.1).unwrap();
        work.drain_remote_namespace().unwrap();
        assert_eq!(
            work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().pending,
            1
        );
        assert!(root.root_path.join(source).exists());
        drop(queued);
        super::super::super::make_retry_due(&work);
        let reader = std::fs::OpenOptions::new()
            .access_mode(FILE_READ_DATA)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
            .open(root.root_path.join(source))
            .unwrap();
        work.drain_remote_namespace().unwrap();
        assert_eq!(
            work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().pending,
            1
        );
        drop(reader);
        super::super::super::make_retry_due(&work);
        let writer = Arc::new(Mutex::new(None));
        let retained = writer.clone();
        let b = target.rsplit_once('/').map_or_else(
            || root.root_path.clone(),
            |(parent, _)| root.root_path.join(parent),
        );
        NamespacePathGuard::parent_transition_once(
            &root.root_path,
            ParentTransition::BeforeStrong,
            move || {
                *retained.lock().unwrap() = Some(
                    std::fs::OpenOptions::new()
                        .access_mode(FILE_READ_ATTRIBUTES | FILE_WRITE_ATTRIBUTES | FILE_WRITE_DATA)
                        .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
                        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
                        .open(b)
                        .unwrap(),
                );
            },
        );
        work.drain_remote_namespace().unwrap();
        assert_eq!(
            work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().pending,
            1
        );
        assert!(!root.root_path.join(source).exists());
        assert!(root.root_path.join(target).exists());
        let row = work.store.work(REMOTE_NAMESPACE_SCOPE).unwrap().remove(0);
        let anchor = row.payload["route"]["Anchored"]["path"].as_str().unwrap();
        assert!(
            root.root_path.join(anchor).exists(),
            "failed strong restoration must not unlink the origin"
        );
        drop(writer.lock().unwrap().take());
        super::super::super::make_retry_due(&work);
        work.drain_remote_namespace().unwrap();
        assert_eq!(
            work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().completed,
            1,
            "{:?}",
            work.store.conflict_details(REMOTE_NAMESPACE_SCOPE).unwrap()
        );
        assert!(!root.root_path.join(anchor).exists());
        assert_eq!(
            PhysicalSourceProof::capture(&root.root_path, target)
                .unwrap()
                .unwrap()
                .physical_identity,
            id
        );
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    }
}
#[test]
fn ancestor_and_root_publication_preserve_independent_target_observations() {
    for (source, target) in [("d/sub/A", "d/A"), ("d/A", "A")] {
        let (root, work, plan, snapshot) = fixture(source, target);
        work.enqueue_remote_file_moves(&plan, &snapshot).unwrap();
        let control = WorkStore::open(work.store.path()).unwrap();
        let target_path = target.to_owned();
        let newer = PriorPath {
            is_dir: false,
            object_id: Some("newer-independent-object".into()),
            revision: Some("R3".into()),
        };
        let replacement = newer.clone();
        NamespacePathGuard::parent_transition_once(
            &root.root_path,
            ParentTransition::BeforeStrong,
            move || {
                control
                    .observe_paths(BASELINE_SCOPE, &[(target_path, replacement)], &[])
                    .unwrap()
            },
        );
        work.drain_remote_namespace().unwrap();
        assert_eq!(
            work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
            1
        );
        assert_eq!(work.prior().get(target), Some(&newer));
        assert_eq!(
            work.store
                .path_observations::<PriorPath>(BASELINE_SCOPE)
                .unwrap()
                .get(target),
            Some(&newer)
        );
        assert!(work.prior().contains_key(source));
        let mut monitor = SyncRootMonitor::from_store(
            "topology-cas-preserve",
            root.root_path.clone(),
            work.provider,
            Arc::new(crate::runtime::DemoUploader),
            work.store.clone(),
        )
        .unwrap();
        monitor.prepare_startup().unwrap();
        monitor.try_walk().unwrap();
        assert_eq!(
            work.store
                .path_observations::<PriorPath>(BASELINE_SCOPE)
                .unwrap()
                .get(target),
            Some(&newer)
        );
    }
}

#[test]
fn ancestor_and_root_same_revision_legs_preserve_inode_and_completed_history() {
    for (from, to) in [("d/sub/A", "d/A"), ("d/A", "A")] {
        let (root, mut work, initial, snapshot) = fixture(from, to);
        let fingerprint = snapshot.remote[0].content_fingerprint.clone().unwrap();
        let physical = initial.effects[0].source.physical_identity;
        let (_connection, calls) =
            crate::monitor::work::remote_namespace::tests::warm_files::connect_counting(
                &root.root_path,
                work.provider,
            );
        work.enqueue_remote_file_moves(&initial, &snapshot).unwrap();
        work.drain_remote_namespace().unwrap();
        assert_eq!(
            PhysicalSourceProof::capture(&root.root_path, to)
                .unwrap()
                .unwrap()
                .physical_identity,
            physical
        );
        let mut frozen = None;
        for (source, target) in [(to, from), (from, to), (to, from)] {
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
            work = super::super::super::recovery::reopen(work);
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
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    }
}
