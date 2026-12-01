use super::super::super::recovery::reopen;
use super::super::recovery::stop_at;
use super::*;

#[test]
fn ancestor_and_root_moves_reopen_every_positive_receipt_without_echo() {
    for (source, target) in [("d/sub/A", "d/A"), ("d/A", "A")] {
        for step in [0, 2, 3, 4, 6, 7, 8, 10] {
            eprintln!("topology recovery {source}->{target} phase={step}: fixture");
            let (root, work, plan, snapshot) = fixture(source, target);
            let physical = plan.effects[0].source.physical_identity;
            work.enqueue_remote_file_moves(&plan, &snapshot).unwrap();
            let anchor = stop_at(&work, step);
            let mut work = reopen(work);
            if step % 2 == 0 {
                work.root =
                    std::path::PathBuf::from(root.root_path.to_string_lossy().to_uppercase());
            }
            let (_connection, calls) =
                crate::monitor::work::remote_namespace::tests::warm_files::connect_counting(
                    &root.root_path,
                    work.provider,
                );
            work.drain_remote_namespace().unwrap();
            assert_eq!(
                work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().completed,
                1,
                "{source}->{target} step={step}: {:?}",
                work.store.conflict_details(REMOTE_NAMESPACE_SCOPE).unwrap()
            );
            let proof = PhysicalSourceProof::capture(&root.root_path, target)
                .unwrap()
                .unwrap();
            assert_eq!(proof.physical_identity, physical);
            assert_eq!(proof.on_disk_data_size, 8193);
            assert!(proof.in_sync);
            assert_eq!(proof.identity_path, target);
            assert_eq!(proof.revision.as_deref(), Some("R2"));
            assert!(!root.root_path.join(source).exists());
            assert!(!root.root_path.join(anchor).exists());
            let mut monitor = SyncRootMonitor::from_store(
                "topology-positive-replay",
                root.root_path.clone(),
                work.provider,
                Arc::new(crate::runtime::DemoUploader),
                work.store.clone(),
            )
            .unwrap();
            monitor.prepare_startup().unwrap();
            monitor.try_walk().unwrap();
            assert!(work.store.work(LOCAL_SCOPE).unwrap().is_empty());
            assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        }
    }
}
#[test]
fn ancestor_and_root_moves_preserve_each_missing_positive_receipt_ambiguity() {
    for (source, target) in [("d/sub/A", "d/A"), ("d/A", "A")] {
        for step in [1, 5, 9] {
            eprintln!("topology recovery {source}->{target} phase={step}: fixture");
            let (root, work, plan, snapshot) = fixture(source, target);
            work.enqueue_remote_file_moves(&plan, &snapshot).unwrap();
            stop_at(&work, step);
            let work = reopen(work);
            work.drain_remote_namespace().unwrap();
            assert_eq!(
                work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
                1,
                "{source}->{target} step={step}"
            );
            // Ambiguity never authorizes a pathname DATA open: rename may
            // have cleared readiness while its old binding is still attached.
            let existing = if step == 1 { source } else { target };
            let proof = PhysicalSourceProof::capture(&root.root_path, existing)
                .unwrap()
                .unwrap();
            assert_eq!(
                proof.physical_identity,
                plan.effects[0].source.physical_identity
            );
            assert_eq!(proof.logical_size, 8193);
            assert!(proof.on_disk_data_size >= 8193);
            let metadata =
                crate::cfapi_safe_wrap::open_read_attributes_file(&root.root_path.join(existing))
                    .unwrap();
            assert!(crate::cfapi_safe_wrap::complete_on_disk_ranges(&metadata, 8193).unwrap());
            assert!(
                work.store
                    .path_observations::<PriorPath>(BASELINE_SCOPE)
                    .unwrap()
                    .contains_key(source)
            );
        }
    }
}

#[test]
fn ancestor_and_root_recovery_preserve_moved_replaced_and_nonempty_origins() {
    for (source, target) in [("d/sub/A", "d/A"), ("d/A", "A")] {
        for mode in ["moved", "replacement", "child", "parent-case"] {
            let (root, work, plan, snapshot) = fixture(source, target);
            work.enqueue_remote_file_moves(&plan, &snapshot).unwrap();
            let anchor = stop_at(&work, 3);
            let sentinel = match mode {
                "moved" => {
                    std::fs::rename(
                        root.root_path.join(&anchor),
                        root.root_path.join("moved-origin"),
                    )
                    .unwrap();
                    "moved-origin/child".to_owned()
                }
                "replacement" => {
                    std::fs::remove_dir(root.root_path.join(&anchor)).unwrap();
                    std::fs::create_dir(root.root_path.join(&anchor)).unwrap();
                    format!("{anchor}/child")
                }
                "parent-case" => {
                    std::fs::rename(root.root_path.join("d"), root.root_path.join("D")).unwrap();
                    format!("{anchor}/child")
                }
                _ => format!("{anchor}/child"),
            };
            std::fs::write(root.root_path.join(&sentinel), b"user child").unwrap();
            let work = reopen(work);
            let (_connection, calls) =
                crate::monitor::work::remote_namespace::tests::warm_files::connect_counting(
                    &root.root_path,
                    work.provider,
                );
            work.drain_remote_namespace().unwrap();
            assert_eq!(
                work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
                1,
                "{source}->{target} {mode}"
            );
            assert_eq!(
                std::fs::read(root.root_path.join(&sentinel)).unwrap(),
                b"user child"
            );
            assert!(root.root_path.join(source).exists());
            assert!(!root.root_path.join(target).exists());
            assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        }
    }
}
