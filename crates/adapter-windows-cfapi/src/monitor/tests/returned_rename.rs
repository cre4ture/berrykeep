use super::*;
use crate::placeholder_metadata::{RemoteObjectResolution, ResolvedRemoteObject};
use sync_agent_core::sync_work::WorkStore;

struct ReturnedRenameUploader {
    attempts: Mutex<Vec<String>>,
    recover_from_head: bool,
    is_dir: bool,
}
impl Uploader for ReturnedRenameUploader {
    fn upload_reader(&self, _: &str, _: &mut dyn Read, _: u64) -> anyhow::Result<UploadReceipt> {
        anyhow::bail!("unexpected content upload")
    }
    fn rename_object(
        &self,
        id: &str,
        revision: &str,
        to: &str,
    ) -> anyhow::Result<ObjectRenameReceipt> {
        let mut attempts = self.attempts.lock().unwrap();
        attempts.push(to.into());
        assert_eq!(id, "test-object");
        assert_eq!(revision, "newer-revision");
        if attempts.len() == 1 || self.recover_from_head {
            anyhow::bail!("injected transient rename transport failure");
        }
        Ok(ObjectRenameReceipt {
            object_id: id.into(),
            remote_version: revision.into(),
        })
    }
    fn resolve_remote_object(&self, id: &str) -> anyhow::Result<RemoteObjectResolution> {
        if self.attempts.lock().unwrap().len() == 1 {
            return Ok(RemoteObjectResolution::Unavailable(
                "transient lookup unavailable".into(),
            ));
        }
        Ok(RemoteObjectResolution::Present(ResolvedRemoteObject {
            object_id: id.into(),
            path: if self.is_dir { "a/".into() } else { "a".into() },
            revision: Some("newer-revision".into()),
        }))
    }
}

#[test]
fn returned_local_rename_preserves_immediate_durable_baseline_for_file_and_directory() {
    for is_dir in [false, true] {
        for recover_from_head in [false, true] {
            let (root, provider) = registered_monitor_test_sync_root("returned-local-rename");
            if is_dir {
                apply_action_plan(
                    &root.root_path,
                    &CfapiActionPlan {
                        actions: vec![CfapiAction::EnsureDirectory {
                            path: "a".into(),
                            object_id: Some("test-object".into()),
                            remote_version: Some("newer-revision".into()),
                        }],
                    },
                    provider,
                    true,
                )
                .unwrap();
            } else {
                create_clean_provider_placeholder(&root.root_path, provider, "a");
            }
            let state = root.root_path.with_extension("returned-rename.sqlite");
            let uploader = Arc::new(ReturnedRenameUploader {
                attempts: Mutex::default(),
                recover_from_head,
                is_dir,
            });
            let registration = SyncRootRegistration::new(
                "returned-rename",
                "Returned Rename",
                &root.root_path,
                uuid::Uuid::new_v4(),
                None,
            );
            let _connection = crate::runtime::connect_sync_root(
                &registration,
                provider,
                Arc::new(crate::runtime::CfapiRuntime::from_action_plan(
                    &CfapiActionPlan {
                        actions: Vec::new(),
                    },
                )),
                Box::new(crate::runtime::DemoHydrator),
                uploader.clone(),
            )
            .unwrap();
            let mut monitor = SyncRootMonitor::from_store(
                "returned-rename",
                root.root_path.clone(),
                provider,
                uploader.clone(),
                WorkStore::open(&state).unwrap(),
            )
            .unwrap();
            monitor.prepare_startup().unwrap();
            std::fs::rename(root.root_path.join("a"), root.root_path.join("b")).unwrap();
            monitor.try_walk().unwrap();
            assert!(
                matches!(&monitor.work.local_intents().unwrap()[0],work::LocalMutation::Rename {from,to,..} if from=="a" && to=="b")
            );
            drop(monitor);
            std::fs::rename(root.root_path.join("b"), root.root_path.join("a")).unwrap();
            let mut returned = SyncRootMonitor::from_store(
                "returned-rename",
                root.root_path.clone(),
                provider,
                uploader.clone(),
                WorkStore::open(&state).unwrap(),
            )
            .unwrap();
            // Run the complete-topology rename/drain stages, then inspect the
            // receipt before startup's observation-persistence tail can heal it.
            let mut current = returned.snapshot_entries().entries;
            let handled = returned.handle_local_object_renames(&mut current).unwrap();
            assert!(
                matches!(&returned.work.local_intents().unwrap()[0],work::LocalMutation::Rename {from,to,..} if from=="a" && to=="a")
            );
            returned
                .handle_deleted_entries(&mut current, &handled)
                .unwrap();
            assert!(
                returned.work.local_intents().unwrap().is_empty(),
                "dir={is_dir} head={recover_from_head} status={:?} conflicts={:?} intents={:?} attempts={:?}",
                returned.work.store.status(work::LOCAL_SCOPE).unwrap(),
                returned
                    .work
                    .store
                    .conflict_details(work::LOCAL_SCOPE)
                    .unwrap(),
                returned.work.local_intents().unwrap(),
                uploader.attempts.lock().unwrap()
            );
            assert_eq!(
                returned
                    .work
                    .store
                    .status(work::LOCAL_SCOPE)
                    .unwrap()
                    .completed,
                1
            );
            let completed = returned.work.store.all_work(work::LOCAL_SCOPE).unwrap();
            assert!(
                matches!(serde_json::from_value::<work::LocalMutation>(completed[0].payload.clone()).unwrap(),work::LocalMutation::Rename {from,to,..} if from=="a" && to=="a")
            );
            assert_eq!(
                *uploader.attempts.lock().unwrap(),
                if is_dir {
                    vec!["b/", "a/"]
                } else {
                    vec!["b", "a"]
                }
            );
            let expected = PriorPath {
                is_dir,
                object_id: Some("test-object".into()),
                revision: Some("newer-revision".into()),
            };
            let ram = returned.work.prior();
            assert_eq!(ram.get("a"), Some(&expected));
            // Inspect a fresh connection immediately after the completing pass.
            // A new scan/changed receipt revision must not heal the defect first.
            let durable = WorkStore::open(&state)
                .unwrap()
                .path_observations::<PriorPath>("cfapi-namespace")
                .unwrap();
            assert_eq!(
                durable.get("a"),
                ram.get("a"),
                "dir={is_dir} recovered_head={recover_from_head}"
            );
            let previous = returned.prior_paths.clone();
            returned.prior_paths = returned.observed_prior_paths(&current);
            returned
                .work
                .persist_prior(&previous, &returned.prior_paths)
                .unwrap();
            let durable = WorkStore::open(&state)
                .unwrap()
                .path_observations::<PriorPath>("cfapi-namespace")
                .unwrap();
            assert_eq!(durable.get("a"), Some(&expected));
            assert!(!durable.contains_key("b"));
            drop(returned);
            let reopened = SyncRootMonitor::from_store(
                "returned-rename",
                root.root_path.clone(),
                provider,
                uploader,
                WorkStore::open(&state).unwrap(),
            )
            .unwrap();
            assert_eq!(reopened.work.prior().get("a"), Some(&expected));
            let actual = snapshot_entry(&root.root_path, "a", &root.root_path.join("a"), is_dir);
            assert_eq!(actual.placeholder_object_id.as_deref(), Some("test-object"));
            assert_eq!(
                actual.placeholder_revision.as_deref(),
                Some("newer-revision")
            );
        }
    }
}
