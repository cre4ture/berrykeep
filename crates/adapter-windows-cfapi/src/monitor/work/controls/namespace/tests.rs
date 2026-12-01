use super::*;
mod occurrences;
use crate::placeholder_metadata::{
    RemoteObjectResolution, ResolvedRemoteObject, ResolvedRemoteTombstone,
};
use std::sync::atomic::{AtomicUsize, Ordering};

struct NamespaceUploader {
    head: Mutex<Option<(String, String)>>,
    resolves: AtomicUsize,
    mutations: Mutex<Vec<String>>,
}

impl NamespaceUploader {
    fn new() -> Self {
        Self {
            head: Mutex::new(Some(("a.txt".into(), "r2".into()))),
            resolves: AtomicUsize::new(0),
            mutations: Mutex::default(),
        }
    }
}

impl Uploader for NamespaceUploader {
    fn upload_reader(
        &self,
        _: &str,
        _: &mut dyn std::io::Read,
        _: u64,
    ) -> Result<crate::runtime::UploadReceipt> {
        anyhow::bail!("unguarded upload")
    }
    fn resolve_remote_object(&self, id: &str) -> Result<RemoteObjectResolution> {
        self.resolves.fetch_add(1, Ordering::SeqCst);
        Ok(match self.head.lock().unwrap().as_ref() {
            Some((path, revision)) => RemoteObjectResolution::Present(ResolvedRemoteObject {
                object_id: id.into(),
                path: path.clone(),
                revision: Some(revision.clone()),
            }),
            None => RemoteObjectResolution::Tombstone(ResolvedRemoteTombstone {
                predecessor_revision: Some("r2".into()),
            }),
        })
    }
    fn delete_object(&self, _: &str, revision: &str) -> Result<()> {
        let mut head = self.head.lock().unwrap();
        anyhow::ensure!(
            head.as_ref()
                .is_some_and(|(_, current)| current == revision),
            "stale delete CAS"
        );
        self.mutations
            .lock()
            .unwrap()
            .push(format!("delete:{revision}"));
        *head = None;
        Ok(())
    }
    fn rename_object(&self, id: &str, revision: &str, to: &str) -> Result<ObjectRenameReceipt> {
        let mut head = self.head.lock().unwrap();
        anyhow::ensure!(
            head.as_ref()
                .is_some_and(|(_, current)| current == revision),
            "stale rename CAS"
        );
        self.mutations
            .lock()
            .unwrap()
            .push(format!("rename:{revision}:{to}"));
        *head = Some((to.into(), "r3".into()));
        Ok(ObjectRenameReceipt {
            object_id: id.into(),
            remote_version: "r3".into(),
        })
    }
    fn upload_reader_for_object(
        &self,
        _: &str,
        id: Option<&str>,
        revision: Option<&str>,
        reader: &mut dyn std::io::Read,
        _: u64,
    ) -> Result<crate::runtime::UploadReceipt> {
        let mut head = self.head.lock().unwrap();
        anyhow::ensure!(
            head.as_ref()
                .is_some_and(|(_, current)| Some(current.as_str()) == revision),
            "stale upload CAS"
        );
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes)?;
        assert_eq!(bytes, b"local bytes");
        self.mutations
            .lock()
            .unwrap()
            .push(format!("upload:{}", revision.unwrap()));
        *head = Some(("b.txt".into(), "r4".into()));
        Ok(crate::runtime::UploadReceipt {
            object_id: id.map(ToOwned::to_owned),
            remote_version: Some("r4".into()),
            in_sync_content_fingerprint: None,
        })
    }
}

fn journal() -> PathBuf {
    let root = std::env::temp_dir().join(format!(
        "berrykeep-namespace-choice-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&root).unwrap();
    root.join("work.sqlite")
}

fn seed_conflict(work: &CfapiWork, intent: &LocalMutation) -> WorkConflict {
    work.enqueue_intent(intent).unwrap();
    let lease = work
        .store
        .claim_key(LOCAL_SCOPE, intent.object_id(), now_ms(), 120_000)
        .unwrap()
        .unwrap();
    work.store
        .finish(
            &lease,
            WorkResult::Conflict("remote content advanced".into()),
            now_ms(),
        )
        .unwrap();
    work.store
        .conflict_detail(LOCAL_SCOPE, intent.object_id())
        .unwrap()
        .unwrap()
}

fn rename() -> LocalMutation {
    LocalMutation::Rename {
        from: "a.txt".into(),
        to: "b.txt".into(),
        object_id: "object-a".into(),
        revision: "r1".into(),
        is_dir: false,
        preserve_local_content: false,
    }
}

fn local_file(root: &std::path::Path, provider: uuid::Uuid, partial: bool) {
    let path = root.join("a.txt");
    if partial {
        crate::runtime::apply_action_plan(
            root,
            &CfapiActionPlan {
                actions: vec![CfapiAction::EnsurePlaceholder {
                    path: "a.txt".into(),
                    object_id: Some("object-a".into()),
                    remote_version: "r1".into(),
                    remote_size: Some(100),
                    remote_content_hash: "remote-hash".into(),
                    remote_content_fingerprint: None,
                    remote_modified_at_unix: None,
                    remote_media: None,
                }],
            },
            provider,
            true,
        )
        .unwrap();
    } else {
        std::fs::write(&path, b"local bytes").unwrap();
        try_convert_materialized_file(&path, "a.txt", &std::fs::metadata(&path).unwrap());
        record_uploaded_object_state(root, "a.txt", provider, "object-a", "r1", None).unwrap();
    }
    std::fs::rename(&path, root.join("b.txt")).unwrap();
}

#[test]
fn namespace_delete_choice_requires_complete_absence_and_keeps_dependencies() {
    for missing_root in [false, true] {
        let journal = journal();
        let root = journal.parent().unwrap().join("root");
        std::fs::create_dir(&root).unwrap();
        let work = CfapiWork::new(
            root.clone(),
            uuid::Uuid::new_v4(),
            WorkStore::open(&journal).unwrap(),
            RemoteAppliedTracker::default(),
        )
        .unwrap();
        let child = PlannedWork::new("known-child", "known-child", serde_json::json!({}));
        work.store.enqueue(LOCAL_SCOPE, &[child]).unwrap();
        let lease = work
            .store
            .claim_key(LOCAL_SCOPE, "known-child", now_ms(), 120_000)
            .unwrap()
            .unwrap();
        work.store
            .finish(&lease, WorkResult::Complete, now_ms())
            .unwrap();
        let intent = LocalMutation::Delete {
            path: "a.txt".into(),
            renamed_from: None,
            object_id: "object-a".into(),
            revision: "r1".into(),
            is_dir: false,
        };
        let mut planned = seed_conflict(&work, &intent).work;
        planned.depends_on = vec!["known-child".into()];
        work.store.enqueue(LOCAL_SCOPE, &[planned]).unwrap();
        let lease = work
            .store
            .claim_key(LOCAL_SCOPE, "object-a", now_ms(), 120_000)
            .unwrap()
            .unwrap();
        work.store
            .finish(
                &lease,
                WorkResult::Conflict("remote advanced".into()),
                now_ms(),
            )
            .unwrap();
        let reviewed = work
            .store
            .conflict_detail(LOCAL_SCOPE, "object-a")
            .unwrap()
            .unwrap();
        if missing_root {
            std::fs::remove_dir(&root).unwrap();
        }
        CfapiWork::request_resolution(
            &work.store,
            "a.txt",
            ResolutionStrategy::KeepLocal,
            LOCAL_SCOPE,
            &reviewed,
        )
        .unwrap();
        let inner = NamespaceUploader::new();
        work.drain_resolutions(&inner).unwrap();
        if missing_root {
            assert_eq!(work.store.status(RESOLUTION_SCOPE).unwrap().pending, 1);
            assert_eq!(work.store.status(LOCAL_SCOPE).unwrap().conflicts, 1);
        } else {
            let authorized = work.store.work(LOCAL_SCOPE).unwrap().remove(0);
            assert_eq!(authorized.depends_on, vec!["known-child"]);
            assert!(
                matches!(serde_json::from_value::<LocalMutation>(authorized.payload).unwrap(), LocalMutation::Delete { revision, .. } if revision == "r2")
            );
            work.drain_mutations(&inner).unwrap();
            assert_eq!(*inner.mutations.lock().unwrap(), vec!["delete:r2"]);
        }
    }
}

#[test]
fn namespace_rename_choice_preserves_full_bytes_and_rejects_cold_advanced_content() {
    for (partial, independent_target) in [(false, false), (true, false), (false, true)] {
        let (root, provider) =
            crate::monitor::tests::registered_monitor_test_sync_root("namespace-rename-choice");
        local_file(&root.root_path, provider, partial);
        let work = CfapiWork::new(
            root.root_path.clone(),
            provider,
            WorkStore::open(journal()).unwrap(),
            RemoteAppliedTracker::default(),
        )
        .unwrap();
        let reviewed = seed_conflict(&work, &rename());
        let prior = |revision: &str| PriorPath {
            is_dir: false,
            object_id: Some("object-a".into()),
            revision: Some(revision.into()),
        };
        let mut observations = HashMap::from([
            ("a.txt".into(), prior("r1")),
            ("independent-alias.txt".into(), prior("r9")),
        ]);
        if independent_target {
            observations.insert("b.txt".into(), prior("r9"));
        }
        work.persist_prior(&HashMap::new(), &observations).unwrap();
        CfapiWork::request_resolution(
            &work.store,
            "b.txt",
            ResolutionStrategy::KeepLocal,
            LOCAL_SCOPE,
            &reviewed,
        )
        .unwrap();
        let inner = Arc::new(NamespaceUploader::new());
        work.drain_resolutions(inner.as_ref()).unwrap();
        if partial || independent_target {
            assert_eq!(work.store.status(RESOLUTION_SCOPE).unwrap().conflicts, 1);
            assert_eq!(work.store.status(LOCAL_SCOPE).unwrap().conflicts, 1);
            let entry = snapshot_entry(
                &root.root_path,
                "b.txt",
                &root.root_path.join("b.txt"),
                false,
            );
            assert_eq!(entry.placeholder_revision.as_deref(), Some("r1"));
            if partial {
                assert_eq!(entry.placeholder_state.unwrap().on_disk_data_size, 0);
            }
            if independent_target {
                assert_eq!(work.prior()["b.txt"].revision.as_deref(), Some("r9"));
                assert!(
                    CfapiWork::conflicts_in(&work.store)
                        .unwrap()
                        .iter()
                        .any(|conflict| conflict
                            .reason
                            .contains("independent namespace observation"))
                );
            }
        } else {
            work.drain_mutations(inner.as_ref()).unwrap();
            let entry = snapshot_entry(
                &root.root_path,
                "b.txt",
                &root.root_path.join("b.txt"),
                false,
            );
            assert_eq!(entry.placeholder_revision.as_deref(), Some("r3"));
            assert_ne!(
                entry.placeholder_state.unwrap().in_sync_state,
                CF_IN_SYNC_STATE_IN_SYNC
            );
            assert_eq!(
                std::fs::read(root.root_path.join("b.txt")).unwrap(),
                b"local bytes"
            );
            assert_eq!(
                work.store.work(UPLOAD_SCOPE).unwrap()[0].payload["revision"],
                "r3"
            );
            JournaledUploader {
                inner: inner.clone(),
                work: work.clone(),
            }
            .upload_reader_for_object(
                "b.txt",
                Some("object-a"),
                Some("r3"),
                &mut std::io::Cursor::new(b"local bytes"),
                11,
            )
            .unwrap();
            assert_eq!(
                *inner.mutations.lock().unwrap(),
                vec!["rename:r2:b.txt", "upload:r3"]
            );
            for revision in ["r1", "r2"] {
                assert!(work.suppressed_by_fence(&CfapiAction::EnsureDirectory {
                    path: "a.txt".into(),
                    object_id: Some("object-a".into()),
                    remote_version: Some(revision.into())
                }));
            }
        }
        assert_eq!(
            work.prior()["independent-alias.txt"].revision.as_deref(),
            Some("r9"),
            "unreviewed proof must survive rebind cleanup"
        );
        assert!(!work.suppressed_by_fence(&CfapiAction::EnsureDirectory {
            path: "independent-alias.txt".into(),
            object_id: Some("object-a".into()),
            remote_version: Some("r9".into())
        }));
    }
}

#[test]
fn namespace_rename_replay_requires_proven_receipt_before_content_upload() {
    for recorded in [false, true] {
        let (root, provider) =
            crate::monitor::tests::registered_monitor_test_sync_root("namespace-rename-replay");
        local_file(&root.root_path, provider, false);
        let journal = journal();
        let work = CfapiWork::new(
            root.root_path.clone(),
            provider,
            WorkStore::open(&journal).unwrap(),
            RemoteAppliedTracker::default(),
        )
        .unwrap();
        let reviewed = seed_conflict(&work, &rename());
        CfapiWork::request_resolution(
            &work.store,
            "b.txt",
            ResolutionStrategy::KeepLocal,
            LOCAL_SCOPE,
            &reviewed,
        )
        .unwrap();
        let inner = Arc::new(NamespaceUploader::new());
        work.drain_resolutions(inner.as_ref()).unwrap();
        let lease = work
            .store
            .claim_key(LOCAL_SCOPE, "object-a", now_ms(), 120_000)
            .unwrap()
            .unwrap();
        let receipt = inner.rename_object("object-a", "r2", "b.txt").unwrap();
        if recorded {
            work.store.checkpoint(&lease, &serde_json::json!({"accepted_rename": {"object_id":receipt.object_id, "remote_version":receipt.remote_version}})).unwrap();
        }
        work.store
            .finish(&lease, WorkResult::Retry("restart".into()), 0)
            .unwrap();
        drop(work);
        let work = CfapiWork::new(
            root.root_path.clone(),
            provider,
            WorkStore::open(journal).unwrap(),
            RemoteAppliedTracker::default(),
        )
        .unwrap();
        if recorded {
            *inner.head.lock().unwrap() = Some(("b.txt".into(), "r4".into()));
        }
        let resolves_before_replay = inner.resolves.load(Ordering::SeqCst);
        work.drain_mutations(inner.as_ref()).unwrap();
        if !recorded {
            assert!(
                CfapiWork::conflicts_in(&work.store)
                    .unwrap()
                    .iter()
                    .any(|entry| entry.reason.contains("unconfirmed"))
            );
            assert!(work.store.work(UPLOAD_SCOPE).unwrap().is_empty());
            let reviewed = work
                .store
                .conflict_detail(LOCAL_SCOPE, "object-a")
                .unwrap()
                .unwrap();
            CfapiWork::request_resolution(
                &work.store,
                "b.txt",
                ResolutionStrategy::KeepLocal,
                LOCAL_SCOPE,
                &reviewed,
            )
            .unwrap();
            work.drain_resolutions(inner.as_ref()).unwrap();
        } else {
            assert_eq!(
                inner.resolves.load(Ordering::SeqCst),
                resolves_before_replay,
                "accepted r3 receipt must not rebase to remote r4"
            );
        }
        assert_eq!(
            work.store.work(UPLOAD_SCOPE).unwrap()[0].payload["revision"],
            "r3"
        );
        assert_eq!(*inner.mutations.lock().unwrap(), vec!["rename:r2:b.txt"]);
        assert_eq!(
            std::fs::read(root.root_path.join("b.txt")).unwrap(),
            b"local bytes"
        );
    }
}

#[test]
fn namespace_delete_choice_replay_does_not_refresh_its_frozen_cas() {
    let journal = journal();
    let root = journal.parent().unwrap().join("root");
    std::fs::create_dir(&root).unwrap();
    let provider = uuid::Uuid::new_v4();
    let work = CfapiWork::new(
        root.clone(),
        provider,
        WorkStore::open(&journal).unwrap(),
        RemoteAppliedTracker::default(),
    )
    .unwrap();
    let reviewed = seed_conflict(
        &work,
        &LocalMutation::Delete {
            path: "a.txt".into(),
            renamed_from: None,
            object_id: "object-a".into(),
            revision: "r1".into(),
            is_dir: false,
        },
    );
    CfapiWork::request_resolution(
        &work.store,
        "a.txt",
        ResolutionStrategy::KeepLocal,
        LOCAL_SCOPE,
        &reviewed,
    )
    .unwrap();
    let lease = work
        .store
        .claim_key(RESOLUTION_SCOPE, "a.txt", now_ms(), 120_000)
        .unwrap()
        .unwrap();
    work.store.checkpoint(&lease, &serde_json::json!({"state":"present", "object_id":"object-a", "path":"a.txt", "revision":"r2"})).unwrap();
    work.store
        .finish(&lease, WorkResult::Retry("restart".into()), 0)
        .unwrap();
    drop(work);
    let work = CfapiWork::new(
        root,
        provider,
        WorkStore::open(journal).unwrap(),
        RemoteAppliedTracker::default(),
    )
    .unwrap();
    let inner = NamespaceUploader::new();
    *inner.head.lock().unwrap() = Some(("a.txt".into(), "r9".into()));
    work.drain_resolutions(&inner).unwrap();
    assert_eq!(inner.resolves.load(Ordering::SeqCst), 0);
    work.drain_mutations(&inner).unwrap();
    assert!(inner.mutations.lock().unwrap().is_empty());
    assert_eq!(
        work.store.status(LOCAL_SCOPE).unwrap().conflicts,
        1,
        "r9 must conflict with frozen r2, never be deleted automatically"
    );
}

#[test]
fn namespace_delete_choice_rejects_a_restored_identity_and_accepts_a_tombstone() {
    for restored in [false, true] {
        let (root, provider) =
            crate::monitor::tests::registered_monitor_test_sync_root("namespace-delete-choice");
        if restored {
            local_file(&root.root_path, provider, true);
        }
        let work = CfapiWork::new(
            root.root_path.clone(),
            provider,
            WorkStore::open(journal()).unwrap(),
            RemoteAppliedTracker::default(),
        )
        .unwrap();
        seed_conflict(
            &work,
            &LocalMutation::Delete {
                path: "a.txt".into(),
                renamed_from: None,
                object_id: "object-a".into(),
                revision: "r1".into(),
                is_dir: false,
            },
        );
        let token = CfapiWork::conflicts_in(&work.store)
            .unwrap()
            .remove(0)
            .review_token
            .unwrap();
        CfapiWork::request_reviewed_resolution(
            &work.store,
            "a.txt",
            ResolutionStrategy::KeepLocal,
            &token,
        )
        .unwrap();
        let inner = NamespaceUploader::new();
        *inner.head.lock().unwrap() = None;
        work.drain_resolutions(&inner).unwrap();
        assert!(inner.mutations.lock().unwrap().is_empty());
        assert_eq!(
            work.store.status(LOCAL_SCOPE).unwrap().conflicts,
            u64::from(restored)
        );
        if restored {
            assert_eq!(
                snapshot_entry(
                    &root.root_path,
                    "b.txt",
                    &root.root_path.join("b.txt"),
                    false
                )
                .placeholder_state
                .unwrap()
                .on_disk_data_size,
                0
            );
        } else {
            for revision in ["r1", "r2"] {
                assert!(work.suppressed_by_fence(&CfapiAction::EnsureDirectory {
                    path: "a.txt".into(),
                    object_id: Some("object-a".into()),
                    remote_version: Some(revision.into())
                }));
            }
        }
    }
}

#[test]
fn resolved_delete_does_not_reinfer_a_stale_alias_when_remote_is_restored() {
    let journal = journal();
    let root = journal.parent().unwrap().join("root");
    std::fs::create_dir(&root).unwrap();
    let store = WorkStore::open(journal).unwrap();
    store
        .observe_paths(
            BASELINE_SCOPE,
            &[(
                "a.txt".into(),
                PriorPath {
                    is_dir: false,
                    object_id: Some("object-a".into()),
                    revision: Some("r1".into()),
                },
            )],
            &[],
        )
        .unwrap();
    let inner = Arc::new(NamespaceUploader::new());
    *inner.head.lock().unwrap() = None;
    let mut monitor = crate::monitor::SyncRootMonitor::from_store(
        "namespace-choice",
        root,
        uuid::Uuid::new_v4(),
        inner.clone(),
        store,
    )
    .unwrap();
    let work = monitor.work();
    let reviewed = seed_conflict(
        &work,
        &LocalMutation::Delete {
            path: "b.txt".into(),
            renamed_from: Some("a.txt".into()),
            object_id: "object-a".into(),
            revision: "r1".into(),
            is_dir: false,
        },
    );
    CfapiWork::request_resolution(
        &work.store,
        "b.txt",
        ResolutionStrategy::KeepLocal,
        LOCAL_SCOPE,
        &reviewed,
    )
    .unwrap();
    // The worker completes the choice before the monitor's next topology
    // pass; its prior_paths still contains the old source alias.
    work.drain_resolutions(inner.as_ref()).unwrap();
    *inner.head.lock().unwrap() = Some(("a.txt".into(), "r3".into()));
    monitor.prepare_startup().unwrap();
    assert_eq!(
        work.store.status(LOCAL_SCOPE).unwrap().conflicts,
        0,
        "stale R1 alias must not mask a later R3 restore"
    );
    assert!(work.local_intents().unwrap().is_empty());
    assert!(inner.mutations.lock().unwrap().is_empty());
    // A new durable baseline at the same fenced revision is fresh proof,
    // unlike the monitor's obsolete in-memory alias above.
    work.persist_prior(
        &HashMap::new(),
        &HashMap::from([(
            "a.txt".into(),
            PriorPath {
                is_dir: false,
                object_id: Some("object-a".into()),
                revision: Some("r1".into()),
            },
        )]),
    )
    .unwrap();
    *inner.head.lock().unwrap() = Some(("a.txt".into(), "r1".into()));
    monitor.prepare_startup().unwrap();
    assert_eq!(*inner.mutations.lock().unwrap(), vec!["delete:r1"]);
}

#[test]
fn namespace_directory_choice_only_authorizes_an_empty_marker() {
    for (nonempty, delayed_child) in [(true, false), (false, true), (false, false)] {
        let (root, provider) =
            crate::monitor::tests::registered_monitor_test_sync_root("namespace-directory-choice");
        let mut actions = vec![CfapiAction::EnsureDirectory {
            path: "a".into(),
            object_id: Some("object-a".into()),
            remote_version: Some("r1".into()),
        }];
        if nonempty {
            actions.push(CfapiAction::EnsurePlaceholder {
                path: "a/child.txt".into(),
                object_id: Some("child-id".into()),
                remote_version: "child-r1".into(),
                remote_content_hash: "child-hash".into(),
                remote_size: Some(100),
                remote_content_fingerprint: None,
                remote_modified_at_unix: None,
                remote_media: None,
            });
        }
        crate::runtime::apply_action_plan(
            &root.root_path,
            &CfapiActionPlan { actions },
            provider,
            true,
        )
        .unwrap();
        std::fs::rename(root.root_path.join("a"), root.root_path.join("b")).unwrap();
        let work = CfapiWork::new(
            root.root_path.clone(),
            provider,
            WorkStore::open(journal()).unwrap(),
            RemoteAppliedTracker::default(),
        )
        .unwrap();
        let reviewed = seed_conflict(
            &work,
            &LocalMutation::Rename {
                from: "a".into(),
                to: "b".into(),
                object_id: "object-a".into(),
                revision: "r1".into(),
                is_dir: true,
                preserve_local_content: false,
            },
        );
        CfapiWork::request_resolution(
            &work.store,
            "b",
            ResolutionStrategy::KeepLocal,
            LOCAL_SCOPE,
            &reviewed,
        )
        .unwrap();
        let inner = NamespaceUploader::new();
        *inner.head.lock().unwrap() = Some(("a".into(), "r2".into()));
        work.drain_resolutions(&inner).unwrap();
        if nonempty {
            assert_eq!(work.store.status(LOCAL_SCOPE).unwrap().conflicts, 1);
            assert!(
                CfapiWork::conflicts_in(&work.store)
                    .unwrap()
                    .iter()
                    .any(|entry| entry.reason.contains("descendant"))
            );
            assert_eq!(
                snapshot_entry(
                    &root.root_path,
                    "b/child.txt",
                    &root.root_path.join("b/child.txt"),
                    false
                )
                .placeholder_state
                .unwrap()
                .on_disk_data_size,
                0
            );
            assert!(inner.mutations.lock().unwrap().is_empty());
        } else {
            if delayed_child {
                std::fs::write(root.root_path.join("b/new.txt"), b"local bytes").unwrap();
            }
            work.drain_mutations(&inner).unwrap();
            if delayed_child {
                assert_eq!(work.store.status(LOCAL_SCOPE).unwrap().conflicts, 1);
                assert!(inner.mutations.lock().unwrap().is_empty());
                assert_eq!(
                    std::fs::read(root.root_path.join("b/new.txt")).unwrap(),
                    b"local bytes"
                );
                continue;
            }
            assert_eq!(*inner.mutations.lock().unwrap(), vec!["rename:r2:b/"]);
            assert_eq!(
                snapshot_entry(&root.root_path, "b", &root.root_path.join("b"), true)
                    .placeholder_revision
                    .as_deref(),
                Some("r3")
            );
        }
    }
}
