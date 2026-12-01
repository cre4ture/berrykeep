use super::*;

#[test]
fn malformed_claims_are_conflicted_without_stranding_disjoint_healthy_work() {
    for scope in [RECEIPT_SCOPE, MATERIALIZATION_SCOPE, LOCAL_SCOPE] {
        let work = CfapiWork::new(
            root(),
            uuid::Uuid::new_v4(),
            WorkStore::open(":memory:").unwrap(),
            RemoteAppliedTracker::default(),
        )
        .unwrap();
        let (key, resource, payload) = match scope {
            RECEIPT_SCOPE => (
                "blocked.txt",
                "receipt:blocked-id",
                serde_json::json!({"future":true}),
            ),
            MATERIALIZATION_SCOPE => (
                "directory:blocked",
                "path:blocked",
                serde_json::json!({"future":true}),
            ),
            _ => (
                "blocked-id",
                "blocked-id",
                serde_json::json!({"future":true,"from":"blocked","to":"blocked-next"}),
            ),
        };
        let bad = PlannedWork::new(key, resource, payload);
        let healthy = match scope {
            RECEIPT_SCOPE => PlannedWork::new(
                "healthy.txt",
                "receipt:healthy-id",
                serde_json::to_value(ReceiptWork {
                    receipt: crate::runtime::UploadReceipt {
                        object_id: Some("healthy-id".into()),
                        remote_version: Some("r2".into()),
                        in_sync_content_fingerprint: None,
                    },
                    source_object_id: None,
                    source_revision: None,
                    is_dir: false,
                })
                .unwrap(),
            ),
            MATERIALIZATION_SCOPE => PlannedWork::new(
                "directory:healthy",
                "path:healthy",
                serde_json::to_value(Materialization {
                    actions: vec![CfapiAction::EnsureDirectory {
                        path: "healthy".into(),
                        object_id: None,
                        remote_version: None,
                    }],
                    availability: ContentAvailability::MetadataOnly,
                })
                .unwrap(),
            ),
            _ => PlannedWork::new(
                "healthy-id",
                "healthy-id",
                serde_json::to_value(LocalMutation::Delete {
                    path: "healthy.txt".into(),
                    renamed_from: None,
                    object_id: "healthy-id".into(),
                    revision: "r1".into(),
                    is_dir: false,
                })
                .unwrap(),
            ),
        };
        work.store.enqueue(scope, &[bad.clone(), healthy]).unwrap();
        let uploader = RecordingUploader::default();
        let result = match scope {
            RECEIPT_SCOPE => work.drain_upload_receipts(),
            MATERIALIZATION_SCOPE => work.drain_materialization(),
            _ => work.drain_mutations(&uploader),
        };
        assert!(
            result.is_ok(),
            "{scope}: {result:?}; status={:?}",
            work.store.status(scope).unwrap()
        );
        let status = work.store.status(scope).unwrap();
        assert_eq!(status.running, 0, "{scope}");
        assert_eq!(status.conflicts, 1, "{scope}");
        assert_eq!(status.completed, 1, "{scope}");
        assert_eq!(
            work.store
                .conflict_detail(scope, key)
                .unwrap()
                .unwrap()
                .work,
            bad
        );
        let alternate = PlannedWork::new("other", resource, serde_json::json!({}));
        work.store.enqueue("owner-check", &[alternate]).unwrap();
        assert!(
            work.store
                .claim_next("owner-check", now_ms(), 120_000)
                .unwrap()
                .is_some(),
            "bad row must release only its owned resource"
        );
    }
}

fn prior(id: &str) -> PriorPath {
    PriorPath {
        is_dir: false,
        object_id: Some(id.into()),
        revision: Some("r1".into()),
    }
}
fn memory_work() -> CfapiWork {
    CfapiWork::new(
        root(),
        uuid::Uuid::new_v4(),
        WorkStore::open(":memory:").unwrap(),
        RemoteAppliedTracker::default(),
    )
    .unwrap()
}

#[test]
fn unknown_receipt_preserves_changed_removed_and_case_alias_observations_and_blocks_echo() {
    let work = memory_work();
    let baseline = HashMap::from([
        ("file".into(), prior("old-id")),
        ("gone".into(), prior("gone-id")),
    ]);
    work.persist_prior(&HashMap::new(), &baseline).unwrap();
    let malformed = PlannedWork::new(
        "FILE",
        "receipt:accepted-id",
        serde_json::json!({"receipt":{"object_id":"accepted-id"},"future":true}),
    );
    work.store
        .enqueue(
            RECEIPT_SCOPE,
            &[
                malformed.clone(),
                PlannedWork::new(
                    "gone",
                    "receipt:gone-new-id",
                    serde_json::json!({"future":true}),
                ),
            ],
        )
        .unwrap();
    *work.inventory.lock().unwrap() =
        BTreeMap::from([("old-id".into(), BTreeSet::from(["moved".into()]))]);
    work.recover_upload_observations().unwrap();
    work.persist_prior(
        &baseline,
        &HashMap::from([
            ("file".into(), prior("independent-id")),
            (
                "fIlE".into(),
                PriorPath {
                    is_dir: false,
                    object_id: None,
                    revision: None,
                },
            ),
        ]),
    )
    .unwrap();
    assert_eq!(work.prior().get("file"), baseline.get("file"));
    assert_eq!(work.prior().get("gone"), baseline.get("gone"));
    assert!(!work.prior().contains_key("fIlE"));
    let protection = work.journal_protection().unwrap();
    assert!(!protection.unknown.global);
    assert!(protection.unknown.blocks("moved", Some("old-id")));
    let inner = Arc::new(RecordingUploader::default());
    let uploader = JournaledUploader {
        inner: inner.clone(),
        work: work.clone(),
    };
    assert!(
        uploader
            .upload_reader_for_object("fIlE", None, None, &mut &b"new local data"[..], 14)
            .is_err()
    );
    assert_eq!(*inner.uploads.lock().unwrap(), 0);
    assert!(
        work.record_accepted_receipt(
            "file",
            None,
            None,
            &crate::runtime::UploadReceipt {
                object_id: Some("accepted-id".into()),
                remote_version: Some("new".into()),
                in_sync_content_fingerprint: None
            }
        )
        .is_err()
    );
    assert_eq!(
        work.store
            .work(RECEIPT_SCOPE)
            .unwrap()
            .into_iter()
            .find(|job| job.key == "FILE")
            .unwrap(),
        malformed
    );
    work.drain_upload_receipts().unwrap();
    assert_eq!(work.store.status(RECEIPT_SCOPE).unwrap().conflicts, 2);
}

#[test]
fn tagged_unknown_local_intent_preserves_destination_and_cannot_be_overwritten_by_inference() {
    let work = memory_work();
    work.persist_prior(
        &HashMap::new(),
        &HashMap::from([("A".into(), prior("blocked-id"))]),
    )
    .unwrap();
    let malformed = PlannedWork::new(
        "blocked-id",
        "blocked-id",
        serde_json::json!({"Rename":{"from":"A","to":"B","object_id":"blocked-id","is_dir":false}}),
    );
    work.store
        .enqueue(LOCAL_SCOPE, std::slice::from_ref(&malformed))
        .unwrap();
    std::fs::write(work.root.join("B"), b"ordinary destination").unwrap();
    let protection = work.journal_protection().unwrap();
    assert!(!protection.unknown.global);
    assert!(protection.unknown.blocks("b", None));
    assert!(protection.unknown.blocks("A/child", None));
    assert!(!protection.unknown.blocks("healthy", Some("healthy-id")));
    let delete = LocalMutation::Delete {
        path: "A".into(),
        renamed_from: None,
        object_id: "blocked-id".into(),
        revision: "r1".into(),
        is_dir: false,
    };
    work.enqueue_deletes(std::slice::from_ref(&delete)).unwrap();
    work.enqueue_intents(&[delete]).unwrap();
    work.reconcile_pending_renames(&HashMap::new()).unwrap();
    assert_eq!(
        work.store.work(LOCAL_SCOPE).unwrap(),
        vec![malformed.clone()]
    );
    let inner = Arc::new(RecordingUploader::default());
    assert!(
        JournaledUploader {
            inner: inner.clone(),
            work: work.clone()
        }
        .upload_reader_for_object("b", None, None, &mut &b"ordinary destination"[..], 20)
        .is_err()
    );
    assert_eq!(*inner.uploads.lock().unwrap(), 0);
    work.drain_mutations(inner.as_ref()).unwrap();
    assert_eq!(
        work.store
            .conflict_detail(LOCAL_SCOPE, "blocked-id")
            .unwrap()
            .unwrap()
            .work,
        malformed
    );
    assert_eq!(
        std::fs::read(work.root.join("B")).unwrap(),
        b"ordinary destination"
    );
}

#[test]
fn unsupported_active_diagnostics_do_not_steal_blocked_or_running_owners() {
    let work = memory_work();
    let parent = PlannedWork::new(
        "parent-id",
        "parent-id",
        serde_json::to_value(LocalMutation::Delete {
            path: "parent".into(),
            renamed_from: None,
            object_id: "parent-id".into(),
            revision: "r1".into(),
            is_dir: true,
        })
        .unwrap(),
    );
    let mut blocked = PlannedWork::new(
        "blocked-id",
        "blocked-id",
        serde_json::json!({"Rename":{"from":"parent/old","to":"parent/new"}}),
    );
    blocked.depends_on.push("parent-id".into());
    let running = PlannedWork::new(
        "running-id",
        "running-id",
        serde_json::json!({"future":true,"path":"running-path"}),
    );
    work.store
        .enqueue(LOCAL_SCOPE, &[parent, blocked.clone(), running.clone()])
        .unwrap();
    let owner = work
        .store
        .claim_key(LOCAL_SCOPE, "running-id", now_ms(), 120_000)
        .unwrap()
        .unwrap();
    work.store
        .checkpoint(&owner, &serde_json::json!({"accepted":"opaque progress"}))
        .unwrap();
    work.quarantine_unsupported().unwrap();
    let entries = CfapiWork::conflicts_in(&work.store).unwrap();
    assert!(
        entries
            .iter()
            .any(|entry| entry.path == "parent/new" && entry.review_token.is_none())
    );
    assert!(
        entries
            .iter()
            .any(|entry| entry.path == "running-path" && entry.review_token.is_none())
    );
    assert!(work.store.renew(&owner, now_ms(), 120_000).unwrap());
    assert_eq!(
        work.store
            .work(LOCAL_SCOPE)
            .unwrap()
            .into_iter()
            .find(|job| job.key == "running-id")
            .unwrap(),
        running
    );
    assert_eq!(
        work.store
            .work(LOCAL_SCOPE)
            .unwrap()
            .into_iter()
            .find(|job| job.key == "blocked-id")
            .unwrap(),
        blocked
    );
    assert!(
        work.store
            .claim_key(LOCAL_SCOPE, "blocked-id", now_ms(), 120_000)
            .unwrap()
            .is_none()
    );
}

#[test]
fn stale_decode_failure_cannot_quarantine_replacement_work() {
    let work = memory_work();
    let bad = PlannedWork::new("file", "receipt:old", serde_json::json!({"future":true}));
    work.store.enqueue(RECEIPT_SCOPE, &[bad]).unwrap();
    let old = work
        .store
        .claim_next(RECEIPT_SCOPE, now_ms(), 120_000)
        .unwrap()
        .unwrap();
    let replacement = PlannedWork::new("file", "receipt:new", serde_json::json!({"future":2}));
    work.store
        .enqueue(RECEIPT_SCOPE, std::slice::from_ref(&replacement))
        .unwrap();
    assert!(work.decode_lease::<ReceiptWork>(&old).unwrap().is_none());
    assert_eq!(work.store.work(RECEIPT_SCOPE).unwrap(), vec![replacement]);
    assert_eq!(work.store.status(RECEIPT_SCOPE).unwrap().conflicts, 0);
    assert!(
        work.store
            .claim_next(RECEIPT_SCOPE, now_ms(), 120_000)
            .unwrap()
            .is_some()
    );
}

#[test]
fn malformed_materialization_survives_rescheduling_and_healthy_conflicts_stay_reviewable() {
    let work = memory_work();
    let bad = PlannedWork::new(
        "directory:blocked",
        "path:blocked",
        serde_json::json!({"future":true}),
    );
    work.store
        .enqueue(MATERIALIZATION_SCOPE, std::slice::from_ref(&bad))
        .unwrap();
    work.schedule(
        &CfapiActionPlan {
            actions: vec![
                CfapiAction::EnsureDirectory {
                    path: "blocked".into(),
                    object_id: Some("blocked-id".into()),
                    remote_version: Some("r1".into()),
                },
                CfapiAction::EnsureDirectory {
                    path: "healthy".into(),
                    object_id: None,
                    remote_version: None,
                },
            ],
        },
        &BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(
        work.store
            .work(MATERIALIZATION_SCOPE)
            .unwrap()
            .into_iter()
            .find(|job| job.key == bad.key)
            .unwrap(),
        bad
    );
    work.drain_materialization().unwrap();
    seed_upload_conflict(&work);
    work.store
        .enqueue(
            LOCAL_SCOPE,
            &[PlannedWork::new(
                "not-a-path-id",
                "not-a-path-id",
                serde_json::json!({"future":true,"to":"../outside"}),
            )],
        )
        .unwrap();
    let listed = CfapiWork::conflicts_in(&work.store).unwrap();
    assert!(
        listed
            .iter()
            .any(|entry| entry.path == "a.txt" && entry.review_token.is_some())
    );
    assert!(
        listed
            .iter()
            .any(|entry| entry.path == "Unavailable path" && entry.review_token.is_none())
    );
    assert!(
        listed
            .iter()
            .any(|entry| entry.path == "blocked" && entry.review_token.is_none())
    );
}

#[test]
fn unknown_namespace_reservation_defers_overlapping_receipt_but_recovers_disjoint_acceptance() {
    let work = memory_work();
    let original = HashMap::from([
        ("A".into(), prior("blocked-id")),
        ("B".into(), prior("before-b")),
    ]);
    work.persist_prior(&HashMap::new(), &original).unwrap();
    std::fs::write(work.root.join("B"), b"keep ordinary bytes").unwrap();
    work.store.enqueue(LOCAL_SCOPE,&[PlannedWork::new("blocked-id","blocked-id",serde_json::json!({"Rename":{"from":"A","to":"B","object_id":"blocked-id","future":true}}))]).unwrap();
    let receipt = |path: &str, id: &str| {
        PlannedWork::new(
            path,
            format!("receipt:{id}"),
            serde_json::to_value(ReceiptWork {
                receipt: crate::runtime::UploadReceipt {
                    object_id: Some(id.into()),
                    remote_version: Some("r2".into()),
                    in_sync_content_fingerprint: None,
                },
                source_object_id: None,
                source_revision: None,
                is_dir: false,
            })
            .unwrap(),
        )
    };
    work.store
        .enqueue(
            RECEIPT_SCOPE,
            &[receipt("B", "new-b"), receipt("healthy", "healthy-id")],
        )
        .unwrap();
    work.recover_upload_observations().unwrap();
    assert_eq!(work.prior().get("B"), original.get("B"));
    assert_eq!(
        work.prior()["healthy"].object_id.as_deref(),
        Some("healthy-id")
    );
    work.drain_upload_receipts().unwrap();
    assert_eq!(work.store.status(RECEIPT_SCOPE).unwrap().completed, 1);
    assert_eq!(work.store.status(RECEIPT_SCOPE).unwrap().pending, 1);
    assert_eq!(
        std::fs::read(work.root.join("B")).unwrap(),
        b"keep ordinary bytes"
    );
    assert_eq!(work.prior().get("B"), original.get("B"));
}

#[test]
fn reviewed_choices_cannot_bypass_unknown_accepted_receipt_reservations() {
    struct Head(std::sync::atomic::AtomicUsize);
    impl Uploader for Head {
        fn upload_reader(
            &self,
            _: &str,
            _: &mut dyn std::io::Read,
            _: u64,
        ) -> Result<crate::runtime::UploadReceipt> {
            anyhow::bail!("unexpected upload")
        }
        fn resolve_remote_object(
            &self,
            id: &str,
        ) -> Result<crate::placeholder_metadata::RemoteObjectResolution> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(
                crate::placeholder_metadata::RemoteObjectResolution::Present(
                    crate::placeholder_metadata::ResolvedRemoteObject {
                        object_id: id.into(),
                        path: "target".into(),
                        revision: Some("r2".into()),
                    },
                ),
            )
        }
    }
    for scope in [LOCAL_SCOPE, UPLOAD_SCOPE] {
        let work = memory_work();
        let path = if scope == UPLOAD_SCOPE {
            seed_upload_conflict(&work);
            "a.txt"
        } else {
            let intent = LocalMutation::Delete {
                path: "target".into(),
                renamed_from: None,
                object_id: "target-id".into(),
                revision: "r1".into(),
                is_dir: false,
            };
            work.enqueue_intent(&intent).unwrap();
            let lease = work
                .store
                .claim_next(LOCAL_SCOPE, now_ms(), 120_000)
                .unwrap()
                .unwrap();
            work.store
                .finish(
                    &lease,
                    WorkResult::Conflict("review required".into()),
                    now_ms(),
                )
                .unwrap();
            "target"
        };
        let key = if scope == LOCAL_SCOPE {
            "target-id"
        } else {
            path
        };
        let reviewed = work
            .store
            .conflict_detail(scope, key)
            .unwrap()
            .unwrap()
            .work;
        CfapiWork::request_resolution(
            &work.store,
            path,
            ResolutionStrategy::KeepLocal,
            scope,
            &reviewed,
        )
        .unwrap();
        work.store
            .enqueue(
                RECEIPT_SCOPE,
                &[PlannedWork::new(
                    path,
                    "receipt:uninterpretable-acceptance",
                    serde_json::json!({"future":true}),
                )],
            )
            .unwrap();
        let head = Head(std::sync::atomic::AtomicUsize::new(0));
        work.drain_resolutions(&head).unwrap();
        assert_eq!(head.0.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert_eq!(work.store.status(RESOLUTION_SCOPE).unwrap().pending, 1);
        assert!(work.store.conflict_detail(scope, key).unwrap().is_some());
    }
}
