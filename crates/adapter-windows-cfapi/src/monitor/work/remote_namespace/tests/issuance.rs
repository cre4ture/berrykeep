use super::*;

#[test]
fn namespace_issuance_keeps_healthy_child_when_directory_contract_is_unsupported() {
    let (root, provider) = registered_test_sync_root("namespace-issuance-tree");
    crate::runtime::apply_action_plan(
        &root.root_path,
        &CfapiActionPlan {
            actions: vec![
                CfapiAction::EnsureDirectory {
                    path: "d".into(),
                    object_id: Some("directory".into()),
                    remote_version: Some("r1".into()),
                },
                CfapiAction::EnsurePlaceholder {
                    path: "d/f".into(),
                    object_id: Some("child".into()),
                    remote_version: "r1".into(),
                    remote_content_hash: "cold".into(),
                    remote_size: Some(1),
                    remote_content_fingerprint: None,
                    remote_modified_at_unix: None,
                    remote_media: None,
                },
            ],
        },
        provider,
        true,
    )
    .unwrap();
    let work = CfapiWork::new(
        root.root_path.clone(),
        provider,
        WorkStore::open_for_executor(root.root_path.with_extension("issuance.sqlite")).unwrap(),
        RemoteAppliedTracker::default(),
    )
    .unwrap();
    let inventory = SourceInventory::scan(&root.root_path).unwrap();
    work.persist_prior(
        &HashMap::new(),
        &inventory
            .sources()
            .iter()
            .map(|source| {
                (
                    source.relative_path.clone(),
                    PriorPath {
                        is_dir: source.is_dir,
                        object_id: source.object_id.clone(),
                        revision: source.revision.clone(),
                    },
                )
            })
            .collect(),
    )
    .unwrap();
    let requests = inventory
        .sources()
        .iter()
        .map(|source| NamespaceRequest {
            object_id: source.object_id.clone().unwrap(),
            source_revision: "r1".into(),
            resolution: RemoteObjectResolution::Tombstone(ResolvedRemoteTombstone {
                predecessor_revision: Some("r1".into()),
            }),
        })
        .collect::<Vec<_>>();
    let plan = plan_namespace(
        &inventory,
        &requests,
        provider,
        &NamespaceProtection::default(),
    );
    assert_eq!(plan.effects.len(), 2, "{plan:?}");
    assert_eq!(
        plan.effects
            .iter()
            .find(|effect| effect.source.is_dir)
            .unwrap()
            .depends_on
            .len(),
        1
    );
    let result = work.issue_namespace(
        &plan,
        &sync_core::SyncSnapshot {
            local: vec![],
            remote: vec![],
        },
    );
    assert!(
        result.is_ok(),
        "a parent refusal must not discard the healthy child: {result:?}"
    );
    let report = result.as_ref().unwrap();
    assert_eq!(report.accepted.len(), 1);
    assert_eq!(report.deferred.len(), 1);
    assert_eq!(
        report.accepted[0].effect.source.object_id.as_deref(),
        Some("child")
    );
    assert!(!report.accepted[0].already_retained);
    assert!(!report.accepted[0].key.is_empty());
    assert_eq!(
        report.deferred[0].effect,
        plan.effects
            .iter()
            .find(|effect| effect.source.is_dir)
            .unwrap()
            .clone()
    );
    assert!(report.needs_replan());
    assert!(work.issuance_blocks("D/unbound-new-file", None).unwrap());
    assert_eq!(
        CfapiWork::namespace_issuance_diagnostics(&work.store)
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        work.store.all_work(REMOTE_NAMESPACE_SCOPE).unwrap().len(),
        1,
        "no executable rejection row"
    );
    work.drain_remote_namespace().unwrap();
    assert!(
        !root.root_path.join("d/f").exists(),
        "report={result:?}, status={:?}, conflicts={:?}",
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap(),
        work.store.conflict_details(REMOTE_NAMESPACE_SCOPE).unwrap()
    );
    assert!(root.root_path.join("d").is_dir());
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().completed,
        1
    );
}

fn files(
    name: &str,
    paths: &[&str],
) -> (
    crate::placeholder_metadata::tests::RegisteredTestSyncRoot,
    CfapiWork,
    NamespacePlan,
) {
    let (root, provider) = registered_test_sync_root(name);
    for path in paths {
        create_clean_provider_placeholder(&root.root_path, provider, path, "r1", path, 1);
    }
    let work = CfapiWork::new(
        root.root_path.clone(),
        provider,
        WorkStore::open_for_executor(root.root_path.with_extension("issuance.sqlite")).unwrap(),
        RemoteAppliedTracker::default(),
    )
    .unwrap();
    let inventory = SourceInventory::scan(&root.root_path).unwrap();
    work.persist_prior(
        &HashMap::new(),
        &inventory
            .sources()
            .iter()
            .map(|source| {
                (
                    source.relative_path.clone(),
                    PriorPath {
                        is_dir: source.is_dir,
                        object_id: source.object_id.clone(),
                        revision: source.revision.clone(),
                    },
                )
            })
            .collect(),
    )
    .unwrap();
    let requests = paths
        .iter()
        .map(|path| NamespaceRequest {
            object_id: format!("object-{path}"),
            source_revision: "r1".into(),
            resolution: RemoteObjectResolution::Tombstone(ResolvedRemoteTombstone {
                predecessor_revision: Some("r1".into()),
            }),
        })
        .collect::<Vec<_>>();
    let plan = plan_namespace(
        &inventory,
        &requests,
        provider,
        &NamespaceProtection::default(),
    );
    assert_eq!(plan.effects.len(), paths.len(), "{plan:?}");
    (root, work, plan)
}
fn snapshot() -> sync_core::SyncSnapshot {
    sync_core::SyncSnapshot {
        local: vec![],
        remote: vec![],
    }
}

#[test]
fn issuance_isolates_missing_baseline_and_transient_source_metadata_from_healthy_deletes() {
    use std::os::windows::fs::OpenOptionsExt;
    for failure in ["baseline", "sharing"] {
        let (root, work, plan) = files("issuance-delete-refusal", &["bad", "healthy"]);
        let held = if failure == "sharing" {
            Some(
                std::fs::OpenOptions::new()
                    .access_mode(0x10080)
                    .share_mode(0)
                    .open(root.root_path.join("bad"))
                    .unwrap(),
            )
        } else {
            let before = work.prior();
            let mut after = before.clone();
            after.remove("bad");
            work.persist_prior(&before, &after).unwrap();
            None
        };
        let report = work.issue_namespace(&plan, &snapshot()).unwrap();
        assert_eq!(report.accepted.len(), 1, "{failure}: {report:?}");
        assert_eq!(report.deferred.len(), 1);
        assert_eq!(report.deferred[0].effect.source.relative_path, "bad");
        work.drain_remote_namespace().unwrap();
        assert!(!root.root_path.join("healthy").exists());
        assert!(root.root_path.join("bad").exists());
        assert!(work.issuance_blocks("BAD", Some("object-bad")).unwrap());
        drop(held);
        if failure == "sharing" {
            let remaining = NamespacePlan {
                effects: plan
                    .effects
                    .iter()
                    .filter(|effect| effect.source.relative_path == "bad")
                    .cloned()
                    .collect(),
                observed_object_ids: BTreeSet::from(["object-bad".into()]),
                ..Default::default()
            };
            let retry = work.issue_namespace(&remaining, &snapshot()).unwrap();
            assert_eq!(retry.inserted.len(), 1, "{retry:?}");
            assert!(
                !retry.needs_replan(),
                "fresh successful issuance retires only selected refusal"
            );
            work.drain_remote_namespace().unwrap();
            assert!(!root.root_path.join("bad").exists());
        }
    }
}

#[test]
fn issuance_translates_exact_dependencies_and_bounds_cycles_with_an_accepted_edge() {
    let (root, work, mut plan) = files("issuance-mixed-cycle", &["a", "b", "c", "d", "e"]);
    let key = |path: &str| {
        plan.effects
            .iter()
            .find(|effect| effect.source.relative_path == path)
            .unwrap()
            .key
            .clone()
    };
    let (a, b, c, d, e) = (key("a"), key("b"), key("c"), key("d"), key("e"));
    for effect in &mut plan.effects {
        effect.depends_on = match effect.key.as_str() {
            value if value == a => vec![b.clone(), c.clone()],
            value if value == b => vec![a.clone()],
            value if value == e => vec!["not-issued".into()],
            value if value == d => vec![c.clone()],
            _ => vec![],
        };
    }
    let c_plan = NamespacePlan {
        effects: vec![
            plan.effects
                .iter()
                .find(|effect| effect.key == c)
                .unwrap()
                .clone(),
        ],
        ..Default::default()
    };
    let first = work.issue_namespace(&c_plan, &snapshot()).unwrap();
    assert_eq!(first.inserted.len(), 1);
    let started = std::time::Instant::now();
    let report = work.issue_namespace(&plan, &snapshot()).unwrap();
    assert!(started.elapsed() < Duration::from_secs(5));
    assert_eq!(report.accepted.len(), 2, "{report:?}");
    assert_eq!(report.deferred.len(), 3);
    let rows = work.store.all_work(REMOTE_NAMESPACE_SCOPE).unwrap();
    let issued_d = rows
        .iter()
        .find(|row| row.payload["effect"]["key"].as_str() == Some(&d))
        .unwrap();
    assert_eq!(issued_d.depends_on, first.inserted);
    assert_ne!(issued_d.depends_on, vec![c]);
    assert!(
        work.store
            .claim_key(REMOTE_NAMESPACE_SCOPE, &issued_d.key, now_ms(), 120_000)
            .unwrap()
            .is_none()
    );
    work.drain_remote_namespace().unwrap();
    assert!(!root.root_path.join("c").exists());
    assert!(!root.root_path.join("d").exists());
    assert!(root.root_path.join("a").exists());
    assert!(root.root_path.join("b").exists());
    assert!(root.root_path.join("e").exists());
}

fn moves(plan: &mut NamespacePlan) -> sync_core::SyncSnapshot {
    let mut result = snapshot();
    for effect in &mut plan.effects {
        let target = format!("{}-new", effect.source.relative_path);
        effect.kind = NamespaceEffectKind::MoveFile {
            target_path: target.clone(),
            target_revision: "r2".into(),
        };
        result.remote.push(
            sync_core::NamespaceEntry::file_sized(&target, "r2", "new", Some(1024))
                .with_object_id(effect.source.object_id.clone().unwrap()),
        );
    }
    result
}
#[test]
fn move_metadata_and_representation_failures_do_not_discard_healthy_siblings() {
    for failure in ["missing", "duplicate", "identity"] {
        let (root, work, mut plan) = files("issuance-move-refusal", &["bad", "healthy"]);
        let mut snapshot = moves(&mut plan);
        let bad = snapshot
            .remote
            .iter()
            .position(|entry| entry.path == "bad-new")
            .unwrap();
        match failure {
            "missing" => {
                snapshot.remote.remove(bad);
            }
            "duplicate" => snapshot.remote.push(snapshot.remote[bad].clone()),
            _ => {
                let revision = "r".repeat(5000);
                snapshot.remote[bad].version = Some(revision.clone());
                if let NamespaceEffectKind::MoveFile {
                    target_revision, ..
                } = &mut plan
                    .effects
                    .iter_mut()
                    .find(|effect| effect.source.relative_path == "bad")
                    .unwrap()
                    .kind
                {
                    *target_revision = revision;
                }
            }
        }
        let report = work.issue_namespace(&plan, &snapshot).unwrap();
        assert_eq!(report.accepted.len(), 1, "{report:?}");
        assert_eq!(report.deferred.len(), 1);
        assert!(work.issuance_blocks("bad-new", None).unwrap());
        work.drain_remote_namespace().unwrap();
        assert!(root.root_path.join("healthy-new").exists());
        assert!(!root.root_path.join("healthy").exists());
        assert!(root.root_path.join("bad").exists());
        assert!(!root.root_path.join("bad-new").exists());
    }
}

#[test]
fn diagnostic_context_survives_partial_invalid_and_unavailable_no_effect_plans() {
    let (root, work, plan) = files("issuance-diagnostic-retirement", &["bad"]);
    let before = work.prior();
    work.persist_prior(&before, &HashMap::new()).unwrap();
    let report = work.issue_namespace(&plan, &snapshot()).unwrap();
    assert_eq!(report.deferred.len(), 1);
    let partial = work
        .issue_namespace(&NamespacePlan::default(), &snapshot())
        .unwrap();
    assert!(partial.needs_replan());
    assert!(work.issuance_blocks("BAD", None).unwrap());
    let inventory = SourceInventory::scan(&root.root_path).unwrap();
    for resolution in [
        RemoteObjectResolution::Unavailable("offline".into()),
        RemoteObjectResolution::Present(crate::placeholder_metadata::ResolvedRemoteObject {
            object_id: "other".into(),
            path: "bad".into(),
            revision: Some("r2".into()),
        }),
    ] {
        let fresh = plan_namespace(
            &inventory,
            &[NamespaceRequest {
                object_id: "object-bad".into(),
                source_revision: "r1".into(),
                resolution,
            }],
            work.provider,
            &NamespaceProtection::default(),
        );
        work.issue_namespace(&fresh, &snapshot()).unwrap();
        assert!(work.issuance_blocks("bad", None).unwrap());
    }
    let fresh = NamespacePlan {
        observed_object_ids: BTreeSet::from(["object-bad".into()]),
        ..Default::default()
    };
    assert!(
        !work
            .issue_namespace(&fresh, &snapshot())
            .unwrap()
            .needs_replan()
    );
    assert!(!work.issuance_blocks("bad", None).unwrap());
}

fn stored_contract(work: &CfapiWork, key: &str) -> String {
    rusqlite::Connection::open(work.store.path()).unwrap().query_row("SELECT json_array(resource,payload,dependencies,generation,token,state,attempts,available_at,lease_until,error,progress,finished_at,conflict_nonce) FROM sync_work WHERE scope=?1 AND key=?2",rusqlite::params![REMOTE_NAMESPACE_SCOPE,key],|row|row.get(0)).unwrap()
}
#[test]
fn namespace_replans_retain_the_exact_current_contract_in_every_lifecycle() {
    use std::os::windows::fs::OpenOptionsExt;
    for state in ["pending", "running", "retry", "conflict", "complete"] {
        let (root, work, mut plan) = files("issuance-first-contract", &["a"]);
        let metadata = moves(&mut plan);
        let issued = work.issue_namespace(&plan, &metadata).unwrap();
        let key = issued.inserted[0].clone();
        if state == "complete" {
            work.drain_remote_namespace().unwrap();
        } else if state != "pending" {
            let lease = work
                .store
                .claim_key(REMOTE_NAMESPACE_SCOPE, &key, now_ms(), 120_000)
                .unwrap()
                .unwrap();
            work.store
                .checkpoint(&lease, &serde_json::json!({"frozen":"original-progress"}))
                .unwrap();
            if state != "running" {
                work.store
                    .finish(
                        &lease,
                        if state == "retry" {
                            WorkResult::Retry("network".into())
                        } else {
                            WorkResult::Conflict("review".into())
                        },
                        now_ms(),
                    )
                    .unwrap();
            }
        }
        let original = stored_contract(&work, &key);
        let held = if state != "complete" {
            Some(
                std::fs::OpenOptions::new()
                    .access_mode(0x10080)
                    .share_mode(0)
                    .open(root.root_path.join("a"))
                    .unwrap(),
            )
        } else {
            None
        };
        plan.effects[0].depends_on =
            vec!["new-unrelated-edge-must-not-rewrite-first-contract".into()];
        let report = work.issue_namespace(&plan, &snapshot()).unwrap();
        assert_eq!(report.accepted.len(), 1, "state={state}, {report:?}");
        assert!(report.accepted[0].already_retained);
        assert_eq!(report.accepted[0].key, key);
        assert_eq!(stored_contract(&work, &key), original, "state={state}");
        assert!(report.inserted.is_empty());
        assert!(report.deferred.is_empty());
        drop(held);
        let work = reopen(work);
        let recovered = stored_contract(&work, &key);
        assert_eq!(
            work.issue_namespace(&plan, &snapshot())
                .unwrap()
                .accepted
                .len(),
            1
        );
        assert_eq!(stored_contract(&work, &key), recovered);
    }
}

#[test]
fn pruned_result_and_accepted_local_return_cannot_reuse_an_old_completion() {
    struct Rename;
    impl Uploader for Rename {
        fn upload_reader(
            &self,
            _: &str,
            _: &mut dyn std::io::Read,
            _: u64,
        ) -> Result<crate::runtime::UploadReceipt> {
            anyhow::bail!("unexpected upload")
        }
        fn rename_object(
            &self,
            id: &str,
            revision: &str,
            _: &str,
        ) -> Result<crate::runtime::ObjectRenameReceipt> {
            Ok(crate::runtime::ObjectRenameReceipt {
                object_id: id.into(),
                remote_version: revision.into(),
            })
        }
    }
    for scenario in ["pruned", "local-return"] {
        let (root, work, mut plan) = files("issuance-accepted-result-veto", &["a"]);
        let mut metadata = moves(&mut plan);
        // Same revision is deliberate: a revision-change would hide stale result reuse.
        if let NamespaceEffectKind::MoveFile {
            target_revision, ..
        } = &mut plan.effects[0].kind
        {
            *target_revision = "r1".into();
        }
        metadata.remote[0].version = Some("r1".into());
        let first = work.issue_namespace(&plan, &metadata).unwrap();
        work.drain_remote_namespace().unwrap();
        assert!(root.root_path.join("a-new").exists());
        if scenario == "pruned" {
            work.store.prune(i64::MAX, 0).unwrap();
            assert!(
                work.store
                    .work_for_keys(REMOTE_NAMESPACE_SCOPE, &first.inserted)
                    .unwrap()
                    .is_empty()
            );
        } else {
            let registration = crate::runtime::SyncRootRegistration::new(
                "accepted-local-return",
                "Accepted Local Return",
                &root.root_path,
                uuid::Uuid::new_v4(),
                None,
            );
            let _connection = crate::runtime::connect_sync_root(
                &registration,
                work.provider,
                Arc::new(crate::runtime::CfapiRuntime::from_action_plan(
                    &CfapiActionPlan { actions: vec![] },
                )),
                Box::new(crate::runtime::DemoHydrator),
                Arc::new(Rename),
            )
            .unwrap();
            std::fs::rename(root.root_path.join("a-new"), root.root_path.join("a")).unwrap();
            work.enqueue_intent(&LocalMutation::Rename {
                from: "a-new".into(),
                to: "a".into(),
                object_id: "object-a".into(),
                revision: "r1".into(),
                is_dir: false,
                preserve_local_content: false,
            })
            .unwrap();
            work.drain_mutations(&Rename).unwrap();
            assert_eq!(
                work.store.status(LOCAL_SCOPE).unwrap().completed,
                1,
                "status={:?} conflicts={:?}",
                work.store.status(LOCAL_SCOPE).unwrap(),
                work.store.conflict_details(LOCAL_SCOPE).unwrap()
            );
            assert!(work.prior().contains_key("a"));
        }
        let result = work.issue_namespace(&plan, &metadata).unwrap();
        assert!(result.accepted.is_empty(), "{scenario}: {result:?}");
        assert_eq!(result.deferred.len(), 1);
        assert!(result.inserted.is_empty());
        if scenario == "local-return" {
            assert!(root.root_path.join("a").exists());
            assert!(!root.root_path.join("a-new").exists());
        }
    }
}

struct ReceiptUploader;
impl Uploader for ReceiptUploader {
    fn upload_reader(
        &self,
        _: &str,
        _: &mut dyn std::io::Read,
        _: u64,
    ) -> Result<crate::runtime::UploadReceipt> {
        Ok(crate::runtime::UploadReceipt {
            object_id: Some("accepted-upload".into()),
            remote_version: Some("accepted-r1".into()),
            in_sync_content_fingerprint: None,
        })
    }
}
#[test]
fn deferred_context_blocks_real_alternate_effects_but_not_unrelated_work() {
    let (root, work, mut plan) = files("issuance-live-consumers", &["bad"]);
    let before = work.prior();
    work.persist_prior(&before, &HashMap::new()).unwrap();
    let actions = CfapiActionPlan {
        actions: vec![
            CfapiAction::EnsureDirectory {
                path: "bad-new".into(),
                object_id: Some("bound-target".into()),
                remote_version: Some("r1".into()),
            },
            CfapiAction::EnsureDirectory {
                path: "healthy-dir".into(),
                object_id: Some("healthy-directory".into()),
                remote_version: Some("r1".into()),
            },
        ],
    };
    work.schedule(&actions, &BTreeMap::new()).unwrap();
    moves(&mut plan);
    let report = work.issue_namespace(&plan, &snapshot()).unwrap();
    assert_eq!(report.deferred.len(), 1);
    work.drain_materialization().unwrap();
    assert!(!root.root_path.join("bad-new").exists());
    assert!(root.root_path.join("healthy-dir").is_dir());
    assert_eq!(work.store.status(MATERIALIZATION_SCOPE).unwrap().pending, 1);
    let uploader = JournaledUploader {
        work: work.clone(),
        inner: Arc::new(ReceiptUploader),
    };
    assert!(
        uploader
            .upload_reader_for_object("BAD-NEW", None, None, &mut &b"x"[..], 1)
            .is_err()
    );
    uploader
        .upload_reader_for_object("unrelated", None, None, &mut &b"x"[..], 1)
        .unwrap();
    work.enqueue_intent(&LocalMutation::Rename {
        from: "bad".into(),
        to: "bad-new".into(),
        object_id: "object-bad".into(),
        revision: "r1".into(),
        is_dir: false,
        preserve_local_content: false,
    })
    .unwrap();
    assert!(work.store.work(LOCAL_SCOPE).unwrap().is_empty());
    let old = work.prior();
    let mut current = old.clone();
    current.insert(
        "bad-new".into(),
        PriorPath {
            is_dir: false,
            object_id: Some("replacement".into()),
            revision: Some("new".into()),
        },
    );
    work.persist_prior(&old, &current).unwrap();
    assert!(!work.prior().contains_key("bad-new"));
    work.store
        .enqueue(
            RECEIPT_SCOPE,
            &[PlannedWork::new(
                "bad-new",
                "receipt:accepted-bad",
                serde_json::to_value(ReceiptWork {
                    receipt: crate::runtime::UploadReceipt {
                        object_id: Some("accepted-bad".into()),
                        remote_version: Some("r2".into()),
                        in_sync_content_fingerprint: None,
                    },
                    source_object_id: None,
                    source_revision: None,
                    is_dir: false,
                })
                .unwrap(),
            )],
        )
        .unwrap();
    work.recover_upload_observations().unwrap();
    work.drain_upload_receipts().unwrap();
    assert!(!work.prior().contains_key("bad-new"));
    assert!(
        work.store
            .work(RECEIPT_SCOPE)
            .unwrap()
            .iter()
            .any(|row| row.key == "bad-new")
    );
    assert!(
        CfapiWork::conflicts_in(&work.store)
            .unwrap()
            .iter()
            .any(|entry| entry.operation == "reconcile remote namespace"
                && entry.review_token.is_none())
    );
    let blocked = work
        .protected_snapshot_ids(&sync_core::SyncSnapshot {
            local: vec![],
            remote: vec![
                sync_core::NamespaceEntry::file("elsewhere", "r1", "hash")
                    .with_object_id("object-bad"),
            ],
        })
        .unwrap();
    assert!(blocked.contains("object-bad"));
}
#[test]
fn diagnostic_and_path_index_rollback_together_on_sql_failure() {
    let (_root, work, plan) = files("issuance-atomic-index", &["bad"]);
    let before = work.prior();
    work.persist_prior(&before, &HashMap::new()).unwrap();
    work.issue_namespace(&plan, &snapshot()).unwrap();
    let db = rusqlite::Connection::open(work.store.path()).unwrap();
    db.execute_batch("CREATE TRIGGER reject_issuance_retirement BEFORE DELETE ON sync_path_observations WHEN OLD.scope='cfapi-namespace-issuance-paths' BEGIN SELECT RAISE(ABORT,'injected path publication failure'); END;").unwrap();
    let fresh = NamespacePlan {
        observed_object_ids: BTreeSet::from(["object-bad".into()]),
        ..Default::default()
    };
    assert!(work.issue_namespace(&fresh, &snapshot()).is_err());
    assert!(work.issuance_blocks("BAD", None).unwrap());
    assert_eq!(
        CfapiWork::namespace_issuance_diagnostics(&work.store)
            .unwrap()
            .len(),
        1
    );
    let uploader = JournaledUploader {
        work: work.clone(),
        inner: Arc::new(ReceiptUploader),
    };
    assert!(
        uploader
            .upload_reader_for_object("BAD", None, None, &mut &b"x"[..], 1)
            .is_err()
    );
    db.execute_batch("DROP TRIGGER reject_issuance_retirement;")
        .unwrap();
    assert!(
        !work
            .issue_namespace(&fresh, &snapshot())
            .unwrap()
            .needs_replan()
    );
    assert!(!work.issuance_blocks("bad", None).unwrap());
}

#[test]
fn stale_selected_diagnostic_cannot_retire_a_concurrent_newer_refusal() {
    let (_root, work, plan) = files("issuance-diagnostic-cas", &["bad"]);
    let before = work.prior();
    work.persist_prior(&before, &HashMap::new()).unwrap();
    work.issue_namespace(&plan, &snapshot()).unwrap();
    let mut fresh = namespace_issuance::NamespaceIssuanceReport::default();
    fresh.authoritative_objects.insert("object-bad".into());
    let prepared = work.prepare_issuance_report(&fresh).unwrap();
    let mut stored = work
        .store
        .path_observations::<serde_json::Value>("cfapi-namespace-issuance")
        .unwrap();
    let (key, mut newer) = stored.drain().next().unwrap();
    newer[0]["reason"] = "newer independently selected refusal".into();
    let control = WorkStore::open(work.store.path()).unwrap();
    control
        .observe_paths(
            "cfapi-namespace-issuance",
            &[(key.clone(), newer.clone())],
            &[],
        )
        .unwrap();
    assert!(work.publish_prepared_issuance(prepared).is_err());
    assert_eq!(
        control
            .path_observations::<serde_json::Value>("cfapi-namespace-issuance")
            .unwrap()[&key],
        newer
    );
    assert!(work.issuance_blocks("bad", None).unwrap());
}

#[test]
fn unrepresentable_binding_defers_its_dependents_without_suppressing_a_disjoint_move() {
    let (root, work, mut plan) = files(
        "issuance-route-dependency",
        &["dir/bad", "dependent", "healthy"],
    );
    let mut metadata = moves(&mut plan);
    let bad = plan
        .effects
        .iter_mut()
        .find(|effect| effect.source.relative_path == "dir/bad")
        .unwrap();
    let bad_key = bad.key.clone();
    // Root-target moves are supported. Use a genuinely unrepresentable
    // required binding to retain the transitive issuance-isolation contract.
    let revision = "r".repeat(5000);
    if let NamespaceEffectKind::MoveFile {
        target_path,
        target_revision,
    } = &mut bad.kind
    {
        *target_path = "bad-new".into();
        *target_revision = revision.clone();
    }
    let target = metadata
        .remote
        .iter_mut()
        .find(|entry| entry.path == "dir/bad-new")
        .unwrap();
    target.path = "bad-new".into();
    target.version = Some(revision);
    target.content_fingerprint = Some("fingerprint-dir/bad".into());
    plan.effects
        .iter_mut()
        .find(|effect| effect.source.relative_path == "dependent")
        .unwrap()
        .depends_on = vec![bad_key.clone()];
    let report = work.issue_namespace(&plan, &metadata).unwrap();
    assert_eq!(report.accepted.len(), 1, "{report:?}");
    assert_eq!(report.deferred.len(), 2);
    assert!(
        report
            .deferred
            .iter()
            .any(|entry| entry.effect.key == bad_key && entry.reason.contains("identity limit"))
    );
    let dependent = report
        .deferred
        .iter()
        .find(|entry| entry.effect.source.relative_path == "dependent")
        .unwrap();
    assert_eq!(dependent.effect.depends_on, vec![bad_key]);
    assert!(work.issuance_blocks("bad-new", None).unwrap());
    assert!(work.issuance_blocks("dependent-new", None).unwrap());
    work.drain_remote_namespace().unwrap();
    assert!(root.root_path.join("healthy-new").exists());
    assert!(root.root_path.join("dir/bad").exists());
    assert!(root.root_path.join("dependent").exists());
}

#[test]
fn startup_index_rebuild_cannot_erase_a_concurrently_published_reservation() {
    let (_root, work, mut plan) = files("issuance-index-rebuild-cas", &["bad"]);
    let before = work.prior();
    work.persist_prior(&before, &HashMap::new()).unwrap();
    work.issue_namespace(&plan, &snapshot()).unwrap();
    let rebuilding = work.prepare_issuance_index().unwrap();
    moves(&mut plan);
    work.issue_namespace(&plan, &snapshot()).unwrap();
    assert!(work.issuance_blocks("bad-new", None).unwrap());
    assert!(!work.store.publish_observations(&rebuilding).unwrap());
    work.rebuild_issuance_index().unwrap();
    assert!(work.issuance_blocks("bad-new", None).unwrap());
}

#[test]
fn actual_issuance_pins_diagnostic_expectations_before_candidate_preparation() {
    let (_root, work, mut plan) = files("issuance-entry-selection-cas", &["bad"]);
    let before = work.prior();
    work.persist_prior(&before, &HashMap::new()).unwrap();
    work.issue_namespace(&plan, &snapshot()).unwrap();
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (resume_tx, resume_rx) = std::sync::mpsc::channel();
    work.after_issuance_selection_once(move || {
        entered_tx.send(()).unwrap();
        resume_rx.recv_timeout(Duration::from_secs(20)).unwrap();
    });
    let old = work.clone();
    let old_plan = NamespacePlan {
        observed_object_ids: BTreeSet::from(["object-bad".into()]),
        ..Default::default()
    };
    let worker = std::thread::spawn(move || old.issue_namespace(&old_plan, &snapshot()));
    entered_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    moves(&mut plan);
    let newer = work.issue_namespace(&plan, &snapshot());
    resume_tx.send(()).unwrap();
    let stale = worker.join().unwrap();
    newer.unwrap();
    assert!(stale.is_err());
    assert!(work.issuance_blocks("bad-new", None).unwrap());
    let stored = CfapiWork::namespace_issuance_diagnostics(&work.store).unwrap();
    assert_eq!(stored.len(), 1);
}
