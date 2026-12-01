use super::*;

fn work() -> CfapiWork {
    let journal = journal();
    CfapiWork::new(
        journal.parent().unwrap().to_path_buf(),
        uuid::Uuid::new_v4(),
        WorkStore::open(journal).unwrap(),
        RemoteAppliedTracker::default(),
    )
    .unwrap()
}

fn replace(work: &CfapiWork, intent: &LocalMutation) -> WorkConflict {
    work.store.cancel(LOCAL_SCOPE, intent.object_id()).unwrap();
    seed_conflict(work, intent)
}

#[test]
fn an_identical_rename_episode_cannot_reuse_the_previous_list_token() {
    let work = work();
    let original = rename();
    seed_conflict(&work, &original);
    let token = CfapiWork::conflicts_in(&work.store)
        .unwrap()
        .remove(0)
        .review_token
        .unwrap();
    let mut intermediate = original.clone();
    if let LocalMutation::Rename { to, .. } = &mut intermediate {
        *to = "c.txt".into();
    }
    replace(&work, &intermediate);
    replace(&work, &original);
    let fresh = CfapiWork::conflicts_in(&work.store)
        .unwrap()
        .remove(0)
        .review_token
        .unwrap();
    assert!(
        CfapiWork::request_reviewed_resolution(
            &work.store,
            "b.txt",
            ResolutionStrategy::KeepLocal,
            &token
        )
        .is_err(),
        "returning to the same payload and reason must require a fresh review"
    );
    assert_ne!(token, fresh);
    CfapiWork::request_reviewed_resolution(
        &work.store,
        "b.txt",
        ResolutionStrategy::KeepLocal,
        &fresh,
    )
    .unwrap();
}

struct Heads {
    calls: AtomicUsize,
    first_unavailable: bool,
}
impl Uploader for Heads {
    fn upload_reader(
        &self,
        _: &str,
        _: &mut dyn std::io::Read,
        _: u64,
    ) -> Result<crate::runtime::UploadReceipt> {
        anyhow::bail!("no data transfer authorized")
    }
    fn resolve_remote_object(&self, id: &str) -> Result<RemoteObjectResolution> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(if self.first_unavailable && call == 0 {
            RemoteObjectResolution::Unavailable("temporary transport failure".into())
        } else if self.first_unavailable {
            RemoteObjectResolution::Present(ResolvedRemoteObject {
                object_id: id.into(),
                path: "a.txt".into(),
                revision: Some("r9".into()),
            })
        } else {
            RemoteObjectResolution::Tombstone(ResolvedRemoteTombstone {
                predecessor_revision: Some("r2".into()),
            })
        })
    }
}

#[test]
fn retry_before_first_head_checkpoint_cannot_adopt_an_identical_new_episode() {
    let work = work();
    let original = rename();
    let reviewed = seed_conflict(&work, &original);
    CfapiWork::request_resolution(
        &work.store,
        "b.txt",
        ResolutionStrategy::KeepLocal,
        LOCAL_SCOPE,
        &reviewed,
    )
    .unwrap();
    let heads = Heads {
        calls: AtomicUsize::new(0),
        first_unavailable: true,
    };
    work.drain_resolutions(&heads).unwrap();
    assert_eq!(heads.calls.load(Ordering::SeqCst), 1);
    let lease = work
        .store
        .claim_key(RESOLUTION_SCOPE, "b.txt", now_ms() + 1_000_000, 120_000)
        .unwrap()
        .unwrap();
    assert!(lease.progress.is_none());
    work.store
        .finish(
            &lease,
            WorkResult::Retry("restart without a frozen head".into()),
            0,
        )
        .unwrap();
    let mut intermediate = original.clone();
    if let LocalMutation::Rename { to, .. } = &mut intermediate {
        *to = "c.txt".into();
    }
    replace(&work, &intermediate);
    replace(&work, &original);
    let root = work.root.clone();
    let provider = work.provider;
    let journal = work.store.path().to_path_buf();
    drop(work);
    let work = CfapiWork::new(
        root,
        provider,
        WorkStore::open(journal).unwrap(),
        RemoteAppliedTracker::default(),
    )
    .unwrap();
    work.drain_resolutions(&heads).unwrap();
    assert_eq!(
        heads.calls.load(Ordering::SeqCst),
        1,
        "the old queued choice must reject the new episode before remote lookup/checkpoint"
    );
    assert!(
        work.store
            .conflict_detail(LOCAL_SCOPE, original.object_id())
            .unwrap()
            .is_some()
    );
    assert_eq!(work.store.status(RESOLUTION_SCOPE).unwrap().completed, 1);
}

#[test]
fn request_without_occurrence_proof_is_visible_and_does_not_block_a_healthy_sibling() {
    let work = work();
    let delete = |path: &str, id: &str| LocalMutation::Delete {
        path: path.into(),
        renamed_from: None,
        object_id: id.into(),
        revision: "r1".into(),
        is_dir: false,
    };
    let legacy = seed_conflict(&work, &delete("a-legacy", "legacy-id"));
    let healthy = seed_conflict(&work, &delete("z-healthy", "healthy-id"));
    work.store.enqueue(RESOLUTION_SCOPE, &[PlannedWork::new("a-legacy", "resolution:a-legacy", serde_json::json!({
        "decision_id": uuid::Uuid::new_v4(), "path":"a-legacy", "strategy":"keep-local", "scope":LOCAL_SCOPE, "reviewed":legacy.work
    }))]).unwrap();
    CfapiWork::request_resolution(
        &work.store,
        "z-healthy",
        ResolutionStrategy::KeepLocal,
        LOCAL_SCOPE,
        &healthy,
    )
    .unwrap();
    let heads = Heads {
        calls: AtomicUsize::new(0),
        first_unavailable: false,
    };
    work.drain_resolutions(&heads).unwrap();
    assert!(
        work.store
            .conflict_detail(RESOLUTION_SCOPE, "a-legacy")
            .unwrap()
            .is_some(),
        "legacy choice must never be enriched with a current occurrence proof"
    );
    assert!(
        work.store
            .conflict_detail(LOCAL_SCOPE, "legacy-id")
            .unwrap()
            .is_some()
    );
    assert!(
        work.store
            .conflict_detail(LOCAL_SCOPE, "healthy-id")
            .unwrap()
            .is_none()
    );
    assert_eq!(heads.calls.load(Ordering::SeqCst), 1);
    assert_eq!(work.store.status(RESOLUTION_SCOPE).unwrap().completed, 1);
    assert!(
        CfapiWork::conflicts_in(&work.store)
            .unwrap()
            .iter()
            .any(|row| row.operation == "unsupported journal operation"
                && row.review_token.is_none())
    );
}

#[test]
fn episode_replaced_during_head_lookup_cannot_publish_fences_or_remove_observations() {
    struct ReplaceOnLookup {
        work: CfapiWork,
        intent: LocalMutation,
    }
    impl Uploader for ReplaceOnLookup {
        fn upload_reader(
            &self,
            _: &str,
            _: &mut dyn std::io::Read,
            _: u64,
        ) -> Result<crate::runtime::UploadReceipt> {
            anyhow::bail!("unexpected data transfer")
        }
        fn resolve_remote_object(&self, _: &str) -> Result<RemoteObjectResolution> {
            replace(&self.work, &self.intent);
            Ok(RemoteObjectResolution::Tombstone(ResolvedRemoteTombstone {
                predecessor_revision: Some("r2".into()),
            }))
        }
    }
    let work = work();
    let intent = LocalMutation::Delete {
        path: "deleted".into(),
        renamed_from: None,
        object_id: "object-a".into(),
        revision: "r1".into(),
        is_dir: false,
    };
    work.persist_prior(
        &HashMap::new(),
        &HashMap::from([(
            "deleted".into(),
            PriorPath {
                is_dir: false,
                object_id: Some("object-a".into()),
                revision: Some("r1".into()),
            },
        )]),
    )
    .unwrap();
    let reviewed = seed_conflict(&work, &intent);
    CfapiWork::request_resolution(
        &work.store,
        "deleted",
        ResolutionStrategy::KeepLocal,
        LOCAL_SCOPE,
        &reviewed,
    )
    .unwrap();
    work.drain_resolutions(&ReplaceOnLookup {
        work: work.clone(),
        intent,
    })
    .unwrap();
    assert_eq!(work.prior()["deleted"].revision.as_deref(), Some("r1"));
    assert!(
        work.store
            .path_observations::<RevisionFence>(FENCE_SCOPE)
            .unwrap()
            .is_empty()
    );
    let current = work
        .store
        .conflict_detail(LOCAL_SCOPE, "object-a")
        .unwrap()
        .unwrap();
    assert!(!current.same_review(&reviewed));
}
