use super::*;

fn root() -> PathBuf {
    let path = std::env::temp_dir().join(format!(
        "berrykeep-selected-fences-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&path).unwrap();
    path
}

fn action(path: &str, id: &str) -> CfapiAction {
    CfapiAction::EnsureDirectory {
        path: path.into(),
        object_id: Some(id.into()),
        remote_version: Some("r1".into()),
    }
}

fn entry(path: &str, id: &str) -> sync_core::NamespaceEntry {
    let mut entry = sync_core::NamespaceEntry::file(path, "r1", "hash");
    entry.object_id = Some(id.into());
    entry
}

#[test]
fn fence_reads_select_current_tree_without_loading_unrelated_history() {
    let store = WorkStore::open(":memory:").unwrap();
    // Permanent history can be much larger than the active tree, and an
    // unrelated malformed historical record must never be read at startup.
    let mut history = (0..20_000)
        .map(|index| {
            (
                format!("unrelated-history/{index}"),
                serde_json::json!({"unrelated_corrupt_proof":true}),
            )
        })
        .collect::<Vec<_>>();
    let snapshot = sync_core::SyncSnapshot {
        remote: (0..1537)
            .map(|index| entry(&format!("entry-{index}"), &format!("id-{index}")))
            .collect(),
        ..Default::default()
    };
    let expected = snapshot
        .remote
        .iter()
        .enumerate()
        .filter(|(index, _)| index % 3 == 0)
        .map(|(_, entry)| {
            let id = entry.object_id.as_deref().unwrap();
            history.push((
                fence_lookup_key(Some(id), Some("r1")).unwrap(),
                serde_json::json!({"object_id":id,"revision":"r1"}),
            ));
            id.to_owned()
        })
        .collect::<BTreeSet<_>>();
    store.observe_paths(FENCE_SCOPE, &history, &[]).unwrap();
    let work = CfapiWork::new(
        root(),
        uuid::Uuid::new_v4(),
        store.clone(),
        RemoteAppliedTracker::default(),
    )
    .expect("constructor must not deserialize permanent fence history");
    assert_eq!(work.protected_snapshot_ids(&snapshot).unwrap(), expected);
    work.schedule(
        &CfapiActionPlan {
            actions: snapshot
                .remote
                .iter()
                .map(|entry| action(&entry.path, entry.object_id.as_deref().unwrap()))
                .collect(),
        },
        &BTreeMap::new(),
    )
    .unwrap();
    let scheduled = store
        .work(MATERIALIZATION_SCOPE)
        .unwrap()
        .into_iter()
        .map(|work| {
            serde_json::from_value::<Materialization>(work.payload)
                .unwrap()
                .actions
                .len()
        })
        .sum::<usize>();
    assert_eq!(
        scheduled,
        snapshot.remote.len() - expected.len(),
        "every read chunk and its tail must be fenced"
    );
    assert_eq!(
        store
            .path_observations::<serde_json::Value>(FENCE_SCOPE)
            .unwrap()
            .len(),
        history.len(),
        "unrelated disk proof must not be pruned"
    );
}

#[test]
fn materialization_rechecks_fences_recorded_after_its_plan() {
    let store = WorkStore::open(":memory:").unwrap();
    let root = root();
    let work = CfapiWork::new(
        root.clone(),
        uuid::Uuid::new_v4(),
        store.clone(),
        RemoteAppliedTracker::default(),
    )
    .unwrap();
    work.schedule(
        &CfapiActionPlan {
            actions: vec![action("obsolete", "old-object")],
        },
        &BTreeMap::new(),
    )
    .unwrap();
    store
        .observe_paths(
            FENCE_SCOPE,
            &[(
                fence_lookup_key(Some("old-object"), Some("r1")).unwrap(),
                RevisionFence {
                    object_id: "old-object".into(),
                    revision: "r1".into(),
                },
            )],
            &[],
        )
        .unwrap();
    work.drain_materialization().unwrap();
    assert!(
        !root.join("obsolete").exists(),
        "a late fence must be loaded again before filesystem effects"
    );
    assert_eq!(
        work.store.status(MATERIALIZATION_SCOPE).unwrap().completed,
        1
    );
}

#[test]
fn selected_corrupt_fences_fail_closed_without_touching_the_filesystem() {
    for proof in [
        serde_json::json!({"missing_fields":true}),
        serde_json::json!({"object_id":"wrong-object","revision":"r1"}),
    ] {
        let store = WorkStore::open(":memory:").unwrap();
        let root = root();
        let key = fence_lookup_key(Some("wanted"), Some("r1")).unwrap();
        store
            .observe_paths(FENCE_SCOPE, &[(key, proof)], &[])
            .unwrap();
        let work = CfapiWork::new(
            root.clone(),
            uuid::Uuid::new_v4(),
            store,
            RemoteAppliedTracker::default(),
        )
        .expect("only selected reads validate proofs");
        let snapshot = sync_core::SyncSnapshot {
            remote: vec![entry("guarded", "wanted")],
            ..Default::default()
        };
        assert!(work.protected_snapshot_ids(&snapshot).is_err());
        let plan = CfapiActionPlan {
            actions: vec![action("guarded", "wanted")],
        };
        assert!(work.schedule(&plan, &BTreeMap::new()).is_err());
        assert!(
            work.apply_materialization(&Materialization {
                actions: plan.actions,
                availability: ContentAvailability::MetadataOnly
            })
            .is_err()
        );
        assert!(!root.join("guarded").exists());
    }
}

#[test]
fn absence_fence_reads_are_batched_and_keep_fresh_observation_authority() {
    let store = WorkStore::open(":memory:").unwrap();
    let priors = (0..1537)
        .map(|index| {
            (
                format!("path-{index}"),
                PriorPath {
                    is_dir: false,
                    object_id: Some(format!("id-{index}")),
                    revision: Some("r1".into()),
                },
            )
        })
        .collect::<HashMap<_, _>>();
    let current = priors
        .iter()
        .filter(|(path, _)| path.trim_start_matches("path-").parse::<usize>().unwrap() % 5 == 0)
        .map(|(path, prior)| (path.clone(), prior.clone()))
        .collect::<Vec<_>>();
    store.observe_paths(BASELINE_SCOPE, &current, &[]).unwrap();
    let mut fences = (0..1537)
        .filter(|index| index % 2 == 0)
        .map(|index| {
            let id = format!("id-{index}");
            (
                fence_lookup_key(Some(&id), Some("r1")).unwrap(),
                serde_json::json!({"object_id":id,"revision":"r1"}),
            )
        })
        .collect::<Vec<_>>();
    fences.push((
        "unrelated-corrupt-proof".into(),
        serde_json::json!({"unrelated":true}),
    ));
    store.observe_paths(FENCE_SCOPE, &fences, &[]).unwrap();
    let work = CfapiWork::new(
        root(),
        uuid::Uuid::new_v4(),
        store.clone(),
        RemoteAppliedTracker::default(),
    )
    .unwrap();
    let expected = (0..1537)
        .filter(|index| index % 2 == 0 && index % 5 != 0)
        .map(|index| format!("path-{index}"))
        .collect::<HashSet<_>>();
    assert_eq!(
        work.superseded_namespace_observations(priors.iter())
            .unwrap(),
        expected
    );
    store
        .observe_paths(
            FENCE_SCOPE,
            &[(
                fence_lookup_key(Some("id-1"), Some("r1")).unwrap(),
                serde_json::json!({"corrupt":true}),
            )],
            &[],
        )
        .unwrap();
    assert!(
        work.superseded_namespace_observations(priors.iter())
            .is_err(),
        "selected obsolete-observation proof cannot be silently ignored"
    );
}

#[test]
fn a_fence_query_cannot_exceed_its_bounded_working_set() {
    let work = CfapiWork::new(
        root(),
        uuid::Uuid::new_v4(),
        WorkStore::open(":memory:").unwrap(),
        RemoteAppliedTracker::default(),
    )
    .unwrap();
    assert!(
        work.read_fence_batch(vec!["key".into(); MAX_FENCE_READ_KEYS + 1])
            .is_err()
    );
    assert!(work.read_fence_batch(Vec::new()).unwrap().local.is_empty());
}
