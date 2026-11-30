use super::*;
use crate::sync_work::{WorkResult, WorkStore, now_ms};

const SCOPE: &str = "folder-materialization";

struct Fixture {
    state: StartupStateStore,
    journal: WorkStore,
    backend: RecordingBackend,
    options: FolderAgentRuntimeOptions,
    scope: PathScope,
    index: RemoteTreeIndex,
}

impl Fixture {
    fn new() -> Self {
        let root = crate::test_support::test_root();
        let scope = PathScope::new(None);
        let state = StartupStateStore::new_with_state_root(
            &root,
            &scope,
            "http://127.0.0.1:1",
            &root.join("state"),
        );
        let mut options = test_runtime_options();
        options.run_once = false;
        Self {
            state,
            journal: WorkStore::open(root.join("work.sqlite")).unwrap(),
            backend: RecordingBackend::default(),
            options,
            scope,
            index: RemoteTreeIndex::default(),
        }
    }

    fn apply(
        &mut self,
        entries: Vec<sync_core::NamespaceEntry>,
        changed: &[String],
    ) -> Result<RemoteApplyOutcome> {
        apply_remote_snapshot_with_journal(
            &self.journal,
            &mut self.backend,
            &self.options,
            &BerryKeepClient::from_direct_base_url("http://127.0.0.1:1"),
            &SyncSnapshot {
                local: vec![],
                remote: entries,
            },
            None,
            Some(changed),
            None,
            None,
            Some(&self.state),
            &self.scope,
            &mut BTreeMap::new(),
            &mut self.index,
            None,
            None,
        )
    }

    fn synced_file(&mut self, path: &str) {
        let entry = LocalEntryState {
            kind: LocalEntryKind::File,
            size_bytes: 7,
            modified_unix_ms: 1,
        };
        self.backend
            .local_entries
            .insert(path.into(), entry.clone());
        self.state
            .upsert_baseline_entry_with_hash(path, &entry, Some(&format!("fingerprint-{path}")))
            .unwrap();
        self.index.files.insert(path.into());
    }
}

#[test]
fn completed_delete_does_not_hide_a_later_deletion_of_a_synced_recreation() {
    for synced in [true, false] {
        let mut f = Fixture::new();
        f.synced_file("item");
        f.apply(vec![], &["item".into()]).unwrap();
        assert!(!f.backend.local_entries.contains_key("item"));
        if synced {
            f.synced_file("item");
        } else {
            f.backend.local_entries.insert(
                "item".into(),
                LocalEntryState {
                    kind: LocalEntryKind::File,
                    size_bytes: 7,
                    modified_unix_ms: 1,
                },
            );
        }
        f.apply(vec![], &["item".into()]).unwrap();
        assert_eq!(
            f.backend.local_entries.contains_key("item"),
            !synced,
            "a new remote deletion must apply to a synced recreation, while a delayed echo preserves an unsynced one"
        );
        assert!(
            f.journal.all_work(SCOPE).unwrap().is_empty(),
            "consumed absence is not current desired work"
        );
    }
}

#[test]
fn incremental_child_update_ignores_unrelated_completed_work_and_baselines() {
    let mut f = Fixture::new();
    let snapshot = SyncSnapshot {
        local: vec![],
        remote: vec![sync_core::NamespaceEntry::directory("unrelated")],
    };
    let plan = folder_materialization_plan(&snapshot, &f.scope, None, &f.index, &[]).unwrap();
    f.journal.reconcile(SCOPE, &plan).unwrap();
    let lease = f
        .journal
        .claim_next(SCOPE, now_ms(), 120_000)
        .unwrap()
        .unwrap();
    f.journal
        .finish(&lease, WorkResult::Complete, now_ms())
        .unwrap();
    rusqlite::Connection::open(f.journal.path())
        .unwrap()
        .execute_batch("UPDATE sync_work SET payload='unrelated malformed history'")
        .unwrap();
    f.synced_file("unrelated-baseline");
    rusqlite::Connection::open(&f.state.path)
        .unwrap()
        .execute_batch("UPDATE baseline_entries SET kind=9 WHERE path='unrelated-baseline'")
        .unwrap();
    f.apply(
        vec![sync_core::NamespaceEntry::file(
            "new/child",
            "r1",
            "fingerprint-new/child",
        )],
        &["new/child".into()],
    )
    .unwrap();
    assert!(f.backend.local_entries.contains_key("new/child"));
    assert_eq!(
        f.journal.status(SCOPE).unwrap().completed,
        2,
        "unrelated desired completion stays intact"
    );
}

#[test]
fn an_unchanged_pending_parent_remains_a_dependency_of_a_new_child() {
    let mut f = Fixture::new();
    let parent = sync_core::NamespaceEntry::directory("parent");
    let snapshot = SyncSnapshot {
        local: vec![],
        remote: vec![parent.clone()],
    };
    let plan = folder_materialization_plan(&snapshot, &f.scope, None, &f.index, &[]).unwrap();
    f.journal.reconcile(SCOPE, &plan).unwrap();
    let lease = f
        .journal
        .claim_next(SCOPE, now_ms(), 120_000)
        .unwrap()
        .unwrap();
    f.journal
        .finish(
            &lease,
            WorkResult::Conflict("parent choice required".into()),
            now_ms(),
        )
        .unwrap();
    f.apply(
        vec![
            parent,
            sync_core::NamespaceEntry::file("parent/child", "r1", "hash"),
        ],
        &["parent/child".into()],
    )
    .unwrap();
    assert!(!f.backend.local_entries.contains_key("parent/child"));
    assert_eq!(f.journal.status(SCOPE).unwrap().conflicts, 1);
    let child = f
        .journal
        .work_for_resources(SCOPE, &["parent/child".into()])
        .unwrap()
        .remove(0);
    assert_eq!(child.depends_on, vec![lease.work.key]);
    assert_eq!(
        f.journal.conflict_details(SCOPE).unwrap()[0].reason,
        "parent choice required"
    );
}

#[test]
fn complete_kind_change_delta_cancels_old_descendants_without_deleting_the_new_parent() {
    let mut f = Fixture::new();
    let directory = LocalEntryState {
        kind: LocalEntryKind::Directory,
        size_bytes: 0,
        modified_unix_ms: 1,
    };
    f.backend
        .local_entries
        .insert("parent".into(), directory.clone());
    f.state.upsert_baseline_entry("parent", &directory).unwrap();
    f.synced_file("parent/child");
    f.index.directories.insert("parent".into());
    let snapshot = SyncSnapshot {
        local: vec![],
        remote: vec![
            sync_core::NamespaceEntry::directory("parent"),
            sync_core::NamespaceEntry::file("parent/child", "r1", "fingerprint-parent/child"),
        ],
    };
    let plan = folder_materialization_plan(&snapshot, &f.scope, None, &f.index, &[]).unwrap();
    f.journal.reconcile(SCOPE, &plan).unwrap();
    let parent = f
        .journal
        .claim_key(SCOPE, "0:parent", now_ms(), 120_000)
        .unwrap()
        .unwrap();
    f.journal
        .finish(&parent, WorkResult::Complete, now_ms())
        .unwrap();
    f.apply(
        vec![sync_core::NamespaceEntry::file(
            "parent",
            "r2",
            "new-parent-bytes",
        )],
        &["parent".into(), "parent/child".into()],
    )
    .unwrap();
    assert_eq!(f.backend.local_entries["parent"].kind, LocalEntryKind::File);
    assert!(!f.backend.local_entries.contains_key("parent/child"));
    assert!(
        f.journal
            .work_for_resources(SCOPE, &["parent/child".into()])
            .unwrap()
            .is_empty()
    );
    assert_eq!(f.journal.status(SCOPE).unwrap().pending, 0);
    assert_eq!(f.journal.status(SCOPE).unwrap().conflicts, 0);
}

#[test]
fn a_new_explicit_parent_cannot_rearm_an_unchanged_completed_child() {
    let mut f = Fixture::new();
    let child = sync_core::NamespaceEntry::file("parent/child", "r1", "fingerprint-parent/child");
    f.apply(vec![child.clone()], &["parent/child".into()])
        .unwrap();
    let completed = f
        .journal
        .work_for_resources(SCOPE, &["parent/child".into()])
        .unwrap()
        .remove(0);
    assert!(completed.depends_on.is_empty());
    f.backend
        .fingerprints
        .insert("parent/child".into(), "new-local-edit".into());
    let parent = sync_core::NamespaceEntry::directory("parent");
    f.apply(vec![parent.clone(), child.clone()], &["parent".into()])
        .unwrap();
    f.apply(vec![parent, child], &["parent/child".into()])
        .unwrap();
    assert_eq!(
        f.journal.status(SCOPE).unwrap().conflicts,
        0,
        "a dependency-only change cannot rearm an old revision against a newer local edit"
    );
    assert_eq!(
        f.journal
            .work_for_resources(SCOPE, &["parent/child".into()])
            .unwrap(),
        vec![completed]
    );
    assert_eq!(f.backend.fingerprints["parent/child"], "new-local-edit");
}

#[test]
fn a_new_explicit_parent_cannot_authorize_an_existing_child_conflict() {
    let mut f = Fixture::new();
    f.backend.local_entries.insert(
        "parent".into(),
        LocalEntryState {
            kind: LocalEntryKind::Directory,
            size_bytes: 0,
            modified_unix_ms: 1,
        },
    );
    f.backend.local_entries.insert(
        "parent/child".into(),
        LocalEntryState {
            kind: LocalEntryKind::File,
            size_bytes: 7,
            modified_unix_ms: 1,
        },
    );
    let child = sync_core::NamespaceEntry::file("parent/child", "r1", "remote-bytes");
    f.apply(vec![child.clone()], &["parent/child".into()])
        .unwrap();
    let reviewed = f
        .journal
        .conflict_detail(SCOPE, "1:parent/child")
        .unwrap()
        .unwrap();
    assert!(reviewed.work.depends_on.is_empty());
    let parent = sync_core::NamespaceEntry::directory("parent");
    f.apply(vec![parent.clone(), child.clone()], &["parent".into()])
        .unwrap();
    f.apply(vec![parent, child], &["parent/child".into()])
        .unwrap();
    let retained = f
        .journal
        .conflict_detail(SCOPE, "1:parent/child")
        .unwrap()
        .expect("new dependencies cannot authorize a terminal conflict");
    assert_eq!(retained.work, reviewed.work);
    assert_eq!(retained.reason, reviewed.reason);
}
