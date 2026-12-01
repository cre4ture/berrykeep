use super::*;
use crate::sync_work::{WorkResult, WorkStore, now_ms};

const CHILD: &str = "a/b/c.txt";
const SCOPE: &str = "folder-materialization";

struct Fixture {
    state: StartupStateStore,
    journal: WorkStore,
    backend: RecordingBackend,
    options: FolderAgentRuntimeOptions,
    client: BerryKeepClient,
    scope: PathScope,
    local: LocalTreeState,
    suppressed: BTreeMap<String, LocalEntryState>,
    index: RemoteTreeIndex,
    snapshot: SyncSnapshot,
}

impl Fixture {
    fn new(matching: bool) -> Self {
        let root = crate::test_support::test_root();
        let scope = PathScope::new(None);
        let state = StartupStateStore::new_with_state_root(
            &root,
            &scope,
            "http://127.0.0.1:1",
            &root.join("state"),
        );
        let file = LocalEntryState {
            kind: LocalEntryKind::File,
            size_bytes: 7,
            modified_unix_ms: 0,
        };
        state
            .upsert_baseline_entry_with_hash("unrelated", &file, Some("unrelated-hash"))
            .unwrap();
        let mut backend = RecordingBackend::default();
        if matching {
            backend.local_entries.insert(CHILD.into(), file);
            for path in ["a", "a/b"] {
                backend.local_entries.insert(
                    path.into(),
                    LocalEntryState {
                        kind: LocalEntryKind::Directory,
                        size_bytes: 0,
                        modified_unix_ms: 0,
                    },
                );
            }
        }
        let local = backend.local_entries.clone();
        let mut options = test_runtime_options();
        options.run_once = false;
        Self {
            state,
            journal: WorkStore::open(root.join("work.sqlite")).unwrap(),
            backend,
            options,
            client: BerryKeepClient::from_direct_base_url("http://127.0.0.1:1"),
            scope,
            local,
            suppressed: BTreeMap::new(),
            index: RemoteTreeIndex::default(),
            snapshot: SyncSnapshot {
                local: vec![],
                remote: vec![sync_core::NamespaceEntry::file(
                    CHILD,
                    "r1",
                    format!("fingerprint-{CHILD}"),
                )],
            },
        }
    }

    fn apply(&mut self, track_local: bool) -> Result<RemoteApplyOutcome> {
        apply_remote_snapshot_with_journal(
            &self.journal,
            &mut self.backend,
            &self.options,
            &self.client,
            &self.snapshot,
            track_local.then_some(&mut self.local),
            Some(&[CHILD.into()]),
            None,
            None,
            Some(&self.state),
            &self.scope,
            &mut self.suppressed,
            &mut self.index,
            None,
            None,
        )
    }
}

#[test]
fn implicit_parent_baselines_survive_restart_and_guard_later_children() {
    for matching in [false, true] {
        for track_local in [false, true] {
            let mut fixture = Fixture::new(matching);
            let outcome = fixture.apply(track_local).unwrap();
            assert_eq!(outcome.downloaded_file_count, usize::from(!matching));
            assert_eq!(fixture.journal.status(SCOPE).unwrap().completed, 1);
            // Load from a fresh connection, before any local scan or whole-tree rewrite.
            let baseline = fixture.state.load_local_baseline().unwrap();
            for parent in ["a", "a/b"] {
                assert_eq!(
                    baseline.get(parent).map(|entry| entry.kind.clone()),
                    Some(LocalEntryKind::Directory)
                );
            }
            assert!(baseline.contains_key(CHILD));
            assert_eq!(
                fixture.state.load_local_baseline_hashes().unwrap()["unrelated"],
                "unrelated-hash"
            );
            let restarted = startup_baseline_state_from_remote_index(
                &baseline,
                &fixture.index,
                &BTreeSet::new(),
            );
            assert_eq!(
                restarted.len(),
                3,
                "startup must retain implicit parents without inventing remote markers"
            );
            assert_eq!(restarted["a/b"].kind, LocalEntryKind::Directory);
            assert!(fixture.index.directories.is_empty());
            fixture.local = restarted;

            remove_local_state_path_and_descendants(&mut fixture.backend.local_entries, "a/b");
            fixture.backend.local_entries.insert(
                "a/b".into(),
                LocalEntryState {
                    kind: LocalEntryKind::File,
                    size_bytes: 99,
                    modified_unix_ms: 10,
                },
            );
            fixture.backend.operations.clear();
            fixture.snapshot.remote[0] = sync_core::NamespaceEntry::file(CHILD, "r2", "changed");
            fixture.apply(track_local).unwrap();
            assert_eq!(fixture.journal.status(SCOPE).unwrap().conflicts, 1);
            assert_eq!(
                fixture.backend.local_entries["a/b"].kind,
                LocalEntryKind::File
            );
            assert!(
                fixture.backend.operations.is_empty(),
                "a child update cannot replace the user's ancestor"
            );
        }
    }
}

#[test]
fn implicit_parent_baseline_failure_retries_before_acknowledging_materialization() {
    let mut fixture = Fixture::new(false);
    let connection = rusqlite::Connection::open(&fixture.state.path).unwrap();
    connection
        .execute_batch(
            "CREATE TRIGGER fail_parent BEFORE INSERT ON baseline_entries
        WHEN NEW.path='a/b' BEGIN SELECT RAISE(ABORT,'simulated parent baseline failure'); END;",
        )
        .unwrap();
    fixture.apply(true).unwrap();
    let status = fixture.journal.status(SCOPE).unwrap();
    assert_eq!(status.completed, 0);
    assert_eq!(status.pending, 1);
    let baseline = fixture.state.load_local_baseline().unwrap();
    assert!(baseline.contains_key(CHILD));
    assert!(
        !baseline.contains_key("a"),
        "parent writes must roll back together"
    );
    connection
        .execute_batch("DROP TRIGGER fail_parent")
        .unwrap();
    drop(connection);
    // Make the retained retry eligible without another snapshot or wall-clock sleep.
    let lease = fixture
        .journal
        .claim_next(SCOPE, now_ms() + 10_000, 120_000)
        .unwrap()
        .unwrap();
    fixture
        .journal
        .finish(&lease, WorkResult::Retry("baseline repaired".into()), 0)
        .unwrap();
    let outcome = materialization::drain_remote_work(
        &fixture.journal,
        &mut fixture.backend,
        &fixture.options,
        &fixture.client,
        Some(&mut fixture.local),
        Some(&fixture.state),
        &fixture.scope,
        &mut fixture.suppressed,
        &mut fixture.index,
        None,
        None,
    )
    .unwrap();
    assert_eq!(outcome.completed_work_count, 1);
    assert_eq!(
        outcome.downloaded_file_count, 0,
        "retry should recognize the already downloaded bytes"
    );
    let baseline = fixture.state.load_local_baseline().unwrap();
    assert_eq!(baseline["a/b"].kind, LocalEntryKind::Directory);
    assert_eq!(fixture.journal.status(SCOPE).unwrap().completed, 1);
}
