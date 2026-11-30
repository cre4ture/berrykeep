use super::*;

const TREE: &str = "dir%_[x]";

fn fixture() -> Fixture {
    let mut f = Fixture::new();
    for path in [TREE.to_owned(), format!("{TREE}/nested")] {
        let directory = LocalEntryState {
            kind: LocalEntryKind::Directory,
            size_bytes: 0,
            modified_unix_ms: 1,
        };
        f.backend
            .local_entries
            .insert(path.clone(), directory.clone());
        f.state.upsert_baseline_entry(&path, &directory).unwrap();
        f.index.directories.insert(path);
    }
    for path in [
        format!("{TREE}/old.txt"),
        format!("{TREE}/nested/deep.txt"),
        format!("{TREE}2/keep.txt"),
        "dirZZZx/keep.txt".into(),
    ] {
        f.synced_file(&path);
    }
    f
}

fn assert_subtree_retired(f: &Fixture, replacement: bool) {
    // Each read opens a fresh SQLite connection, before any whole-tree rewrite.
    let baseline = f.state.load_local_baseline().unwrap();
    let hashes = f.state.load_local_baseline_hashes().unwrap();
    assert_eq!(baseline.contains_key(TREE), replacement);
    assert_eq!(hashes.contains_key(TREE), replacement);
    for path in [
        format!("{TREE}/old.txt"),
        format!("{TREE}/nested"),
        format!("{TREE}/nested/deep.txt"),
    ] {
        assert!(!baseline.contains_key(&path), "stale baseline {path}");
        assert!(!hashes.contains_key(&path), "stale hash {path}");
    }
    for path in [format!("{TREE}2/keep.txt"), "dirZZZx/keep.txt".into()] {
        assert!(baseline.contains_key(&path), "unrelated baseline {path}");
        assert_eq!(hashes[&path], format!("fingerprint-{path}"));
        assert!(f.backend.local_entries.contains_key(&path));
    }
    if replacement {
        assert_eq!(baseline[TREE].kind, LocalEntryKind::File);
        assert_eq!(hashes[TREE], "replacement-hash");
    }
}

#[test]
fn parent_only_remote_delete_retires_durable_descendants_and_hashes() {
    let mut f = fixture();
    let outcome = f.apply(vec![], &[TREE.into()]).unwrap();
    assert_eq!(outcome.removed_local_path_count, 1);
    assert_subtree_retired(&f, false);
    // A delayed absence cannot remove an unsynced local recreation using old evidence.
    let child = format!("{TREE}/old.txt");
    f.backend.local_entries.insert(
        TREE.into(),
        LocalEntryState {
            kind: LocalEntryKind::Directory,
            size_bytes: 0,
            modified_unix_ms: 2,
        },
    );
    f.backend.local_entries.insert(
        child.clone(),
        LocalEntryState {
            kind: LocalEntryKind::File,
            size_bytes: 7,
            modified_unix_ms: 1,
        },
    );
    f.apply(vec![], std::slice::from_ref(&child)).unwrap();
    assert!(f.backend.local_entries.contains_key(&child));
}

#[test]
fn directory_to_file_download_replaces_durable_subtree_and_hashes() {
    let mut f = fixture();
    let outcome = f
        .apply(
            vec![sync_core::NamespaceEntry::file(
                TREE,
                "r2",
                "replacement-hash",
            )],
            &[TREE.into()],
        )
        .unwrap();
    assert_eq!(outcome.downloaded_file_count, 1);
    assert_subtree_retired(&f, true);
}

#[test]
fn matching_download_recovery_retires_old_subtree_without_downloading_again() {
    let mut f = fixture();
    // The file effect succeeded, but its baseline transaction rolled back.
    remove_local_state_path_and_descendants(&mut f.backend.local_entries, TREE);
    f.backend.local_entries.insert(
        TREE.into(),
        LocalEntryState {
            kind: LocalEntryKind::File,
            size_bytes: 7,
            modified_unix_ms: 2,
        },
    );
    f.backend
        .fingerprints
        .insert(TREE.into(), "replacement-hash".into());
    let outcome = f
        .apply(
            vec![sync_core::NamespaceEntry::file(
                TREE,
                "r2",
                "replacement-hash",
            )],
            &[TREE.into()],
        )
        .unwrap();
    assert_eq!(outcome.downloaded_file_count, 0);
    assert_subtree_retired(&f, true);
}

#[test]
fn failed_removal_or_download_preserves_entire_durable_baseline() {
    for download in [false, true] {
        let mut f = fixture();
        let baseline = f.state.load_local_baseline().unwrap();
        let hashes = f.state.load_local_baseline_hashes().unwrap();
        let entries = if download {
            f.backend.fail_download_for = Some(TREE.into());
            vec![sync_core::NamespaceEntry::file(
                TREE,
                "r2",
                "replacement-hash",
            )]
        } else {
            f.backend.fail_remove = true;
            vec![]
        };
        f.apply(entries, &[TREE.into()]).unwrap();
        assert_eq!(f.state.load_local_baseline().unwrap(), baseline);
        assert_eq!(f.state.load_local_baseline_hashes().unwrap(), hashes);
        assert_eq!(f.journal.status(SCOPE).unwrap().pending, 1);
    }
}

#[test]
fn downloaded_file_baseline_rolls_back_subtree_removal_if_replacement_is_invalid() {
    let f = fixture();
    let baseline = f.state.load_local_baseline().unwrap();
    let hashes = f.state.load_local_baseline_hashes().unwrap();
    let invalid = LocalEntryState {
        kind: LocalEntryKind::File,
        size_bytes: u64::MAX,
        modified_unix_ms: 1,
    };
    assert!(
        f.state
            .replace_baseline_file(TREE, &invalid, Some("new"))
            .is_err()
    );
    assert_eq!(f.state.load_local_baseline().unwrap(), baseline);
    assert_eq!(f.state.load_local_baseline_hashes().unwrap(), hashes);
}

#[test]
fn already_absent_directory_removal_retires_stale_durable_descendants() {
    let mut f = fixture();
    remove_local_state_path_and_descendants(&mut f.backend.local_entries, TREE);
    remove_local_path_with_logging(
        &mut f.backend,
        &f.options,
        TREE,
        TREE,
        Some(&f.state),
        None,
        None,
    )
    .unwrap();
    assert_subtree_retired(&f, false);
}

#[test]
fn successful_download_without_hash_discards_previous_content_evidence() {
    let mut f = Fixture::new();
    f.synced_file("file");
    let mut remote = sync_core::NamespaceEntry::file("file", "r2", "new-hash");
    remote.content_hash = None;
    remote.content_fingerprint = None;
    let outcome = f.apply(vec![remote], &["file".into()]).unwrap();
    assert_eq!(outcome.downloaded_file_count, 1);
    assert!(f.state.load_local_baseline().unwrap().contains_key("file"));
    assert!(
        !f.state
            .load_local_baseline_hashes()
            .unwrap()
            .contains_key("file")
    );
}
