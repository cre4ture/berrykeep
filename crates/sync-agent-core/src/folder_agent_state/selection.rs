//! Exact baseline context and literal descendant ranges for incremental planning.
use super::*;
use std::collections::BTreeSet;

const SELECTED_BASELINE_SQL: &str = "
    SELECT e.path,e.kind,e.size_bytes,e.modified_unix_ms,e.content_hash
    FROM json_each(?1) requested CROSS JOIN baseline_entries e
    WHERE e.path=requested.value
    UNION
    SELECT e.path,e.kind,e.size_bytes,e.modified_unix_ms,e.content_hash
    FROM json_each(?2) requested CROSS JOIN baseline_entries root CROSS JOIN baseline_entries e
    WHERE root.path=requested.value AND root.kind=1
    AND e.path>=requested.value||'/' AND e.path<requested.value||'0'";

impl StartupStateStore {
    /// Include exact path context and descendants only of known directory roots.
    /// Binary ranges treat wildcard characters literally and use the path index.
    pub(crate) fn load_local_baseline_selection(
        &self,
        exact: &[String],
        subtrees: &[String],
    ) -> Result<(LocalTreeState, BTreeMap<String, String>)> {
        let connection = self.sqlite_connection()?;
        read_rows(
            &mut connection.prepare(SELECTED_BASELINE_SQL)?,
            params![
                serde_json::to_string(&exact.iter().collect::<BTreeSet<_>>())?,
                serde_json::to_string(&subtrees.iter().collect::<BTreeSet<_>>())?,
            ],
        )
    }
}

pub(super) fn read_rows(
    statement: &mut rusqlite::Statement<'_>,
    params: impl rusqlite::Params,
) -> Result<(LocalTreeState, BTreeMap<String, String>)> {
    let rows = statement.query_map(params, |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, i64>(1)?,
            row.get::<_, i64>(2)?,
            row.get::<_, i64>(3)?,
            row.get::<_, Option<String>>(4)?,
        ))
    })?;
    let mut entries = LocalTreeState::new();
    let mut hashes = BTreeMap::new();
    for row in rows {
        let (path, kind, size, modified, hash) =
            row.context("failed to decode sqlite baseline row")?;
        let kind = match kind {
            0 => LocalEntryKind::File,
            1 => LocalEntryKind::Directory,
            _ => bail!("invalid kind code in sqlite baseline for path={path}"),
        };
        let size_bytes = u64::try_from(size)
            .with_context(|| format!("invalid size in sqlite baseline for path={path}"))?;
        let modified_unix_ms = u128::try_from(modified)
            .with_context(|| format!("invalid mtime in sqlite baseline for path={path}"))?;
        if kind == LocalEntryKind::File
            && let Some(hash) = hash.filter(|hash| !hash.is_empty())
        {
            hashes.insert(path.clone(), hash);
        }
        entries.insert(
            path,
            LocalEntryState {
                kind,
                size_bytes,
                modified_unix_ms,
            },
        );
    }
    Ok((entries, hashes))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn baseline_selection_uses_literal_indexed_ranges_and_ignores_unselected_rows() {
        let root = crate::test_support::test_root();
        let state = StartupStateStore::new_with_state_root(
            &root,
            &PathScope::new(None),
            "server",
            &root.join("state"),
        );
        let directory = LocalEntryState {
            kind: LocalEntryKind::Directory,
            size_bytes: 0,
            modified_unix_ms: 1,
        };
        let file = LocalEntryState {
            kind: LocalEntryKind::File,
            size_bytes: 7,
            modified_unix_ms: 2,
        };
        for path in ["dir%_[x]", "dir%_[x]/nested"] {
            state.upsert_baseline_entry(path, &directory).unwrap();
        }
        for path in [
            "dir%_[x]/nested/file",
            "dir-match",
            "file-root",
            "file-root/obsolete",
            "corrupt",
        ] {
            state
                .upsert_baseline_entry_with_hash(path, &file, Some("hash"))
                .unwrap();
        }
        let connection = state.sqlite_connection().unwrap();
        connection
            .execute(
                "UPDATE baseline_entries SET kind=9 WHERE path IN ('corrupt','file-root/obsolete')",
                [],
            )
            .unwrap();
        let exact = vec!["dir%_[x]".into(), "dir%_[x]".into(), "missing".into()];
        let subtrees = vec![
            "dir%_[x]".into(),
            "dir%_[x]/nested".into(),
            "file-root".into(),
        ];
        let (entries, hashes) = state
            .load_local_baseline_selection(&exact, &subtrees)
            .unwrap();
        assert_eq!(
            entries.keys().cloned().collect::<Vec<_>>(),
            vec!["dir%_[x]", "dir%_[x]/nested", "dir%_[x]/nested/file"]
        );
        assert_eq!(
            hashes,
            BTreeMap::from([("dir%_[x]/nested/file".into(), "hash".into())])
        );
        assert!(
            state
                .load_local_baseline_selection(&["corrupt".into()], &[])
                .is_err()
        );
        let plan = connection
            .prepare(&format!("EXPLAIN QUERY PLAN {SELECTED_BASELINE_SQL}"))
            .unwrap()
            .query_map(params!["[]", "[]"], |row| row.get::<_, String>(3))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert!(
            plan.iter()
                .any(|line| line.contains("SEARCH e USING INDEX") && line.contains("path=?")),
            "{plan:?}"
        );
        assert!(
            plan.iter().any(|line| line.contains("SEARCH e USING INDEX")
                && line.contains("path>?")
                && line.contains("path<?")),
            "{plan:?}"
        );
        assert!(!plan.iter().any(|line| line.contains("SCAN e")), "{plan:?}");
    }
}
