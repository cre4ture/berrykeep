use super::*;

fn queued(index: usize) -> PlannedWork {
    let mut job = PlannedWork::new(
        format!("blocked-{index:05}"),
        format!("directory-children:blocked-{index:05}"),
        serde_json::to_value(Materialization {
            actions: (0..32)
                .map(|child| CfapiAction::EnsureDirectory {
                    path: format!("blocked-{index:05}/child-{child}"),
                    object_id: None,
                    remote_version: None,
                })
                .collect(),
            availability: ContentAvailability::MetadataOnly,
        })
        .unwrap(),
    );
    job.depends_on.push("not-ready".into());
    job
}

#[test]
fn stable_drain_batches_and_single_key_enqueue_growth_do_not_reclassify_the_pending_tree() {
    let work = CfapiWork::new(
        root(),
        uuid::Uuid::new_v4(),
        WorkStore::open(":memory:").unwrap(),
        RemoteAppliedTracker::default(),
    )
    .unwrap();
    work.persist_prior(
        &HashMap::new(),
        &(0..20_000)
            .map(|index| {
                (
                    format!("unrelated-{index}"),
                    PriorPath {
                        is_dir: false,
                        object_id: Some(format!("unrelated-id-{index}")),
                        revision: Some("r1".into()),
                    },
                )
            })
            .chain(std::iter::once((
                "blocked-branch".into(),
                PriorPath {
                    is_dir: false,
                    object_id: Some("blocked-id".into()),
                    revision: Some("r1".into()),
                },
            )))
            .collect(),
    )
    .unwrap();
    work.store
        .enqueue(
            LOCAL_SCOPE,
            &[PlannedWork::new(
                "blocked-id",
                "blocked-id",
                serde_json::json!({"future":true,"path":"blocked-branch"}),
            )],
        )
        .unwrap();
    let mut jobs = (0..256).map(queued).collect::<Vec<_>>();
    for index in 0..32 {
        jobs.push(PlannedWork::new(
            format!("directory:ready-{index:05}"),
            format!("path:ready-{index:05}"),
            serde_json::to_value(Materialization {
                actions: vec![CfapiAction::EnsureDirectory {
                    path: format!("ready-{index:05}"),
                    object_id: None,
                    remote_version: None,
                }],
                availability: ContentAvailability::MetadataOnly,
            })
            .unwrap(),
        ));
    }
    work.store.enqueue(MATERIALIZATION_SCOPE, &jobs).unwrap();
    for _ in 0..4 {
        work.drain_materialization().unwrap();
    }
    assert_eq!(
        work.store.status(MATERIALIZATION_SCOPE).unwrap().completed,
        32
    );
    assert_eq!(work.schema_classification_reads(MATERIALIZATION_SCOPE), 288);
    for index in 256..288 {
        work.store
            .enqueue(MATERIALIZATION_SCOPE, &[queued(index)])
            .unwrap();
        work.journal_protection().unwrap();
    }
    assert_eq!(
        work.schema_classification_reads(MATERIALIZATION_SCOPE),
        320,
        "enqueue growth decodes only each changed key, not all pending payloads"
    );
    assert!(
        work.baseline.lock().unwrap().indexed_visits() < 5_000,
        "bounded unknown reservations must not traverse 20k unrelated namespace entries per batch"
    );
}

#[test]
fn cached_classification_tracks_resource_payload_changes_cancel_and_same_payload_reactivation() {
    let directory = root();
    let store = WorkStore::open(directory.join("journal.sqlite")).unwrap();
    let work = CfapiWork::new(
        directory,
        uuid::Uuid::new_v4(),
        store,
        RemoteAppliedTracker::default(),
    )
    .unwrap();
    let old = PlannedWork::new("bad", "path:old", serde_json::json!({"future":true}));
    work.store
        .enqueue(MATERIALIZATION_SCOPE, std::slice::from_ref(&old))
        .unwrap();
    assert!(
        work.journal_protection()
            .unwrap()
            .unknown
            .blocks("old", None)
    );
    let control = WorkStore::open(work.store.path()).unwrap();
    control
        .enqueue(
            MATERIALIZATION_SCOPE,
            &[PlannedWork::new(
                "bad",
                "path:new",
                serde_json::json!({"future":2}),
            )],
        )
        .unwrap();
    let view = work.journal_protection().unwrap();
    assert!(view.unknown.blocks("new", None));
    assert!(!view.unknown.blocks("old", None));
    work.store.cancel(MATERIALIZATION_SCOPE, "bad").unwrap();
    assert!(
        !work
            .journal_protection()
            .unwrap()
            .unknown
            .blocks("new", None)
    );
    work.store
        .enqueue(MATERIALIZATION_SCOPE, std::slice::from_ref(&old))
        .unwrap();
    assert!(
        work.journal_protection()
            .unwrap()
            .unknown
            .blocks("old", None)
    );
    let lease = work
        .store
        .claim_next(MATERIALIZATION_SCOPE, now_ms(), 120_000)
        .unwrap()
        .unwrap();
    work.store
        .finish(&lease, WorkResult::Complete, now_ms())
        .unwrap();
    assert!(
        !work
            .journal_protection()
            .unwrap()
            .unknown
            .blocks("old", None)
    );
    work.store
        .rearm_completed(MATERIALIZATION_SCOPE, "bad")
        .unwrap();
    assert!(
        work.journal_protection()
            .unwrap()
            .unknown
            .blocks("old", None)
    );
}

#[test]
fn a_control_commit_during_classification_is_reloaded_instead_of_adopting_a_later_stamp() {
    use std::sync::{OnceLock, mpsc};
    type PauseChannels = (mpsc::Sender<()>, mpsc::Receiver<()>);
    static PAUSE: OnceLock<Mutex<Option<PauseChannels>>> = OnceLock::new();
    #[derive(serde::Deserialize)]
    struct Probe {
        #[serde(default)]
        future: bool,
    }
    impl journal::JournalPayload for Probe {
        fn validate(&self, _: &PlannedWork) -> Result<()> {
            let pause = PAUSE.get_or_init(Mutex::default).lock().unwrap().take();
            if let Some((entered, release)) = pause {
                entered.send(()).unwrap();
                release.recv().unwrap();
            }
            anyhow::ensure!(!self.future, "future schema");
            Ok(())
        }
    }
    let directory = root();
    let work = CfapiWork::new(
        directory.clone(),
        uuid::Uuid::new_v4(),
        WorkStore::open(directory.join("journal.sqlite")).unwrap(),
        RemoteAppliedTracker::default(),
    )
    .unwrap();
    work.store
        .enqueue(
            MATERIALIZATION_SCOPE,
            &[PlannedWork::new(
                "first",
                "path:first",
                serde_json::json!({"future":false}),
            )],
        )
        .unwrap();
    let control = WorkStore::open(work.store.path()).unwrap();
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    *PAUSE.get_or_init(Mutex::default).lock().unwrap() = Some((entered_tx, release_rx));
    let worker = work.clone();
    let inspection =
        std::thread::spawn(move || worker.unknown_rows::<Probe>(MATERIALIZATION_SCOPE));
    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    control
        .enqueue(
            MATERIALIZATION_SCOPE,
            &[PlannedWork::new(
                "changed",
                "path:new",
                serde_json::json!({"future":true}),
            )],
        )
        .unwrap();
    release_tx.send(()).unwrap();
    let unknown = inspection.join().unwrap().unwrap();
    assert_eq!(unknown.len(), 1);
    assert_eq!(unknown[0].job.key, "changed");
    assert_eq!(
        work.unknown_rows::<Probe>(MATERIALIZATION_SCOPE)
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        work.schema_classification_reads(MATERIALIZATION_SCOPE),
        3,
        "discard the first stale one-row classification and re-read both current rows"
    );
}

#[test]
fn actual_uploads_with_a_growing_valid_receipt_backlog_classify_only_new_envelopes() {
    struct Uploads(std::sync::atomic::AtomicUsize);
    impl Uploader for Uploads {
        fn upload_reader(
            &self,
            _: &str,
            _: &mut dyn std::io::Read,
            _: u64,
        ) -> Result<crate::runtime::UploadReceipt> {
            anyhow::bail!("unexpected unguarded upload")
        }
        fn upload_reader_for_object(
            &self,
            path: &str,
            _: Option<&str>,
            _: Option<&str>,
            _: &mut dyn std::io::Read,
            _: u64,
        ) -> Result<crate::runtime::UploadReceipt> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(crate::runtime::UploadReceipt {
                object_id: Some(format!("object-{path}")),
                remote_version: Some("r1".into()),
                in_sync_content_fingerprint: None,
            })
        }
    }
    let work = CfapiWork::new(
        root(),
        uuid::Uuid::new_v4(),
        WorkStore::open(":memory:").unwrap(),
        RemoteAppliedTracker::default(),
    )
    .unwrap();
    let inner = Arc::new(Uploads(std::sync::atomic::AtomicUsize::new(0)));
    let uploader = JournaledUploader {
        work: work.clone(),
        inner: inner.clone(),
    };
    for index in 0..128 {
        uploader
            .upload_reader_for_object(&format!("upload-{index}"), None, None, &mut &b"x"[..], 1)
            .unwrap();
        assert!(
            work.protected_paths().unwrap().is_empty(),
            "valid pending receipts retain accepted baseline/CAS checks without becoming global namespace reservations"
        );
    }
    assert_eq!(inner.0.load(std::sync::atomic::Ordering::SeqCst), 128);
    assert_eq!(work.store.status(RECEIPT_SCOPE).unwrap().pending, 128);
    assert_eq!(
        work.schema_classification_reads(RECEIPT_SCOPE),
        128,
        "per-file uploads must not re-decode all previous accepted receipts"
    );
}
