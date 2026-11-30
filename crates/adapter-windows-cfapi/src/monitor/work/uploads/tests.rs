use super::*;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc,
};
use std::time::Duration;

fn work() -> CfapiWork {
    let root = std::env::temp_dir().join(format!(
        "berrykeep-upload-cancellation-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&root).unwrap();
    CfapiWork::new(
        root,
        uuid::Uuid::new_v4(),
        WorkStore::open(":memory:").unwrap(),
        RemoteAppliedTracker::default(),
    )
    .unwrap()
}

#[test]
fn stale_absence_scan_preserves_new_file_and_directory_uploads_before_claim() {
    for is_dir in [false, true] {
        let work = work();
        let stale_scan = HashMap::new();
        let key = if is_dir { "new-entry/" } else { "new-entry" };
        let path = work.root.join("new-entry");
        if is_dir {
            std::fs::create_dir(&path).unwrap();
        } else {
            std::fs::write(&path, b"local").unwrap();
        }
        work.enqueue_upload(key, None, None, 5).unwrap();
        work.cancel_missing_uploads(&stale_scan).unwrap();
        let lease = work
            .store
            .claim_key(UPLOAD_SCOPE, key, now_ms(), 120_000)
            .unwrap()
            .expect("file created after scan must retain its queued upload");
        assert!(
            work.store
                .finish(&lease, WorkResult::Complete, now_ms())
                .unwrap()
        );
        assert!(
            work.store
                .claim_key(UPLOAD_SCOPE, key, now_ms(), 120_000)
                .unwrap()
                .is_none()
        );
    }
}

#[test]
fn upload_cancellation_requires_confirmed_absence_and_preserves_metadata_errors() {
    let work = work();
    // An invalid native path produces a deterministic metadata error without
    // relying on the user's ACLs. Any error other than proven absence must defer.
    let unknown = "unknown\0entry";
    assert!(sync_agent_core::local_entry_state_for_path(&work.root, unknown).is_err());
    std::fs::write(work.root.join("replaced-parent"), b"file").unwrap();
    for key in ["missing", "replaced-parent/old-child", unknown] {
        work.enqueue_upload(key, None, None, 5).unwrap();
    }
    work.cancel_missing_uploads(&HashMap::new()).unwrap();
    let remaining = work.store.work(UPLOAD_SCOPE).unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].key, unknown);
}

#[test]
fn upload_kind_cancellation_rechecks_replacements_under_the_path_gate() {
    for queued_dir in [false, true] {
        let work = work();
        let full = work.root.join("entry");
        let key = if queued_dir { "entry/" } else { "entry" };
        if queued_dir {
            std::fs::write(&full, b"replacement").unwrap();
        } else {
            std::fs::create_dir(&full).unwrap();
        }
        let changed = HashMap::from([(
            "entry".into(),
            snapshot_entry(&work.root, "entry", &full, !queued_dir),
        )]);
        work.enqueue_upload(key, None, None, 5).unwrap();
        work.cancel_missing_uploads(&changed).unwrap();
        assert!(work.pending_uploads().unwrap().is_empty());

        // A newer replacement can restore the queued kind after the scan.
        if queued_dir {
            std::fs::remove_file(&full).unwrap();
            std::fs::create_dir(&full).unwrap();
        } else {
            std::fs::remove_dir(&full).unwrap();
            std::fs::write(&full, b"restored").unwrap();
        }
        work.enqueue_upload(key, None, None, 5).unwrap();
        work.cancel_missing_uploads(&changed).unwrap();
        assert!(work.pending_uploads().unwrap().contains("entry"));
    }
}

struct PausedUploader {
    entered: mpsc::Sender<()>,
    release: Mutex<mpsc::Receiver<()>>,
    transfers: AtomicUsize,
}

impl Uploader for PausedUploader {
    fn upload_reader(
        &self,
        _: &str,
        reader: &mut dyn std::io::Read,
        _: u64,
    ) -> Result<crate::runtime::UploadReceipt> {
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes)?;
        assert_eq!(bytes, b"local upload");
        if self.transfers.fetch_add(1, Ordering::SeqCst) == 0 {
            self.entered.send(()).unwrap();
            self.release
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .unwrap();
        }
        Ok(crate::runtime::UploadReceipt {
            object_id: Some("uploaded-object".into()),
            remote_version: Some("accepted-r2".into()),
            in_sync_content_fingerprint: None,
        })
    }
    fn upload_reader_for_object(
        &self,
        path: &str,
        _: Option<&str>,
        _: Option<&str>,
        reader: &mut dyn std::io::Read,
        length: u64,
    ) -> Result<crate::runtime::UploadReceipt> {
        self.upload_reader(path, reader, length)
    }
}

#[test]
fn stale_scan_cancellation_waits_for_close_upload_and_preserves_its_ack() {
    use crate::close_upload::{
        UploadConcurrencyGate, UploadWorkerContext, process_close_upload_for_test,
    };
    let (root, provider) =
        crate::monitor::tests::registered_monitor_test_sync_root("upload-cancellation-race");
    let stale_scan = HashMap::new();
    std::fs::write(root.root_path.join("a.txt"), b"local upload").unwrap();
    let work = CfapiWork::new(
        root.root_path.clone(),
        provider,
        WorkStore::open(":memory:").unwrap(),
        RemoteAppliedTracker::default(),
    )
    .unwrap();
    let (entered, paused) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let inner = Arc::new(PausedUploader {
        entered,
        release: Mutex::new(resume),
        transfers: AtomicUsize::new(0),
    });
    let worker = Arc::new(UploadWorkerContext {
        sync_root: root.root_path.clone(),
        provider_instance_id: provider,
        runtime: Arc::new(crate::runtime::CfapiRuntime::default()),
        uploader: Arc::new(JournaledUploader {
            inner: inner.clone(),
            work: work.clone(),
        }),
        upload_gate: Arc::new(UploadConcurrencyGate::new(1)),
    });
    let close_worker = worker.clone();
    let close = std::thread::spawn(move || process_close_upload_for_test(&close_worker, "a.txt"));
    paused.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(work.store.status(UPLOAD_SCOPE).unwrap().running, 1);
    let (starting, started) = mpsc::channel();
    let (done, finished) = mpsc::channel();
    let cancel_work = work.clone();
    let cancel = std::thread::spawn(move || {
        starting.send(()).unwrap();
        let result = cancel_work.cancel_missing_uploads(&stale_scan);
        done.send(result).unwrap();
    });
    started.recv_timeout(Duration::from_secs(5)).unwrap();
    let early_completion = finished.recv_timeout(Duration::from_millis(100));
    // Release and join both threads before asserting so a failed regression
    // never leaves a paused callback behind while its native root is removed.
    release.send(()).unwrap();
    let acknowledged = close.join().unwrap();
    cancel.join().unwrap();
    let waited = matches!(early_completion, Err(mpsc::RecvTimeoutError::Timeout));
    let cancellation =
        early_completion.unwrap_or_else(|_| finished.recv_timeout(Duration::from_secs(5)).unwrap());
    cancellation.unwrap();
    assert!(
        waited,
        "absence cancellation must serialize through the entire close finalizer"
    );
    assert!(
        acknowledged,
        "stale absence must not invalidate a successful upload's lease"
    );
    assert_eq!(work.store.status(UPLOAD_SCOPE).unwrap().completed, 1);
    assert!(work.pending_uploads().unwrap().is_empty());
    assert!(
        work.store
            .claim_key(UPLOAD_SCOPE, "a.txt", now_ms(), 120_000)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        inner.transfers.load(Ordering::SeqCst),
        1,
        "the successful close must not be retried"
    );
}
