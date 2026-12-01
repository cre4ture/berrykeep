use super::super::*;
use crate::cfapi_safe_wrap::{local_file_identity, open_read_attributes_file};
use crate::placeholder_metadata::source_proof::PhysicalSourceProof;
use crate::placeholder_metadata::tests::registered_test_sync_root;
use std::io::Read;

fn action(path: &str, revision: &str) -> CfapiAction {
    CfapiAction::EnsurePlaceholder {
        path: path.into(),
        object_id: Some(format!("object-{path}")),
        remote_version: revision.into(),
        remote_content_hash: "hash".into(),
        remote_size: Some(1024),
        remote_content_fingerprint: None,
        remote_modified_at_unix: None,
        remote_media: None,
    }
}

struct RevisionHydrator(Arc<Mutex<Vec<(String, String, String)>>>);
impl Hydrator for RevisionHydrator {
    fn hydrate(&self, path: &str, object_id: &str, revision: &str) -> Result<Vec<u8>> {
        self.0
            .lock()
            .unwrap()
            .push((path.into(), object_id.into(), revision.into()));
        Ok(vec![if revision == "R2" { b'2' } else { b'0' }; 1024])
    }
}

#[test]
fn bound_callback_reads_exact_revision_before_runtime_snapshot_refresh() {
    let (root, provider) = registered_test_sync_root("hydration-bound-revision");
    apply_action_plan(
        &root.root_path,
        &CfapiActionPlan {
            actions: ["b.txt", "edit.txt", "unmapped.txt"]
                .into_iter()
                .map(|path| action(path, "R2"))
                .collect(),
        },
        provider,
        true,
    )
    .unwrap();
    let runtime = Arc::new(CfapiRuntime::from_action_plan(&CfapiActionPlan {
        actions: vec![action("b.txt", "R0"), action("edit.txt", "R0")],
    }));
    let calls = Arc::new(Mutex::new(Vec::new()));
    let registration = SyncRootRegistration::new(
        "hydration-test",
        "Hydration Test",
        &root.root_path,
        uuid::Uuid::new_v4(),
        None,
    );
    let connection = connect_sync_root(
        &registration,
        provider,
        runtime,
        Box::new(RevisionHydrator(calls.clone())),
        Arc::new(DemoUploader),
    )
    .unwrap();
    for path in ["b.txt", "edit.txt", "unmapped.txt"] {
        assert_eq!(
            PhysicalSourceProof::capture(&root.root_path, path)
                .unwrap()
                .unwrap()
                .on_disk_data_size,
            0
        );
        let mut reader = std::fs::OpenOptions::new()
            .read(true)
            .write(path == "edit.txt")
            .open(root.root_path.join(path))
            .unwrap();
        let mut bytes = Vec::new();
        reader
            .read_to_end(&mut bytes)
            .unwrap_or_else(|error| panic!("native cold read {path}: {error}"));
        assert!(
            bytes.iter().all(|byte| *byte == b'2'),
            "bound callback R2 must not hydrate stale path-map R0"
        );
        assert_eq!(bytes.len(), 1024);
    }
    assert!(
        calls
            .lock()
            .unwrap()
            .iter()
            .all(|(path, id, revision)| id == &format!("object-{path}") && revision == "R2")
    );
    for expected in ["b.txt", "edit.txt", "unmapped.txt"] {
        assert!(
            calls
                .lock()
                .unwrap()
                .iter()
                .any(|(path, _, _)| path == expected)
        );
    }
    drop(connection);
}

struct Callback {
    identity: Vec<u8>,
    path: Vec<u16>,
    volume: u32,
    root_id: i64,
    file_id: i64,
}
impl Callback {
    fn capture(root: &Path, relative: &str) -> Self {
        let file = open_read_attributes_file(&root.join(relative)).unwrap();
        let identity = cf_get_placeholder_standard_info_with_identity(&file)
            .unwrap()
            .file_identity()
            .to_vec();
        let (volume, file_id) = local_file_identity(&file).unwrap();
        let root_file = open_read_attributes_file(root).unwrap();
        let (_, root_id) = local_file_identity(&root_file).unwrap();
        let path = crate::cfapi_safe_wrap::namespace_handles::final_handle_name(&file).unwrap();
        Self {
            identity,
            path: path.encode_utf16().chain(Some(0)).collect(),
            volume,
            root_id: root_id as i64,
            file_id: file_id as i64,
        }
    }
    fn info(&self) -> CF_CALLBACK_INFO {
        CF_CALLBACK_INFO {
            StructSize: std::mem::size_of::<CF_CALLBACK_INFO>() as u32,
            VolumeSerialNumber: self.volume,
            SyncRootFileId: self.root_id,
            FileId: self.file_id,
            FileIdentity: self.identity.as_ptr().cast(),
            FileIdentityLength: self.identity.len() as u32,
            NormalizedPath: self.path.as_ptr(),
            ..Default::default()
        }
    }
}

#[test]
fn binding_mismatches_defer_without_hydration_or_cancellation_leaks() {
    let (root, provider) = registered_test_sync_root("hydration-binding-proof");
    apply_action_plan(
        &root.root_path,
        &CfapiActionPlan {
            actions: vec![action("cold.txt", "R2")],
        },
        provider,
        true,
    )
    .unwrap();
    let registration = SyncRootRegistration::new(
        "hydrate-validation",
        "Validation",
        &root.root_path,
        uuid::Uuid::new_v4(),
        None,
    );
    let calls = Arc::new(Mutex::new(Vec::new()));
    let connection = connect_sync_root(
        &registration,
        provider,
        Arc::new(CfapiRuntime::default()),
        Box::new(RevisionHydrator(calls.clone())),
        Arc::new(DemoUploader),
    )
    .unwrap();
    for mismatch in [
        "unbound",
        "malformed",
        "provider",
        "object",
        "revision",
        "identity-path",
        "actual-path",
        "file-id",
        "root-id",
        "volume",
        "admission-file",
        "admission-root",
    ] {
        let mut callback = Callback::capture(&root.root_path, "cold.txt");
        let mut identity = decode_placeholder_file_identity(&callback.identity).unwrap();
        match mismatch {
            "provider" => identity.provider_instance_id = Some(uuid::Uuid::new_v4()),
            "object" => identity.object_id = Some("other-object".into()),
            "revision" => identity.remote_version = Some("R1".into()),
            "identity-path" => identity.path = "other.txt".into(),
            _ => {}
        }
        callback.identity = identity.encoded();
        match mismatch {
            "unbound" => callback.identity = PlaceholderFileIdentity::new("cold.txt").encoded(),
            "malformed" => callback.identity = b"invalid".to_vec(),
            "actual-path" => {
                callback.path = root
                    .root_path
                    .join("other.txt")
                    .as_os_str()
                    .encode_wide()
                    .chain(Some(0))
                    .collect()
            }
            "file-id" => callback.file_id += 1,
            "root-id" => callback.root_id += 1,
            "volume" => callback.volume = callback.volume.wrapping_add(1),
            _ => {}
        }
        let info = callback.info();
        let context = &connection._callback_context;
        let admission = if mismatch == "admission-root" {
            crate::namespace_fetches::NamespaceFetches::for_root(Path::new(
                r"C:\unrelated-fetch-authority-root",
            ))
            .admit(info.FileId as u64)
            .unwrap()
        } else {
            context
                .namespace_fetches
                .admit(info.FileId as u64 + u64::from(mismatch == "admission-file"))
                .unwrap()
        };
        let fetch = FetchDataCallbackParams {
            flags: 0,
            required_file_offset: 0,
            required_length: 1,
            optional_file_offset: 0,
            optional_length: 1,
            last_dehydration_reason: 0,
            last_dehydration_time: 0,
        };
        let cancel = context.register_fetch_cancellation(&info, fetch);
        assert!(
            handle_callback_fetch_data(&info, context, fetch, cancel, &admission).is_some(),
            "{mismatch}"
        );
        assert!(
            context.fetch_cancellations.lock().unwrap().is_empty(),
            "{mismatch}"
        );
        assert!(calls.lock().unwrap().is_empty(), "{mismatch}");
        assert_eq!(
            PhysicalSourceProof::capture(&root.root_path, "cold.txt")
                .unwrap()
                .unwrap()
                .on_disk_data_size,
            0
        );
    }
    drop(connection);
}

#[test]
fn delayed_pre_admission_callback_cannot_fetch_after_move_or_case_change() {
    for case_only in [false, true] {
        let (root, provider) = registered_test_sync_root("hydration-delayed-callback");
        apply_action_plan(
            &root.root_path,
            &CfapiActionPlan {
                actions: vec![action("A.txt", "R1")],
            },
            provider,
            true,
        )
        .unwrap();
        // Capture before admission. A namespace executor can finish in this gap.
        let callback = Callback::capture(&root.root_path, "A.txt");
        let registry = crate::namespace_fetches::NamespaceFetches::for_root(&root.root_path);
        let mutation = registry.exclude(callback.file_id as u64).unwrap();
        let target = if case_only { "a.txt" } else { "b.txt" };
        std::fs::rename(root.root_path.join("A.txt"), root.root_path.join(target)).unwrap();
        if !case_only {
            crate::placeholder_metadata::record_uploaded_object_state(
                &root.root_path,
                target,
                provider,
                "object-A.txt",
                "R2",
                None,
            )
            .unwrap();
        }
        drop(mutation);
        let admission = registry.admit(callback.file_id as u64).unwrap();
        assert!(
            super::validate(
                &root.root_path,
                provider,
                &callback.info(),
                &registry,
                &admission
            )
            .is_err()
        );
        let fresh = PhysicalSourceProof::capture(&root.root_path, target)
            .unwrap()
            .unwrap();
        assert_eq!(fresh.on_disk_data_size, 0);
        assert_eq!(
            fresh.revision.as_deref(),
            Some(if case_only { "R1" } else { "R2" })
        );
    }
}

#[test]
fn metadata_binding_accepts_native_callback_name_forms_and_not_in_sync_files() {
    let (root, provider) = registered_test_sync_root("hydration-name-forms");
    apply_action_plan(
        &root.root_path,
        &CfapiActionPlan {
            actions: vec![action("cold.txt", "R2")],
        },
        provider,
        true,
    )
    .unwrap();
    crate::cfapi::cf_set_not_in_sync_metadata_only(&root.root_path.join("cold.txt")).unwrap();
    let mut callback = Callback::capture(&root.root_path, "cold.txt");
    let registry = crate::namespace_fetches::NamespaceFetches::for_root(&root.root_path);
    let admission = registry.admit(callback.file_id as u64).unwrap();
    let file = open_read_attributes_file(&root.root_path.join("cold.txt")).unwrap();
    let dos = crate::cfapi_safe_wrap::namespace_handles::final_handle_name(&file).unwrap();
    let dos = dos.strip_prefix(r"\\?\").unwrap();
    let nt = crate::cfapi_safe_wrap::namespace_handles::nt_handle_name(&file).unwrap();
    for name in [dos, &dos[2..], nt.as_str()] {
        callback.path = name.encode_utf16().chain(Some(0)).collect();
        let authority = super::validate(
            &root.root_path,
            provider,
            &callback.info(),
            &registry,
            &admission,
        )
        .unwrap();
        assert_eq!(authority.revision, "R2");
        assert_eq!(authority.object_id, "object-cold.txt");
    }
    assert_eq!(
        PhysicalSourceProof::capture(&root.root_path, "cold.txt")
            .unwrap()
            .unwrap()
            .on_disk_data_size,
        0
    );
}
