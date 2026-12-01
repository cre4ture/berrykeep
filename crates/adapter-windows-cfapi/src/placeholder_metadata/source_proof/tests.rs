use super::*;

#[test]
fn readiness_proofs_do_not_promote_actual_partial_invalid_or_incomplete_metadata() {
    use windows_sys::Win32::Storage::CloudFilters::*;
    for (is_dir, size, on_disk, state) in [
        (
            false,
            8193,
            8193,
            CF_PLACEHOLDER_STATE_PLACEHOLDER | CF_PLACEHOLDER_STATE_PARTIAL,
        ),
        (false, 8193, 8193, CF_PLACEHOLDER_STATE_INVALID),
        (false, 8193, 4096, CF_PLACEHOLDER_STATE_NO_STATES),
        (false, 8193, 0, CF_PLACEHOLDER_STATE_NO_STATES),
        (true, 0, 0, CF_PLACEHOLDER_STATE_NO_STATES),
    ] {
        let actual = content_availability_with_readiness(is_dir, size, on_disk, state, || {
            panic!("no speculative range/readiness query")
        });
        assert_ne!(actual, ContentAvailability::Complete);
    }
    assert_eq!(
        content_availability_with_readiness(
            false,
            8193,
            8193,
            CF_PLACEHOLDER_STATE_NO_STATES,
            || false
        ),
        ContentAvailability::Partial
    );
    assert_eq!(
        content_availability_with_readiness(
            false,
            8193,
            8193,
            CF_PLACEHOLDER_STATE_NO_STATES,
            || true
        ),
        ContentAvailability::Complete
    );
}

#[test]
fn ordinary_resident_file_without_authoritative_cf_info_is_not_a_source() {
    let (root, _provider) = registered_test_sync_root("ordinary-no-readiness-authority");
    std::fs::write(root.root_path.join("ordinary"), vec![0x5a; 8193]).unwrap();
    assert!(
        PhysicalSourceProof::capture(&root.root_path, "ordinary")
            .unwrap()
            .is_none()
    );
}
use crate::placeholder_metadata::tests::{
    create_clean_provider_placeholder, registered_test_sync_root,
};

#[test]
fn cold_source_proof_does_not_hydrate_and_rejects_physical_replacement() {
    let (root, provider) = registered_test_sync_root("physical-source-proof");
    create_clean_provider_placeholder(&root.root_path, provider, "cold", "r1", "hash", 1);
    let proof = PhysicalSourceProof::capture(&root.root_path, "cold")
        .unwrap()
        .unwrap();
    assert_eq!(proof.on_disk_data_size, 0);
    assert_eq!(proof.availability, ContentAvailability::MetadataOnly);
    assert!(proof.revalidate(&root.root_path).unwrap());
    std::fs::rename(root.root_path.join("cold"), root.root_path.join("retired")).unwrap();
    std::fs::write(root.root_path.join("cold"), vec![0u8; 1024]).unwrap();
    crate::placeholder_metadata::record_uploaded_object_state(
        &root.root_path,
        "cold",
        provider,
        "object-hash",
        "r1",
        None,
    )
    .unwrap();
    let replacement = PhysicalSourceProof::capture(&root.root_path, "cold")
        .unwrap()
        .unwrap();
    assert_ne!(proof.physical_identity, replacement.physical_identity);
    assert!(!proof.revalidate(&root.root_path).unwrap());
    assert_eq!(
        PhysicalSourceProof::capture(&root.root_path, "retired")
            .unwrap()
            .unwrap()
            .on_disk_data_size,
        0
    );
}

#[test]
fn inventory_rejects_corrupt_identity_instead_of_returning_partial_evidence() {
    let (root, provider) = registered_test_sync_root("source-corrupt");
    create_clean_provider_placeholder(&root.root_path, provider, "cold", "r1", "hash", 1);
    crate::cfapi::cf_update_placeholder_file_identity_metadata_only(
        &root.root_path.join("cold"),
        &[0xff, 0xfe],
    )
    .unwrap();
    assert!(PhysicalSourceProof::capture(&root.root_path, "cold").is_err());
    assert!(SourceInventory::scan(&root.root_path).is_err());
}

#[test]
fn internal_identity_file_does_not_hide_its_ordinary_or_placeholder_siblings() {
    let (root, provider) = registered_test_sync_root("source-internal-file");
    std::fs::write(
        root.root_path.join(".berrykeep-client-identity.json"),
        b"internal",
    )
    .unwrap();
    create_clean_provider_placeholder(&root.root_path, provider, "z-placeholder", "r1", "hash", 1);
    std::fs::write(root.root_path.join("z-ordinary"), b"local").unwrap();
    let inventory = SourceInventory::scan(&root.root_path).unwrap();
    assert_eq!(inventory.sources().len(), 1);
    assert_eq!(inventory.sources()[0].relative_path, "z-placeholder");
    assert_eq!(
        inventory.ordinary_paths,
        BTreeSet::from(["z-ordinary".into()])
    );
}

#[test]
fn inventory_retains_duplicate_identities_and_ordinary_collisions() {
    let (root, provider) = registered_test_sync_root("source-duplicate");
    for path in ["first", "second"] {
        std::fs::write(root.root_path.join(path), b"local").unwrap();
        crate::placeholder_metadata::record_uploaded_object_state(
            &root.root_path,
            path,
            provider,
            "same-id",
            "r1",
            None,
        )
        .unwrap();
    }
    std::fs::write(root.root_path.join("ordinary"), b"keep").unwrap();
    let inventory = SourceInventory::scan(&root.root_path).unwrap();
    assert_eq!(inventory.sources().len(), 2);
    assert!(inventory.unique_source("same-id").is_err());
    assert!(inventory.ordinary_paths.contains("ordinary"));
    assert!(inventory.unique_source("missing-id").unwrap().is_none());
}

#[test]
fn directory_proof_is_metadata_only_and_keeps_namespace_revision_guard() {
    let (root, provider) = registered_test_sync_root("source-directory");
    crate::runtime::apply_action_plan(
        &root.root_path,
        &crate::adapter::CfapiActionPlan {
            actions: vec![crate::adapter::CfapiAction::EnsureDirectory {
                path: "directory".into(),
                object_id: Some("directory-id".into()),
                remote_version: Some("r1".into()),
            }],
        },
        provider,
        true,
    )
    .unwrap();
    let proof = PhysicalSourceProof::capture(&root.root_path, "directory")
        .unwrap()
        .unwrap();
    assert!(proof.is_dir);
    assert_eq!(proof.availability, ContentAvailability::MetadataOnly);
    assert!(proof.revalidate(&root.root_path).unwrap());
    crate::placeholder_metadata::record_uploaded_object_state(
        &root.root_path,
        "directory",
        provider,
        "directory-id",
        "r2",
        None,
    )
    .unwrap();
    assert!(!proof.revalidate(&root.root_path).unwrap());
}

#[test]
fn failed_walk_and_escaping_paths_cannot_be_authoritative() {
    let missing = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    assert!(SourceInventory::scan(&missing).is_err());
    for path in [
        "../outside",
        "C:/outside",
        "/outside",
        "a/../../outside",
        ".. /outside",
        "nested/.. /outside",
        "",
    ] {
        assert!(PhysicalSourceProof::capture(&missing, path).is_err());
    }
}

#[test]
fn held_handle_proof_does_not_classify_a_replacement_path() {
    let (root, provider) = registered_test_sync_root("source-handle-replacement");
    create_clean_provider_placeholder(&root.root_path, provider, "cold", "r1", "hash", 1);
    let path = root.root_path.join("cold");
    let handle = open_read_attributes_file(&path).unwrap();
    let original_id = local_file_identity(&handle).unwrap();
    std::fs::rename(&path, root.root_path.join("retired")).unwrap();
    std::fs::write(&path, b"user replacement").unwrap();
    let proof = PhysicalSourceProof::capture_from_handle(&root.root_path, "cold", &handle)
        .unwrap()
        .expect("held cold placeholder must not become the replacement ordinary file");
    assert_eq!(proof.physical_identity, original_id);
    assert_eq!(proof.object_id.as_deref(), Some("object-hash"));
    assert_eq!(proof.on_disk_data_size, 0);
    assert_eq!(proof.availability, ContentAvailability::MetadataOnly);
    assert!(
        PhysicalSourceProof::capture(&root.root_path, "cold")
            .unwrap()
            .is_none()
    );
    assert_eq!(std::fs::read(&path).unwrap(), b"user replacement");
}

#[test]
fn availability_is_not_namespace_identity_or_clean_content() {
    use windows_sys::Win32::Storage::CloudFilters::{
        CF_PLACEHOLDER_STATE_PARTIAL, CF_PLACEHOLDER_STATE_PLACEHOLDER,
    };
    assert_eq!(
        content_availability(
            false,
            10,
            10,
            CF_PLACEHOLDER_STATE_PARTIAL | CF_PLACEHOLDER_STATE_PLACEHOLDER
        ),
        ContentAvailability::Partial
    );
    assert_eq!(
        content_availability(false, 10, 10, 0),
        ContentAvailability::Partial
    );
    assert_eq!(
        content_availability(false, 10, 0, CF_PLACEHOLDER_STATE_PLACEHOLDER),
        ContentAvailability::MetadataOnly
    );
    assert_eq!(
        content_availability(false, 10, 10, CF_PLACEHOLDER_STATE_PLACEHOLDER),
        ContentAvailability::Complete
    );
    assert_eq!(
        content_availability(true, 0, 0, CF_PLACEHOLDER_STATE_PLACEHOLDER),
        ContentAvailability::MetadataOnly
    );
    let proof = PhysicalSourceProof {
        relative_path: "path".into(),
        physical_identity: (1, 2),
        object_id: Some("id".into()),
        revision: Some("r1".into()),
        provider_instance_id: None,
        identity_path: "path".into(),
        is_dir: false,
        logical_size: 10,
        availability: ContentAvailability::MetadataOnly,
        on_disk_data_size: 0,
        modified_data_size: 0,
        in_sync: true,
    };
    let mut hydrated = proof.clone();
    hydrated.availability = ContentAvailability::Complete;
    hydrated.on_disk_data_size = 10;
    hydrated.modified_data_size = 10;
    hydrated.in_sync = false;
    assert!(proof.same_binding(&hydrated));
    hydrated.revision = Some("r2".into());
    assert!(!proof.same_binding(&hydrated));
}

#[test]
fn optional_identity_enrichment_does_not_invalidate_physical_namespace_binding() {
    let (root, provider) = registered_test_sync_root("source-enrichment");
    create_clean_provider_placeholder(&root.root_path, provider, "cold", "r1", "hash", 1);
    let proof = PhysicalSourceProof::capture(&root.root_path, "cold")
        .unwrap()
        .unwrap();
    crate::placeholder_metadata::refresh_remote_placeholder_state(
        &root.root_path,
        "cold",
        provider,
        crate::placeholder_metadata::RemotePlaceholderState {
            object_id: Some("object-hash"),
            remote_version: Some("r1"),
            remote_content_hash: Some("hash"),
            remote_size_bytes: Some(2048),
            remote_content_fingerprint: Some("enriched"),
            remote_modified_at_unix: Some(2),
            remote_media: None,
        },
    )
    .unwrap();
    assert!(proof.revalidate(&root.root_path).unwrap());
    let enriched = PhysicalSourceProof::capture(&root.root_path, "cold")
        .unwrap()
        .unwrap();
    assert_eq!(enriched.logical_size, 2048);
    assert_eq!(enriched.on_disk_data_size, 0);
}
