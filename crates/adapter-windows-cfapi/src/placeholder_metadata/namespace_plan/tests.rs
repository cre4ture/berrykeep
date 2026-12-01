use super::*;
use crate::placeholder_metadata::{ResolvedRemoteObject, ResolvedRemoteTombstone};
use sync_agent_core::sync_work::ContentAvailability;

fn source(path: &str, id: &str, provider: Uuid, is_dir: bool) -> PhysicalSourceProof {
    PhysicalSourceProof {
        relative_path: path.into(),
        physical_identity: (1, path.len() as u64),
        object_id: Some(id.into()),
        revision: Some("r1".into()),
        provider_instance_id: Some(provider),
        identity_path: path.into(),
        is_dir,
        logical_size: 1024,
        availability: ContentAvailability::MetadataOnly,
        on_disk_data_size: 0,
        modified_data_size: 0,
        in_sync: true,
    }
}

fn removed(id: &str) -> NamespaceRequest {
    NamespaceRequest {
        object_id: id.into(),
        source_revision: "r1".into(),
        resolution: RemoteObjectResolution::Tombstone(ResolvedRemoteTombstone {
            predecessor_revision: Some("r1".into()),
        }),
    }
}

fn moved(id: &str, path: &str) -> NamespaceRequest {
    NamespaceRequest {
        object_id: id.into(),
        source_revision: "r1".into(),
        resolution: RemoteObjectResolution::Present(ResolvedRemoteObject {
            object_id: id.into(),
            path: path.into(),
            revision: Some("r2".into()),
        }),
    }
}

#[test]
fn diagnostic_retirement_requires_unique_validated_lookup_even_without_a_source() {
    let provider = Uuid::new_v4();
    let inventory = SourceInventory::fixture(vec![], BTreeSet::new());
    let invalid = NamespaceRequest {
        object_id: "id".into(),
        ..moved("other", "target")
    };
    for requests in [
        vec![invalid],
        vec![removed("id"), moved("id", "target")],
        vec![NamespaceRequest {
            source_revision: String::new(),
            ..removed("id")
        }],
    ] {
        let plan = plan_namespace(
            &inventory,
            &requests,
            provider,
            &NamespaceProtection::default(),
        );
        assert!(!plan.observed_object_ids.contains("id"), "{plan:?}");
        assert!(plan.conflicts.contains_key("id"), "{plan:?}");
    }
    let plan = plan_namespace(
        &inventory,
        &[removed("id")],
        provider,
        &NamespaceProtection::default(),
    );
    assert!(plan.observed_object_ids.contains("id"));
}

#[test]
fn absence_and_inconclusive_resolution_never_authorize_deletion() {
    let provider = Uuid::new_v4();
    let inventory =
        SourceInventory::fixture(vec![source("file", "id", provider, false)], BTreeSet::new());
    assert!(
        plan_namespace(&inventory, &[], provider, &NamespaceProtection::default())
            .effects
            .is_empty()
    );
    for resolution in [
        RemoteObjectResolution::NotFound,
        RemoteObjectResolution::Unavailable("offline".into()),
    ] {
        let plan = plan_namespace(
            &inventory,
            &[NamespaceRequest {
                resolution,
                ..removed("id")
            }],
            provider,
            &NamespaceProtection::default(),
        );
        assert!(plan.effects.is_empty());
        assert!(plan.deferred.contains_key("id"));
    }
    let plan = plan_namespace(
        &inventory,
        &[removed("id")],
        provider,
        &NamespaceProtection::default(),
    );
    assert_eq!(plan.effects.len(), 1);
    assert_eq!(plan.effects[0].kind, NamespaceEffectKind::RemoveFile);
}

#[test]
fn parent_namespace_work_depends_on_children_and_cleanup_is_separate() {
    let provider = Uuid::new_v4();
    let inventory = SourceInventory::fixture(
        vec![
            source("from", "parent", provider, true),
            source("from/child", "child", provider, false),
        ],
        BTreeSet::new(),
    );
    let plan = plan_namespace(
        &inventory,
        &[moved("parent", "to"), moved("child", "to/child")],
        provider,
        &NamespaceProtection::default(),
    );
    assert!(plan.conflicts.is_empty(), "{:?}", plan.conflicts);
    let child = plan
        .effects
        .iter()
        .find(|effect| effect.source.object_id.as_deref() == Some("child"))
        .unwrap();
    let marker = plan
        .effects
        .iter()
        .find(|effect| {
            matches!(
                effect.kind,
                NamespaceEffectKind::PlaceDirectoryMarker { .. }
            )
        })
        .unwrap();
    let cleanup = plan
        .effects
        .iter()
        .find(|effect| {
            matches!(
                effect.kind,
                NamespaceEffectKind::RemoveEmptySourceDirectory { .. }
            )
        })
        .unwrap();
    assert!(marker.depends_on.contains(&child.key));
    assert_eq!(cleanup.depends_on, vec![marker.key.clone()]);
    let deletes = plan_namespace(
        &inventory,
        &[removed("parent"), removed("child")],
        provider,
        &NamespaceProtection::default(),
    );
    let parent = deletes
        .effects
        .iter()
        .find(|effect| effect.kind == NamespaceEffectKind::RemoveEmptyDirectory)
        .unwrap();
    assert_eq!(parent.depends_on.len(), 1);
}

#[test]
fn fresh_protection_fences_duplicates_collisions_and_dirty_bytes_preserve_sources() {
    let provider = Uuid::new_v4();
    let original = source("from", "id", provider, false);
    let request = moved("id", "to");
    for protection in [
        NamespaceProtection {
            object_ids: BTreeSet::from(["id".into()]),
            ..Default::default()
        },
        NamespaceProtection {
            paths: BTreeSet::from(["from/child".into()]),
            ..Default::default()
        },
        NamespaceProtection {
            revisions: BTreeSet::from([("id".into(), "r2".into())]),
            ..Default::default()
        },
    ] {
        let inventory = SourceInventory::fixture(vec![original.clone()], BTreeSet::new());
        let plan = plan_namespace(
            &inventory,
            std::slice::from_ref(&request),
            provider,
            &protection,
        );
        assert!(plan.effects.is_empty());
        assert!(plan.deferred.contains_key("id"));
    }
    for inventory in [
        SourceInventory::fixture(
            vec![original.clone(), source("alias", "id", provider, false)],
            BTreeSet::new(),
        ),
        SourceInventory::fixture(vec![original.clone()], BTreeSet::from(["TO".into()])),
        SourceInventory::fixture(
            vec![PhysicalSourceProof {
                modified_data_size: 1,
                ..original.clone()
            }],
            BTreeSet::new(),
        ),
        SourceInventory::fixture(
            vec![PhysicalSourceProof {
                availability: ContentAvailability::Partial,
                on_disk_data_size: 1,
                ..original.clone()
            }],
            BTreeSet::new(),
        ),
        SourceInventory::fixture(
            vec![PhysicalSourceProof {
                revision: Some("newer".into()),
                ..original.clone()
            }],
            BTreeSet::new(),
        ),
    ] {
        let plan = plan_namespace(
            &inventory,
            std::slice::from_ref(&request),
            provider,
            &NamespaceProtection::default(),
        );
        assert!(plan.effects.is_empty());
        assert!(plan.conflicts.contains_key("id"));
    }
}

#[test]
fn conflicting_destination_claims_are_not_effects() {
    let provider = Uuid::new_v4();
    let inventory = SourceInventory::fixture(
        vec![
            source("one", "one", provider, false),
            source("two", "two", provider, false),
        ],
        BTreeSet::new(),
    );
    let plan = plan_namespace(
        &inventory,
        &[moved("one", "target"), moved("two", "TARGET")],
        provider,
        &NamespaceProtection::default(),
    );
    assert!(plan.effects.is_empty());
    assert_eq!(plan.conflicts.len(), 2);
}

#[test]
fn case_alias_directory_cleanup_cannot_remove_its_destination() {
    let provider = Uuid::new_v4();
    let inventory = SourceInventory::fixture(
        vec![source("directory", "dir", provider, true)],
        BTreeSet::new(),
    );
    let plan = plan_namespace(
        &inventory,
        &[moved("dir", "DIRECTORY")],
        provider,
        &NamespaceProtection::default(),
    );
    assert!(
        plan.effects.is_empty(),
        "case-alias source cleanup could remove the destination"
    );
    assert!(plan.conflicts.contains_key("dir"));
}

#[test]
fn parent_cleanup_preserves_unhandled_children_and_source_internal_destinations() {
    let provider = Uuid::new_v4();
    let parent = source("from", "parent", provider, true);
    for inventory in [
        SourceInventory::fixture(vec![parent.clone()], BTreeSet::from(["from/local".into()])),
        SourceInventory::fixture(
            vec![
                parent.clone(),
                source("from/child", "child", provider, false),
            ],
            BTreeSet::new(),
        ),
    ] {
        let plan = plan_namespace(
            &inventory,
            &[removed("parent")],
            provider,
            &NamespaceProtection::default(),
        );
        assert!(plan.effects.is_empty());
        assert!(plan.conflicts.contains_key("parent"));
    }
    let inventory = SourceInventory::fixture(vec![parent], BTreeSet::new());
    let plan = plan_namespace(
        &inventory,
        &[moved("parent", "from/nested")],
        provider,
        &NamespaceProtection::default(),
    );
    assert!(plan.effects.is_empty());
}

#[test]
fn complete_resident_content_requires_verification_and_cache_changes_keep_operation_identity() {
    let provider = Uuid::new_v4();
    let cold = source("from", "id", provider, false);
    let complete = PhysicalSourceProof {
        availability: ContentAvailability::Complete,
        on_disk_data_size: 1024,
        ..cold.clone()
    };
    let a = plan_namespace(
        &SourceInventory::fixture(vec![cold], BTreeSet::new()),
        &[moved("id", "to")],
        provider,
        &NamespaceProtection::default(),
    );
    let b = plan_namespace(
        &SourceInventory::fixture(vec![complete], BTreeSet::new()),
        &[moved("id", "to")],
        provider,
        &NamespaceProtection::default(),
    );
    assert_eq!(a.effects[0].key, b.effects[0].key);
    assert_eq!(
        a.effects[0].content_requirement,
        ContentRequirement::ColdMetadataOnly
    );
    assert_eq!(
        b.effects[0].content_requirement,
        ContentRequirement::VerifyCompleteBytes
    );
}

#[test]
fn planning_real_complete_inventory_leaves_cold_source_untouched() {
    use crate::placeholder_metadata::tests::{
        create_clean_provider_placeholder, registered_test_sync_root,
    };
    let (root, provider) = registered_test_sync_root("namespace-pure-plan");
    create_clean_provider_placeholder(&root.root_path, provider, "cold", "r1", "hash", 1);
    let inventory = SourceInventory::scan(&root.root_path).unwrap();
    let plan = plan_namespace(
        &inventory,
        &[removed("object-hash")],
        provider,
        &NamespaceProtection::default(),
    );
    assert_eq!(plan.effects.len(), 1);
    let still_cold = PhysicalSourceProof::capture(&root.root_path, "cold")
        .unwrap()
        .unwrap();
    assert_eq!(still_cold.on_disk_data_size, 0);
    assert_eq!(
        still_cold.physical_identity,
        plan.effects[0].source.physical_identity
    );
}

#[test]
fn invalid_authority_or_unbound_source_cannot_become_an_effect() {
    let provider = Uuid::new_v4();
    let original = source("from", "id", provider, false);
    for (proof, request) in [
        (source("from", "", provider, false), removed("")),
        (
            PhysicalSourceProof {
                provider_instance_id: Some(Uuid::new_v4()),
                ..original.clone()
            },
            removed("id"),
        ),
        (
            PhysicalSourceProof {
                identity_path: "local-rename-source".into(),
                ..original.clone()
            },
            removed("id"),
        ),
        (
            original.clone(),
            NamespaceRequest {
                resolution: RemoteObjectResolution::Tombstone(ResolvedRemoteTombstone {
                    predecessor_revision: None,
                }),
                ..removed("id")
            },
        ),
        (
            original.clone(),
            NamespaceRequest {
                resolution: RemoteObjectResolution::Tombstone(ResolvedRemoteTombstone {
                    predecessor_revision: Some("old".into()),
                }),
                ..removed("id")
            },
        ),
        (
            original.clone(),
            NamespaceRequest {
                resolution: RemoteObjectResolution::Present(ResolvedRemoteObject {
                    object_id: "different".into(),
                    path: "to".into(),
                    revision: Some("r2".into()),
                }),
                ..moved("id", "to")
            },
        ),
        (original, moved("id", "../outside")),
    ] {
        let inventory = SourceInventory::fixture(vec![proof], BTreeSet::new());
        let plan = plan_namespace(
            &inventory,
            &[request],
            provider,
            &NamespaceProtection::default(),
        );
        assert!(plan.effects.is_empty());
        assert_eq!(plan.conflicts.len(), 1);
    }
}

#[test]
fn case_only_file_move_has_no_directory_cleanup_and_deletion_fence_is_exact() {
    let provider = Uuid::new_v4();
    let inventory =
        SourceInventory::fixture(vec![source("file", "id", provider, false)], BTreeSet::new());
    let moved_plan = plan_namespace(
        &inventory,
        &[moved("id", "FILE")],
        provider,
        &NamespaceProtection::default(),
    );
    assert_eq!(moved_plan.effects.len(), 1);
    assert!(matches!(
        moved_plan.effects[0].kind,
        NamespaceEffectKind::MoveFile { .. }
    ));
    let protection = NamespaceProtection {
        revisions: BTreeSet::from([("id".into(), "r1".into())]),
        ..Default::default()
    };
    let plan = plan_namespace(&inventory, &[removed("id")], provider, &protection);
    assert!(plan.effects.is_empty());
    assert!(plan.deferred.contains_key("id"));
    let newer = plan_namespace(&inventory, &[moved("id", "to")], provider, &protection);
    assert_eq!(newer.effects.len(), 1);
}

#[test]
fn directory_marker_suffix_is_not_a_local_rename() {
    let provider = Uuid::new_v4();
    let proof = PhysicalSourceProof {
        identity_path: "from/".into(),
        ..source("from", "id", provider, true)
    };
    let inventory = SourceInventory::fixture(vec![proof], BTreeSet::new());
    let plan = plan_namespace(
        &inventory,
        &[moved("id", "to/")],
        provider,
        &NamespaceProtection::default(),
    );
    assert!(plan.conflicts.is_empty(), "{:?}", plan.conflicts);
    assert_eq!(plan.effects.len(), 2);
}

#[test]
fn multiple_source_identities_at_one_windows_path_are_ambiguous() {
    let provider = Uuid::new_v4();
    let inventory = SourceInventory::fixture(
        vec![
            source("file", "one", provider, false),
            source("FILE", "two", provider, false),
        ],
        BTreeSet::new(),
    );
    let plan = plan_namespace(
        &inventory,
        &[removed("one"), removed("two")],
        provider,
        &NamespaceProtection::default(),
    );
    assert!(plan.effects.is_empty());
    assert_eq!(plan.conflicts.len(), 2);
}

#[test]
fn protected_child_defers_parent_cleanup_while_unrelated_work_proceeds() {
    let provider = Uuid::new_v4();
    let inventory = SourceInventory::fixture(
        vec![
            source("from", "parent", provider, true),
            source("from/child", "child", provider, false),
            source("other", "other", provider, false),
        ],
        BTreeSet::new(),
    );
    let protection = NamespaceProtection {
        object_ids: BTreeSet::from(["child".into()]),
        ..Default::default()
    };
    let plan = plan_namespace(
        &inventory,
        &[removed("parent"), removed("child"), removed("other")],
        provider,
        &protection,
    );
    assert_eq!(plan.effects.len(), 1);
    assert_eq!(plan.effects[0].source.object_id.as_deref(), Some("other"));
    assert!(plan.deferred.contains_key("parent"));
    assert!(plan.deferred.contains_key("child"));
    assert!(plan.conflicts.is_empty());
}
