//! Shared cluster signing material, restricted to admitted server nodes.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use rcgen::{KeyPair, PublicKeyData};
use rustls::pki_types::CertificateDer;
use rustls::pki_types::pem::PemObject;
use serde::{Deserialize, Serialize};
use x509_parser::prelude::FromDer;

use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use common::{ClusterId, NodeId};
use futures_util::{StreamExt, stream};
use std::time::Duration;

use crate::{InternalCaller, ServerState};

pub(crate) const EXCHANGE_PATH: &str = "/cluster/shared-ca";
const MAX_TRANSFER_BYTES: usize = 64 * 1024;

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SharedCaTransfer {
    version: u32,
    cluster_id: ClusterId,
    source_node_id: NodeId,
    target_node_id: NodeId,
    material: SharedCaMaterial,
}

impl SharedCaTransfer {
    fn validate(
        &self,
        cluster_id: ClusterId,
        source_node_id: NodeId,
        target_node_id: NodeId,
        trusted_ca: &str,
    ) -> Result<()> {
        ensure!(
            self.version == 1
                && self.cluster_id == cluster_id
                && self.source_node_id == source_node_id
                && self.target_node_id == target_node_id,
            "shared CA response identity or version mismatch"
        );
        self.material.validate(trusted_ca)
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SharedCaMaterial {
    pub ca_cert_pem: String,
    pub ca_key_pem: String,
}

impl std::fmt::Debug for SharedCaMaterial {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedCaMaterial")
            .field("ca_key_pem", &"[redacted]")
            .finish_non_exhaustive()
    }
}

impl SharedCaMaterial {
    /// Receiving signing authority never grants permission to replace a trust anchor.
    pub(crate) fn validate(&self, trusted_ca_pem: &str) -> Result<()> {
        ensure!(
            self.ca_cert_pem.len() <= 16 * 1024 && self.ca_key_pem.len() <= 16 * 1024,
            "shared CA material exceeds size limit"
        );
        let ca = CertificateDer::from_pem_slice(self.ca_cert_pem.as_bytes())
            .context("invalid shared CA certificate")?;
        let trusted = CertificateDer::from_pem_slice(trusted_ca_pem.as_bytes())
            .context("invalid installed cluster CA certificate")?;
        ensure!(
            ca == trusted,
            "shared CA does not match the installed cluster trust anchor"
        );
        let (_, certificate) = x509_parser::certificate::X509Certificate::from_der(ca.as_ref())
            .context("invalid shared CA certificate DER")?;
        ensure!(
            certificate.is_ca(),
            "shared signing certificate is not a CA"
        );
        ensure!(
            certificate.validity().is_valid(),
            "shared CA certificate is not currently valid"
        );
        let key = KeyPair::from_pem(&self.ca_key_pem).context("invalid shared CA private key")?;
        ensure!(
            certificate.public_key().raw == key.subject_public_key_info(),
            "shared CA private key does not match its certificate"
        );
        Ok(())
    }

    pub(crate) fn persist(&self, data_dir: &Path) -> Result<()> {
        self.prepare(data_dir)?.commit()
    }

    fn prepare(&self, data_dir: &Path) -> Result<common::atomic_file::PreparedWrite> {
        self.validate(&self.ca_cert_pem)?;
        protect_signer_dir(data_dir)?;
        common::atomic_file::prepare(&material_path(data_dir), &serde_json::to_vec(self)?)
            .context("failed preparing shared cluster signing material")
    }
}

pub(crate) fn material_path(data_dir: &Path) -> PathBuf {
    crate::setup::managed_signer_dir(data_dir).join("shared-ca.json")
}

pub(crate) fn protect_signer_dir(data_dir: &Path) -> Result<()> {
    let directory = crate::setup::managed_signer_dir(data_dir);
    std::fs::create_dir_all(&directory).context("failed creating cluster signer directory")?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700))
            .context("failed restricting cluster signer directory permissions")?;
    }
    #[cfg(windows)]
    crate::windows_signer_acl::protect(&directory)
        .context("failed restricting Windows cluster signer directory ACL")?;
    Ok(())
}

pub(crate) fn load(data_dir: &Path, trusted_ca_pem: &str) -> Result<Option<SharedCaMaterial>> {
    let bytes = match std::fs::read(material_path(data_dir)) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error).context("failed reading shared cluster signing material"),
    };
    let material: SharedCaMaterial = serde_json::from_slice(&bytes)
        .context("invalid persisted shared cluster signing material")?;
    material.validate(trusted_ca_pem)?;
    Ok(Some(material))
}

/// An unusable cached copy grants no authority and must not disable a valid
/// configured signer, the remote issuer fallback, or ordinary node startup.
pub(crate) fn load_usable(data_dir: &Path, trusted_ca_pem: &str) -> Option<SharedCaMaterial> {
    match load(data_dir, trusted_ca_pem) {
        Ok(material) => material,
        Err(error) => {
            tracing::warn!(%error, "ignoring unusable cached cluster signing material; waiting for a valid configured signer or admitted peer");
            None
        }
    }
}

/// Configured keys can outlive a cluster enrollment. Presence alone does not
/// grant signing authority for the currently installed CA.
pub(crate) fn usable_signing_key(
    ca_cert_pem: Option<&str>,
    ca_key_pem: Option<&str>,
) -> Option<String> {
    let material = SharedCaMaterial {
        ca_cert_pem: ca_cert_pem?.to_owned(),
        ca_key_pem: ca_key_pem?.to_owned(),
    };
    match material.validate(&material.ca_cert_pem) {
        Ok(()) => Some(material.ca_key_pem),
        Err(error) => {
            tracing::warn!(%error, "ignoring unusable configured CA signing key");
            None
        }
    }
}

pub(crate) fn usable_public_signing_key(
    public_ca_pem: Option<&str>,
    cluster_ca_pem: Option<&str>,
    public_key_pem: Option<&str>,
    cluster_key_pem: Option<&str>,
) -> Option<String> {
    let public_root = public_ca_pem.or(cluster_ca_pem);
    usable_signing_key(public_root, public_key_pem).or_else(|| {
        let same_ca = public_root
            .zip(cluster_ca_pem)
            .is_some_and(|(public, cluster)| {
                CertificateDer::from_pem_slice(public.as_bytes())
                    .ok()
                    .zip(CertificateDer::from_pem_slice(cluster.as_bytes()).ok())
                    .is_some_and(|(public, cluster)| public == cluster)
            });
        // A separate public CA normally has no local private key. Its absence
        // must not be reported as a mismatched cluster signing key.
        same_ca
            .then(|| usable_signing_key(public_root, cluster_key_pem))
            .flatten()
    })
}

pub(crate) fn can_issue_node_enrollment(
    state: &crate::ServerState,
    public_tls: bool,
) -> Result<bool> {
    let trust = crate::load_live_trust_material(state)?;
    Ok(trust.cluster_ca_pem.is_some()
        && trust.internal_ca_key_pem.is_some()
        && (!public_tls || trust.public_ca_key_pem.is_some()))
}

pub(crate) async fn export(
    State(state): State<ServerState>,
    caller: InternalCaller,
    transport: Option<Extension<crate::VerifiedPeerTransport>>,
) -> Response {
    if state.network.internal_tls_runtime.is_none() {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    if transport.is_none() {
        return StatusCode::FORBIDDEN.into_response();
    }
    if caller.cluster_id != state.cluster_id {
        return StatusCode::FORBIDDEN.into_response();
    }
    // Disk reads and key parsing must not stall the shared membership locks.
    let load_state = state.clone();
    let material = tokio::task::spawn_blocking(move || local_material(&load_state)).await;
    // Use the membership publication lock order. No await separates the final
    // authorization check from serializing the secret response.
    let membership = state.membership.state.lock().await;
    let cluster = state.cluster.lock().await;
    if cluster.is_retired(caller.node_id) {
        return StatusCode::GONE.into_response();
    }
    if cluster.is_retired(state.node_id) || !cluster.membership_ready() {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    if cluster.peer_candidate(caller.node_id).is_none() {
        return StatusCode::FORBIDDEN.into_response();
    }
    if cluster.node(caller.node_id).is_none() || !membership.peer_is_current(caller.node_id) {
        return StatusCode::CONFLICT.into_response();
    }
    let material = match material {
        Ok(Ok(Some(material))) => material,
        Ok(Ok(None)) => return StatusCode::PRECONDITION_FAILED.into_response(),
        Ok(Err(error)) => {
            tracing::warn!(%error, "failed loading cluster signing material for an admitted peer");
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
        Err(error) => {
            tracing::warn!(%error, "cluster signing material loader failed");
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
    };
    (
        [(header::CACHE_CONTROL, "no-store, private")],
        Json(SharedCaTransfer {
            version: 1,
            cluster_id: state.cluster_id,
            source_node_id: state.node_id,
            target_node_id: caller.node_id,
            material,
        }),
    )
        .into_response()
}

fn local_material(state: &ServerState) -> Result<Option<SharedCaMaterial>> {
    let trust = crate::load_live_trust_material(state)?;
    let (Some(ca_cert_pem), Some(ca_key_pem)) = (trust.cluster_ca_pem, trust.internal_ca_key_pem)
    else {
        return Ok(None);
    };
    let material = SharedCaMaterial {
        ca_cert_pem,
        ca_key_pem,
    };
    material.validate(&material.ca_cert_pem)?;
    Ok(Some(material))
}

async fn fetch(
    state: &ServerState,
    peer: &crate::cluster::NodeDescriptor,
) -> Result<Option<SharedCaTransfer>> {
    let response = tokio::time::timeout(
        Duration::from_secs(10),
        crate::execute_peer_request(
            state,
            peer,
            reqwest::Method::GET,
            EXCHANGE_PATH,
            Vec::new(),
            Vec::new(),
        ),
    )
    .await
    .context("shared CA exchange timed out")??;
    if matches!(response.status, 404 | 412) {
        // Mixed-version peers and peers still waiting for their own first copy.
        return Ok(None);
    }
    ensure!(
        response.is_success(),
        "shared CA exchange returned HTTP {}",
        response.status
    );
    ensure!(
        response.body.len() <= MAX_TRANSFER_BYTES,
        "shared CA response exceeds size limit"
    );
    let transfer: SharedCaTransfer = response.json()?;
    let validate_state = state.clone();
    let source_node_id = peer.node_id;
    tokio::task::spawn_blocking(move || -> Result<Option<SharedCaTransfer>> {
        let trust = crate::load_live_trust_material(&validate_state)?;
        transfer.validate(
            validate_state.cluster_id,
            source_node_id,
            validate_state.node_id,
            trust
                .cluster_ca_pem
                .as_deref()
                .context("missing installed cluster trust anchor")?,
        )?;
        Ok(Some(transfer))
    })
    .await
    .context("shared CA validation task failed")?
}

/// Validate the actual plan immediately before execution so a reachability
/// change cannot bypass the secret exchange's transport requirement.
pub(crate) fn validate_request_transport(
    path: &str,
    plan: &transport_sdk::TransportSessionPlan,
) -> Result<()> {
    let path = crate::transport_service::strip_public_api_v1_prefix(
        path.split('?').next().unwrap_or(path),
    );
    if path == EXCHANGE_PATH && plan.path_kind == transport_sdk::TransportPathKind::DirectHttps {
        let endpoint = plan
            .candidate
            .as_ref()
            .context("missing shared CA transport candidate")?;
        ensure!(
            reqwest::Url::parse(&endpoint.endpoint)?.scheme() == "https",
            "shared CA exchange requires an encrypted peer transport"
        );
    }
    Ok(())
}

pub(crate) async fn synchronize_once(state: &ServerState) -> Result<bool> {
    if state.network.internal_tls_runtime.is_none() {
        return Ok(false);
    }
    let peers = {
        let cluster = state.cluster.lock().await;
        if cluster.is_retired(state.node_id) || !cluster.membership_ready() {
            return Ok(false);
        }
        cluster
            .list_nodes()
            .into_iter()
            .filter(|peer| {
                peer.node_id != state.node_id && peer.status == crate::cluster::NodeStatus::Online
            })
            .collect::<Vec<_>>()
    };
    let local_state = state.clone();
    match tokio::task::spawn_blocking(move || synchronize_local_copy(&local_state))
        .await
        .context("local shared CA synchronization task failed")?
    {
        Ok(Some(changed)) => return Ok(changed),
        Ok(None) => {}
        Err(error) => {
            tracing::warn!(%error, "local cluster signing material is unavailable; trying admitted peers");
        }
    };
    let requests = peers
        .into_iter()
        .map(|peer| async move { (peer.node_id, fetch(state, &peer).await) });
    let mut responses = stream::iter(requests).buffer_unordered(4);
    while let Some((source_node_id, result)) = responses.next().await {
        let transfer = match result {
            Ok(Some(transfer)) => transfer,
            Ok(None) => continue,
            Err(error) => {
                tracing::debug!(%source_node_id, %error, "cluster signing material is not available from this peer");
                continue;
            }
        };
        install_from_peer(state, source_node_id, transfer.material).await?;
        tracing::info!(%source_node_id, "persisted shared cluster signing material from an admitted peer");
        return Ok(true);
    }
    Ok(false)
}

fn synchronize_local_copy(state: &ServerState) -> Result<Option<bool>> {
    let Some(material) = local_material(state)? else {
        return Ok(None);
    };
    let changed = !matches!(
        load(state.managed_paths.data_dir(), &material.ca_cert_pem),
        Ok(Some(_))
    );
    if changed {
        material.persist(state.managed_paths.data_dir())?;
    }
    Ok(Some(changed))
}

pub(crate) async fn install_from_peer(
    state: &ServerState,
    source_node_id: NodeId,
    material: SharedCaMaterial,
) -> Result<()> {
    let renewal = state
        .network
        .node_enrollment_renewal_lock
        .clone()
        .lock_owned()
        .await;
    let prepare_state = state.clone();
    let prepared = tokio::task::spawn_blocking(move || {
        let trust = crate::load_live_trust_material(&prepare_state)?;
        material.validate(
            trust
                .cluster_ca_pem
                .as_deref()
                .context("missing installed cluster trust anchor")?,
        )?;
        material.prepare(prepare_state.managed_paths.data_dir())
    })
    .await
    .context("shared CA preparation task failed")??;
    // Only the final atomic replacement is protected by membership locks.
    // Acquire them in the worker, so waiting for a worker never stalls peer
    // requests. Cancellation cannot release authorization before publication.
    let publication_state = state.clone();
    tokio::task::spawn_blocking(move || {
        let _renewal = renewal;
        let membership = publication_state.membership.state.blocking_lock();
        let cluster = publication_state.cluster.blocking_lock();
        ensure!(
            !cluster.is_retired(publication_state.node_id)
                && !cluster.is_retired(source_node_id)
                && cluster.membership_ready()
                && cluster.node(source_node_id).is_some()
                && membership.peer_is_current(source_node_id),
            "cluster membership changed during signing material transfer"
        );
        prepared.commit()
    })
    .await
    .context("shared CA publication task failed")?
}

pub(crate) fn spawn_synchronizer(state: ServerState, interval_secs: u64) {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(interval_secs.max(5)));
        loop {
            ticker.tick().await;
            if let Err(error) = synchronize_once(&state).await {
                tracing::warn!(%error, "failed synchronizing shared cluster signing material");
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fresh_material() -> SharedCaMaterial {
        let mut params = rcgen::CertificateParams::new(Vec::new()).unwrap();
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let key = KeyPair::generate().unwrap();
        SharedCaMaterial {
            ca_cert_pem: params.self_signed(&key).unwrap().pem(),
            ca_key_pem: key.serialize_pem(),
        }
    }

    #[test]
    fn shared_ca_rejects_untrusted_ca_and_mismatched_private_key() {
        let original = fresh_material();
        let other = fresh_material();
        original.validate(&original.ca_cert_pem).unwrap();
        assert!(other.validate(&original.ca_cert_pem).is_err());
        let mismatched = SharedCaMaterial {
            ca_cert_pem: original.ca_cert_pem.clone(),
            ca_key_pem: other.ca_key_pem,
        };
        assert!(mismatched.validate(&original.ca_cert_pem).is_err());
    }

    #[test]
    fn shared_ca_transfer_is_bound_to_protocol_cluster_source_and_recipient() {
        let cluster_id = ClusterId::new_v4();
        let source_node_id = NodeId::new_v4();
        let target_node_id = NodeId::new_v4();
        let material = fresh_material();
        let trusted = material.ca_cert_pem.clone();
        let mut transfer = SharedCaTransfer {
            version: 1,
            cluster_id,
            source_node_id,
            target_node_id,
            material,
        };
        transfer
            .validate(cluster_id, source_node_id, target_node_id, &trusted)
            .unwrap();
        assert!(
            transfer
                .validate(
                    ClusterId::new_v4(),
                    source_node_id,
                    target_node_id,
                    &trusted
                )
                .is_err()
        );
        assert!(
            transfer
                .validate(cluster_id, NodeId::new_v4(), target_node_id, &trusted)
                .is_err()
        );
        assert!(
            transfer
                .validate(cluster_id, source_node_id, NodeId::new_v4(), &trusted)
                .is_err()
        );
        transfer.version = 2;
        assert!(
            transfer
                .validate(cluster_id, source_node_id, target_node_id, &trusted)
                .is_err()
        );
    }

    #[test]
    fn shared_ca_rejects_leaf_certificates_and_expired_authorities() {
        let key = KeyPair::generate().unwrap();
        let mut params = rcgen::CertificateParams::new(Vec::new()).unwrap();
        let leaf = SharedCaMaterial {
            ca_cert_pem: params.clone().self_signed(&key).unwrap().pem(),
            ca_key_pem: key.serialize_pem(),
        };
        assert!(leaf.validate(&leaf.ca_cert_pem).is_err());
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        params.not_before = time::OffsetDateTime::now_utc() - time::Duration::days(2);
        params.not_after = time::OffsetDateTime::now_utc() - time::Duration::days(1);
        let expired = SharedCaMaterial {
            ca_cert_pem: params.self_signed(&key).unwrap().pem(),
            ca_key_pem: key.serialize_pem(),
        };
        assert!(expired.validate(&expired.ca_cert_pem).is_err());
    }

    #[test]
    fn shared_ca_persistence_is_atomic_and_does_not_expose_private_key_in_debug() {
        let material = fresh_material();
        let root =
            std::env::temp_dir().join(format!("berrykeep-shared-ca-{}", uuid::Uuid::new_v4()));
        material.persist(&root).unwrap();
        let loaded = load(&root, &material.ca_cert_pem).unwrap().unwrap();
        assert_eq!(loaded.ca_key_pem, material.ca_key_pem);
        assert!(!format!("{loaded:?}").contains("PRIVATE KEY"));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(material_path(&root))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o600
            );
            assert_eq!(
                std::fs::metadata(material_path(&root).parent().unwrap())
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o700
            );
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn shared_ca_load_distinguishes_absence_from_corruption_and_preserves_trust_anchor() {
        let material = fresh_material();
        let root =
            std::env::temp_dir().join(format!("berrykeep-shared-ca-{}", uuid::Uuid::new_v4()));
        assert!(load(&root, &material.ca_cert_pem).unwrap().is_none());
        material.persist(&root).unwrap();
        assert!(load(&root, &fresh_material().ca_cert_pem).is_err());
        std::fs::write(material_path(&root), b"incomplete").unwrap();
        assert!(load(&root, &material.ca_cert_pem).is_err());
        std::fs::remove_dir_all(root).unwrap();
    }
}
