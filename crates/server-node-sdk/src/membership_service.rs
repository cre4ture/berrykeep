//! Membership persistence and admin operations. Peer delivery lives in membership_sync.
use super::*;
use crate::membership::{
    MAX_REASON_BYTES, MembershipRecord, MembershipState, NodeRetirement, PROTOCOL_VERSION,
};
use uuid::Uuid;

#[derive(Clone)]
pub(crate) struct MembershipRuntime {
    pub state: Arc<Mutex<MembershipState>>,
    pub notify: Arc<Notify>,
    pub repair_notify: Arc<Notify>,
    pub generation: Arc<AtomicU64>,
}

impl MembershipRuntime {
    pub fn new(state: MembershipState) -> Self {
        Self {
            state: Arc::new(Mutex::new(state)),
            notify: Arc::new(Notify::new()),
            repair_notify: Arc::new(Notify::new()),
            generation: Arc::new(AtomicU64::new(0)),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RetireRequest {
    pub reason: String,
    pub confirm_node_id: NodeId,
    pub idempotency_key: Uuid,
}

#[derive(Debug, Serialize)]
pub(crate) struct RetirementStatus {
    pub retirement: NodeRetirement,
    pub applied_locally: bool,
    pub applied_nodes: Vec<NodeId>,
    pub pending_nodes: Vec<NodeId>,
    pub replication_factor: usize,
    pub eligible_nodes: usize,
    pub policy_capacity_sufficient: bool,
    pub policy_warnings: Vec<String>,
}

#[derive(Debug, Serialize)]
pub(crate) struct RetirementPreflight {
    node: NodeDescriptor,
    known_subjects: usize,
    subjects_without_another_online_source: usize,
    remaining_online_nodes: usize,
    replication_factor: usize,
    policy_warnings: Vec<String>,
    blockers: Vec<String>,
    compatibility_warnings: Vec<String>,
}

fn membership_compatibility(
    cluster: &ClusterService,
    membership: &MembershipState,
    excluding: NodeId,
) -> (Vec<String>, Vec<String>) {
    let mut blockers = Vec::new();
    let mut warnings = Vec::new();
    for peer in cluster.peer_candidates() {
        if peer.node_id == excluding
            || peer.node_id == cluster.summary().local_node_id
            || membership.supports(peer.node_id)
        {
            continue;
        }
        if peer.status == cluster::NodeStatus::Online {
            blockers.push(format!(
                "Online host {} must support membership retirement; upgrade it and wait for synchronization",
                peer.node_id
            ));
        } else {
            warnings.push(format!(
                "Offline host {} has unknown or unsupported software and must upgrade and synchronize membership before rejoining",
                peer.node_id
            ));
        }
    }
    blockers.sort();
    warnings.sort();
    (blockers, warnings)
}

fn policy_warnings(cluster: &ClusterService, excluding: NodeId) -> Vec<String> {
    let policy = cluster.summary().policy;
    let nodes: Vec<_> = cluster
        .list_nodes()
        .into_iter()
        .filter(|node| node.node_id != excluding && node.status == cluster::NodeStatus::Online)
        .collect();
    let mut warnings = Vec::new();
    if nodes.len() < policy.replication_factor {
        warnings.push(format!(
            "{} online hosts remain for replication factor {}",
            nodes.len(),
            policy.replication_factor
        ));
    }
    for (label, required) in policy.min_distinct_labels {
        let available: HashSet<_> = nodes
            .iter()
            .filter_map(|node| node.labels.get(&label))
            .collect();
        if available.len() < required {
            warnings.push(format!(
                "{} distinct {label} labels remain; policy requires {required}",
                available.len()
            ));
        }
    }
    warnings.sort();
    warnings
}

#[derive(Debug)]
pub(crate) struct RetirementError {
    pub status: StatusCode,
    pub message: String,
}

impl RetirementError {
    fn new(status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
        }
    }
}

impl IntoResponse for RetirementError {
    fn into_response(self) -> Response {
        (self.status, Json(json!({ "error": self.message }))).into_response()
    }
}

impl From<anyhow::Error> for RetirementError {
    fn from(error: anyhow::Error) -> Self {
        warn!(error = %error, "membership operation failed");
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed to persist cluster membership",
        )
    }
}

/// The caller holds the membership writer lock through persistence and publication.
/// Derived topology writes cannot erase this append-only ledger.
async fn commit_records(
    state: &ServerState,
    current: &mut MembershipState,
    records: &[MembershipRecord],
) -> Result<bool> {
    let mut next = current.clone();
    next.merge(records)?;
    let mut generated = vec![MembershipRecord::Supports {
        cluster_id: state.cluster_id,
        node_id: state.node_id,
        protocol_version: PROTOCOL_VERSION,
    }];
    for record in next.retirements() {
        if !next.applied_by(record.retirement_id, state.node_id) {
            generated.push(MembershipRecord::Applied {
                cluster_id: state.cluster_id,
                retirement_id: record.retirement_id,
                node_id: state.node_id,
            });
        }
    }
    next.merge(&generated)?;
    let known: HashSet<_> = current
        .records()
        .iter()
        .map(MembershipRecord::key)
        .collect();
    let delta: Vec<_> = next
        .records()
        .into_iter()
        .filter(|record| !known.contains(&record.key()))
        .collect();
    if delta.is_empty() {
        return Ok(false);
    }
    let peer_applied = delta.iter().any(|record| matches!(record, MembershipRecord::Applied { node_id, .. } if *node_id != state.node_id));
    let added_retirement = delta
        .iter()
        .any(|record| matches!(record, MembershipRecord::Retirement(_)));
    let persister = {
        read_store(state, "membership.clone_persister")
            .await
            .membership_persister()
    };
    persister.persist(&delta).await?;
    {
        let mut cluster = state.cluster.lock().await;
        for record in &delta {
            if let MembershipRecord::Retirement(retirement) = record {
                cluster.retire_node(retirement.target_node_id);
            }
        }
        for peer in cluster.peer_candidates() {
            if peer.node_id != state.node_id
                && next.has_retirements()
                && (!next.supports(peer.node_id) || !next.peer_is_current(peer.node_id))
            {
                cluster.require_membership_sync(peer.node_id);
            }
        }
        if !cluster.is_retired(state.node_id)
            && cluster
                .peer_candidates()
                .iter()
                .all(|peer| peer.node_id == state.node_id)
        {
            cluster.mark_membership_synced(state.node_id);
        }
    }
    *current = next;
    state.membership.notify.notify_one();
    if peer_applied {
        state.membership.repair_notify.notify_one();
    }
    if added_retirement {
        state.membership.generation.fetch_add(1, Ordering::SeqCst);
        if let Err(error) = persist_cluster_topology_state(state).await {
            warn!(%error, "retirement is durable; derived topology persistence will be rebuilt on restart");
        }
        state.membership.repair_notify.notify_one();
    }
    Ok(true)
}

pub(crate) async fn apply_records(
    state: &ServerState,
    records: &[MembershipRecord],
) -> Result<bool> {
    // A disconnected request must not cancel publication after the database commits.
    let state = state.clone();
    let records = records.to_vec();
    tokio::spawn(async move {
        let mut current = state.membership.state.lock().await;
        commit_records(&state, &mut current, &records).await
    })
    .await
    .context("membership apply task failed")?
}

async fn status_locked(
    state: &ServerState,
    membership: &MembershipState,
    retirement: NodeRetirement,
) -> RetirementStatus {
    let cluster = state.cluster.lock().await;
    let summary = cluster.summary();
    let policy_warnings = policy_warnings(&cluster, retirement.target_node_id);
    let (applied_nodes, pending_nodes) = cluster
        .peer_candidates()
        .into_iter()
        .filter(|node| !cluster.is_retired(node.node_id))
        .map(|node| node.node_id)
        .partition(|node| membership.applied_by(retirement.retirement_id, *node));
    let applied_locally = membership.applied_by(retirement.retirement_id, state.node_id);
    RetirementStatus {
        retirement,
        applied_locally,
        applied_nodes,
        pending_nodes,
        replication_factor: summary.policy.replication_factor,
        eligible_nodes: summary.online_nodes,
        policy_capacity_sufficient: policy_warnings.is_empty(),
        policy_warnings,
    }
}

pub(crate) async fn create_retirement(
    state: &ServerState,
    node_id: NodeId,
    request: &RetireRequest,
    actor: &str,
) -> std::result::Result<RetirementStatus, RetirementError> {
    let state = state.clone();
    let request = request.clone();
    let actor = actor.to_owned();
    tokio::spawn(async move { create_retirement_inner(&state, node_id, &request, &actor).await })
        .await
        .map_err(|error| RetirementError::from(anyhow!(error)))?
}

async fn create_retirement_inner(
    state: &ServerState,
    node_id: NodeId,
    request: &RetireRequest,
    actor: &str,
) -> std::result::Result<RetirementStatus, RetirementError> {
    if request.confirm_node_id != node_id
        || request.reason.trim().is_empty()
        || request.reason.len() > MAX_REASON_BYTES
        || request.idempotency_key.is_nil()
    {
        return Err(RetirementError::new(
            StatusCode::BAD_REQUEST,
            "Confirm the target node ID and provide a reason and idempotency key",
        ));
    }
    let mut membership = state.membership.state.lock().await;
    let existing = membership.retirements();
    if let Some(record) = existing.iter().find(|record| {
        record.initiated_by_node_id == state.node_id && record.request_id == request.idempotency_key
    }) {
        if record.target_node_id != node_id || record.reason != request.reason.trim() {
            return Err(RetirementError::new(
                StatusCode::CONFLICT,
                "Idempotency key was already used with different parameters",
            ));
        }
        return Ok(status_locked(state, &membership, record.clone()).await);
    }
    if node_id == state.node_id {
        return Err(RetirementError::new(
            StatusCode::CONFLICT,
            "The local node cannot remove itself",
        ));
    }
    if let Some(record) = existing
        .into_iter()
        .find(|record| record.target_node_id == node_id)
    {
        return Ok(status_locked(state, &membership, record).await);
    }
    let (hostname, quic_endpoint_ids) = {
        let mut cluster = state.cluster.lock().await;
        if cluster.is_retired(state.node_id) {
            return Err(RetirementError::new(
                StatusCode::CONFLICT,
                "This node is retired",
            ));
        }
        cluster.update_health_and_detect_offline_transition();
        let peers = cluster.peer_candidates();
        let target = peers
            .iter()
            .find(|peer| peer.node_id == node_id)
            .ok_or_else(|| RetirementError::new(StatusCode::NOT_FOUND, "Unknown cluster node"))?;
        if target.status == cluster::NodeStatus::Online {
            return Err(RetirementError::new(
                StatusCode::CONFLICT,
                "Only offline hosts can be permanently removed",
            ));
        }
        let (blockers, _) = membership_compatibility(&cluster, &membership, node_id);
        if !blockers.is_empty() {
            return Err(RetirementError::new(
                StatusCode::CONFLICT,
                blockers.join("; "),
            ));
        }
        (
            target.hostname.clone(),
            target
                .reachability
                .peer_direct_candidates
                .iter()
                .filter(|candidate| candidate.kind == CandidateKind::DirectQuic)
                .filter_map(|candidate| endpoint_id_from_candidate(candidate).ok())
                .take(16)
                .collect(),
        )
    };
    let retirement = NodeRetirement {
        schema_version: 1,
        retirement_id: Uuid::new_v4(),
        cluster_id: state.cluster_id,
        target_node_id: node_id,
        initiated_by_node_id: state.node_id,
        request_id: request.idempotency_key,
        hostname,
        quic_endpoint_ids,
        actor: actor.chars().take(128).collect(),
        reason: request.reason.trim().to_string(),
        created_at_unix: unix_ts(),
    };
    commit_records(
        state,
        &mut membership,
        &[MembershipRecord::Retirement(retirement.clone())],
    )
    .await?;
    Ok(status_locked(state, &membership, retirement).await)
}

/// Token callers are not browser sessions. Browser mutations must be same-origin.
async fn authorize_admin_membership(
    state: &ServerState,
    headers: &HeaderMap,
    mutation: bool,
    details: serde_json::Value,
) -> std::result::Result<AdminRequestMetadata, StatusCode> {
    let authorization = authorize_admin_request(
        state,
        headers,
        "cluster_membership_retirement",
        !mutation,
        true,
        details,
    )
    .await?;
    if mutation
        && current_admin_session_expiry(state, headers).await.is_some()
        && !state
            .access
            .admin_control
            .admin_token
            .as_deref()
            .is_some_and(|expected| token_matches(expected, admin_token_header_value(headers)))
    {
        let same_origin = headers
            .get(header::ORIGIN)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| reqwest::Url::parse(value).ok())
            .zip(
                headers
                    .get(header::HOST)
                    .and_then(|value| value.to_str().ok()),
            )
            .is_some_and(|(origin, host)| {
                matches!(origin.scheme(), "http" | "https")
                    && origin.username().is_empty()
                    && origin.password().is_none()
                    && origin.authority() == host
            });
        if !same_origin
            || headers
                .get("sec-fetch-site")
                .is_some_and(|value| value != "same-origin" && value != "none")
        {
            return Err(StatusCode::FORBIDDEN);
        }
    }
    Ok(authorization)
}

pub(crate) async fn retire_node(
    State(state): State<ServerState>,
    headers: HeaderMap,
    Path(node_id): Path<NodeId>,
    Json(request): Json<RetireRequest>,
) -> Response {
    let mut details = json!({ "target_node_id": node_id, "reason": request.reason });
    let auth = match authorize_admin_membership(&state, &headers, true, details.clone()).await {
        Ok(auth) => auth,
        Err(status) => return status.into_response(),
    };
    let result = create_retirement(
        &state,
        node_id,
        &request,
        auth.actor.as_deref().unwrap_or("admin-token"),
    )
    .await;
    if let Ok(status) = &result {
        details["retirement_id"] = json!(status.retirement.retirement_id);
    }
    let outcome = if result.is_ok() { "accepted" } else { "failed" };
    append_admin_audit(
        &state,
        "cluster_membership_retirement",
        &auth,
        true,
        false,
        true,
        outcome,
        details,
    )
    .await;
    match result {
        Ok(status) => (StatusCode::ACCEPTED, Json(status)).into_response(),
        Err(error) => error.into_response(),
    }
}

pub(crate) async fn retire_legacy(
    state: ServerState,
    headers: HeaderMap,
    node_id: NodeId,
) -> Response {
    let request = RetireRequest {
        reason: "Permanently removed through the cluster node API".into(),
        confirm_node_id: node_id,
        idempotency_key: Uuid::new_v4(),
    };
    let response = retire_node(State(state), headers, Path(node_id), Json(request)).await;
    if response.status() == StatusCode::ACCEPTED {
        StatusCode::NO_CONTENT.into_response()
    } else {
        response
    }
}

pub(crate) async fn list_retirements(
    State(state): State<ServerState>,
    headers: HeaderMap,
) -> Response {
    if let Err(status) = authorize_admin_membership(&state, &headers, false, json!({})).await {
        return status.into_response();
    }
    let membership = state.membership.state.lock().await;
    let mut results = Vec::new();
    for record in membership.retirements() {
        results.push(status_locked(&state, &membership, record).await);
    }
    Json(results).into_response()
}

pub(crate) async fn retirement_status(
    State(state): State<ServerState>,
    headers: HeaderMap,
    Path(retirement_id): Path<Uuid>,
) -> Response {
    if let Err(status) = authorize_admin_membership(
        &state,
        &headers,
        false,
        json!({ "retirement_id": retirement_id }),
    )
    .await
    {
        return status.into_response();
    }
    let membership = state.membership.state.lock().await;
    match membership
        .retirements()
        .into_iter()
        .find(|record| record.retirement_id == retirement_id)
    {
        Some(record) => Json(status_locked(&state, &membership, record).await).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

pub(crate) async fn retirement_preflight(
    State(state): State<ServerState>,
    headers: HeaderMap,
    Path(node_id): Path<NodeId>,
) -> Response {
    if let Err(status) = authorize_admin_membership(
        &state,
        &headers,
        false,
        json!({ "target_node_id": node_id }),
    )
    .await
    {
        return status.into_response();
    }
    let membership = state.membership.state.lock().await;
    let mut cluster = state.cluster.lock().await;
    cluster.update_health_and_detect_offline_transition();
    let Some(node) = cluster
        .peer_candidates()
        .into_iter()
        .find(|node| node.node_id == node_id)
    else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let (known_subjects, subjects_without_another_online_source) =
        cluster.retirement_impact(node_id);
    let summary = cluster.summary();
    let (blockers, compatibility_warnings) =
        membership_compatibility(&cluster, &membership, node_id);
    Json(RetirementPreflight {
        node,
        blockers,
        compatibility_warnings,
        known_subjects,
        subjects_without_another_online_source,
        remaining_online_nodes: summary.online_nodes.saturating_sub(usize::from(
            cluster
                .node(node_id)
                .is_some_and(|node| node.status == cluster::NodeStatus::Online),
        )),
        replication_factor: summary.policy.replication_factor,
        policy_warnings: policy_warnings(&cluster, node_id),
    })
    .into_response()
}
