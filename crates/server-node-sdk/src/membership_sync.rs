//! Bounded control-plane delivery, catch-up, and membership authorization.
use super::*;
use crate::membership::{MembershipRecord, PAGE_SIZE, PROTOCOL_VERSION};
use futures_util::StreamExt;
use uuid::Uuid;

pub(crate) const EXCHANGE_PATH: &str = "/cluster/membership/retirements";
const EXCHANGE_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Default, Deserialize)]
pub(crate) struct MembershipQuery {
    pub after: Option<String>,
    pub known_digest: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
struct MembershipPage {
    protocol_version: u32,
    cluster_id: ClusterId,
    node_id: NodeId,
    records: Vec<MembershipRecord>,
    digest: String,
    unchanged: bool,
    next_cursor: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
pub(crate) struct MembershipBatch {
    pub sender: NodeDescriptor,
    pub records: Vec<MembershipRecord>,
    #[serde(default)]
    pub complete: bool,
}

#[derive(Debug, Serialize, Deserialize)]
struct MembershipAck {
    cluster_id: ClusterId,
    node_id: NodeId,
    applied_retirement_ids: Vec<Uuid>,
}

pub(crate) fn is_membership_exchange(path: &str) -> bool {
    let path = path.split('?').next().unwrap_or(path);
    transport_service::strip_public_api_v1_prefix(path) == EXCHANGE_PATH
}

/// Called for every request, including existing TLS, QUIC, and relay sessions.
pub(crate) async fn authorize_peer(
    state: &ServerState,
    caller: &InternalCaller,
    method: &str,
    path: &str,
) -> std::result::Result<(), StatusCode> {
    if caller.cluster_id != state.cluster_id {
        return Err(StatusCode::FORBIDDEN);
    }
    let exchange = is_membership_exchange(path);
    let (local_retired, local_ready, caller_retired, admitted) = {
        let mut cluster = state.cluster.lock().await;
        // The cluster-bound transport identity proves liveness even when admission
        // refuses this operation. Updating health must never admit a pending peer.
        cluster.touch_heartbeat(caller.node_id, None, None, None, None, None);
        (
            cluster.is_retired(state.node_id),
            cluster.membership_ready(),
            cluster.is_retired(caller.node_id),
            cluster.node(caller.node_id).is_some(),
        )
    };
    if caller_retired && !(exchange && method == "GET") {
        return Err(StatusCode::GONE);
    }
    if local_retired && !(exchange && method == "GET") {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    if exchange {
        return Ok(());
    }
    if !local_ready {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    let membership = state.membership.state.lock().await;
    if membership.has_retirements() && (!admitted || !membership.peer_is_current(caller.node_id)) {
        return Err(StatusCode::CONFLICT);
    }
    Ok(())
}

pub(crate) async fn export_membership(
    State(state): State<ServerState>,
    caller: InternalCaller,
    Query(query): Query<MembershipQuery>,
) -> Response {
    if let Err(status) = authorize_peer(&state, &caller, "GET", EXCHANGE_PATH).await {
        return status.into_response();
    }
    if query
        .after
        .as_ref()
        .is_some_and(|cursor| cursor.len() > 160)
    {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let retired_caller = state.cluster.lock().await.is_retired(caller.node_id);
    let membership = state.membership.state.lock().await;
    let digest = membership.digest();
    if query.known_digest.as_ref().is_some_and(|value| {
        value.len() != 64 || !value.bytes().all(|byte| byte.is_ascii_hexdigit())
    }) {
        return StatusCode::BAD_REQUEST.into_response();
    }
    if !retired_caller
        && query.after.is_none()
        && query.known_digest.as_deref() == Some(digest.as_str())
    {
        return Json(MembershipPage {
            protocol_version: PROTOCOL_VERSION,
            cluster_id: state.cluster_id,
            node_id: state.node_id,
            records: Vec::new(),
            digest,
            unchanged: true,
            next_cursor: None,
        })
        .into_response();
    }
    let mut records: Vec<_> = membership.records().into_iter().filter(|record| {
        (!retired_caller || matches!(record, MembershipRecord::Retirement(event) if event.target_node_id == caller.node_id))
            && query.after.as_ref().is_none_or(|cursor| record.key() > *cursor)
    }).take(PAGE_SIZE + 1).collect();
    let next_cursor = if records.len() > PAGE_SIZE {
        records.truncate(PAGE_SIZE);
        records.last().map(MembershipRecord::key)
    } else {
        None
    };
    Json(MembershipPage {
        protocol_version: PROTOCOL_VERSION,
        cluster_id: state.cluster_id,
        node_id: state.node_id,
        records,
        digest,
        unchanged: false,
        next_cursor,
    })
    .into_response()
}

pub(crate) async fn import_membership(
    State(state): State<ServerState>,
    caller: InternalCaller,
    Json(batch): Json<MembershipBatch>,
) -> Response {
    if let Err(status) = authorize_peer(&state, &caller, "POST", EXCHANGE_PATH).await {
        return status.into_response();
    }
    if batch.sender.node_id != caller.node_id || batch.records.len() > PAGE_SIZE {
        return StatusCode::BAD_REQUEST.into_response();
    }
    // Validate before spawning the cancellation-safe durable apply task.
    let mut validated = state.membership.state.lock().await.clone();
    if let Err(error) = validated.merge(&batch.records) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": error.to_string() })),
        )
            .into_response();
    }
    if let Err(error) = membership_service::apply_records(&state, &batch.records).await {
        warn!(%error, "failed importing cluster membership");
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    let applied_retirement_ids = batch
        .records
        .iter()
        .filter_map(|record| match record {
            MembershipRecord::Retirement(event) => Some(event.retirement_id),
            _ => None,
        })
        .collect();
    {
        let membership = state.membership.state.lock().await;
        let mut cluster = state.cluster.lock().await;
        if !cluster.is_retired(caller.node_id) && !cluster.is_retired(state.node_id) {
            cluster.register_node(batch.sender);
            if batch.complete
                && membership.supports(caller.node_id)
                && membership.peer_is_current(caller.node_id)
            {
                cluster.mark_membership_synced(caller.node_id);
            }
        }
    }
    Json(MembershipAck {
        cluster_id: state.cluster_id,
        node_id: state.node_id,
        applied_retirement_ids,
    })
    .into_response()
}

async fn membership_request(
    state: &ServerState,
    peer: &NodeDescriptor,
    method: reqwest::Method,
    path: &str,
    body: Vec<u8>,
) -> Result<PeerHttpResponse> {
    let response = tokio::time::timeout(
        EXCHANGE_TIMEOUT,
        execute_peer_request(
            state,
            peer,
            method,
            path,
            vec![
                RelayHttpHeader {
                    name: "content-type".into(),
                    value: "application/json".into(),
                },
                RelayHttpHeader {
                    name: ADMIN_SOURCE_NODE_HEADER.into(),
                    value: state.node_id.to_string(),
                },
            ],
            body,
        ),
    )
    .await
    .context("membership exchange timed out")??;
    // An authenticated peer response proves liveness even when negotiation fails.
    // This updates health only; membership admission still requires a full exchange.
    state
        .cluster
        .lock()
        .await
        .touch_heartbeat(peer.node_id, None, None, None, None, None);
    anyhow::ensure!(
        response.body.len() <= 512 * 1024,
        "membership response exceeds size limit"
    );
    Ok(response)
}

/// Pull before advertising the peer as ready, then push decisions and durable receipts.
pub(crate) async fn sync_peer_once(state: &ServerState, peer: &NodeDescriptor) -> Result<()> {
    let known_digest = state.membership.state.lock().await.digest();
    let mut peer_digest: Option<String> = None;
    let mut cursor: Option<String> = None;
    for page_index in 0..1024 {
        let path = match &cursor {
            None => format!("{EXCHANGE_PATH}?known_digest={known_digest}"),
            Some(cursor) => format!(
                "{EXCHANGE_PATH}?after={}",
                utf8_percent_encode(cursor, percent_encoding::NON_ALPHANUMERIC)
            ),
        };
        let response =
            membership_request(state, peer, reqwest::Method::GET, &path, Vec::new()).await?;
        if response.status == 404 {
            let membership = state.membership.state.lock().await;
            anyhow::ensure!(
                !membership.has_retirements(),
                "legacy peer does not support active membership retirements"
            );
            let mut cluster = state.cluster.lock().await;
            let resumed = !cluster.membership_ready() || cluster.node(peer.node_id).is_none();
            cluster.mark_membership_synced(peer.node_id);
            cluster.mark_membership_synced(state.node_id);
            if resumed {
                state.membership.repair_notify.notify_one();
            }
            return Ok(());
        }
        anyhow::ensure!(
            response.is_success(),
            "membership exchange returned HTTP {}",
            response.status
        );
        let page: MembershipPage = response.json()?;
        anyhow::ensure!(
            page.cluster_id == state.cluster_id
                && page.node_id == peer.node_id
                && page.protocol_version == PROTOCOL_VERSION,
            "invalid membership peer identity or protocol"
        );
        anyhow::ensure!(
            page.records.len() <= PAGE_SIZE,
            "membership page exceeds record limit"
        );
        if page.unchanged {
            anyhow::ensure!(
                page_index == 0
                    && page.digest == known_digest
                    && page.records.is_empty()
                    && page.next_cursor.is_none(),
                "invalid unchanged membership response"
            );
        }
        if let Some(expected) = &peer_digest {
            anyhow::ensure!(
                expected == &page.digest,
                "membership changed during paginated catch-up; retry before admission"
            );
        } else {
            peer_digest = Some(page.digest.clone());
        }
        let mut records = page.records;
        records.push(MembershipRecord::Supports {
            cluster_id: state.cluster_id,
            node_id: peer.node_id,
            protocol_version: PROTOCOL_VERSION,
        });
        membership_service::apply_records(state, &records).await?;
        if state.cluster.lock().await.is_retired(state.node_id) {
            return Ok(());
        }
        if let Some(next) = page.next_cursor {
            anyhow::ensure!(
                cursor.as_ref().is_none_or(|previous| next > *previous),
                "membership cursor did not advance"
            );
            cursor = Some(next);
            anyhow::ensure!(
                page_index < 1023,
                "membership catch-up exceeded page budget"
            );
        } else {
            break;
        }
    }
    let (records, sender, local_digest) = {
        let membership = state.membership.state.lock().await;
        let cluster = state.cluster.lock().await;
        (
            membership.records(),
            cluster
                .peer_candidates()
                .into_iter()
                .find(|node| node.node_id == state.node_id)
                .context("local node is not available for membership exchange")?,
            membership.digest(),
        )
    };
    if peer_digest.as_deref() != Some(local_digest.as_str()) {
        let chunk_count = records.len().div_ceil(PAGE_SIZE);
        for (index, records) in records.chunks(PAGE_SIZE).enumerate() {
            let batch = MembershipBatch {
                sender: sender.clone(),
                records: records.to_vec(),
                complete: index + 1 == chunk_count,
            };
            let response = membership_request(
                state,
                peer,
                reqwest::Method::POST,
                EXCHANGE_PATH,
                serde_json::to_vec(&batch)?,
            )
            .await?;
            anyhow::ensure!(
                response.is_success(),
                "membership apply returned HTTP {}",
                response.status
            );
            let ack: MembershipAck = response.json()?;
            anyhow::ensure!(
                ack.cluster_id == state.cluster_id && ack.node_id == peer.node_id,
                "invalid membership acknowledgement identity"
            );
            let sent: HashSet<_> = records
                .iter()
                .filter_map(|record| match record {
                    MembershipRecord::Retirement(event) => Some(event.retirement_id),
                    _ => None,
                })
                .collect();
            anyhow::ensure!(
                ack.applied_retirement_ids.len() <= PAGE_SIZE
                    && ack
                        .applied_retirement_ids
                        .iter()
                        .all(|id| sent.contains(id)),
                "invalid membership acknowledgement records"
            );
            let receipts: Vec<_> = ack
                .applied_retirement_ids
                .into_iter()
                .map(|retirement_id| MembershipRecord::Applied {
                    cluster_id: state.cluster_id,
                    retirement_id,
                    node_id: peer.node_id,
                })
                .collect();
            membership_service::apply_records(state, &receipts).await?;
        }
    }
    {
        let membership = state.membership.state.lock().await;
        let mut cluster = state.cluster.lock().await;
        if !cluster.is_retired(peer.node_id) && membership.peer_is_current(peer.node_id) {
            let resumed = !cluster.membership_ready() || cluster.node(peer.node_id).is_none();
            cluster.mark_membership_synced(peer.node_id);
            cluster.mark_membership_synced(state.node_id);
            if resumed {
                state.membership.repair_notify.notify_one();
            }
        }
    }
    Ok(())
}

pub(crate) fn spawn_membership_synchronizer(
    state: ServerState,
    interval_secs: u64,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(interval_secs.max(5)));
        let mut backoff: HashMap<NodeId, (Instant, u32)> = HashMap::new();
        let mut generation = 0;
        loop {
            tokio::select! { _ = ticker.tick() => {}, _ = state.membership.notify.notified() => {} }
            if state.cluster.lock().await.is_retired(state.node_id) {
                continue;
            }
            let next_generation = state.membership.generation.load(Ordering::SeqCst);
            if next_generation != generation {
                backoff.clear();
                generation = next_generation;
            }
            let peers = state
                .cluster
                .lock()
                .await
                .peer_candidates()
                .into_iter()
                .filter(|peer| {
                    peer.node_id != state.node_id
                        && backoff
                            .get(&peer.node_id)
                            .is_none_or(|(deadline, _)| *deadline <= Instant::now())
                })
                .collect::<Vec<_>>();
            let mut exchanges = futures_util::stream::iter(peers.into_iter().map(|peer| {
                let state = state.clone();
                async move {
                    let result = sync_peer_once(&state, &peer).await;
                    (peer.node_id, result)
                }
            }))
            .buffer_unordered(4);
            while let Some((node_id, result)) = exchanges.next().await {
                match result {
                    Ok(()) => {
                        backoff.remove(&node_id);
                    }
                    Err(error) => {
                        let failures = backoff
                            .get(&node_id)
                            .map_or(1, |(_, count)| count.saturating_add(1));
                        let delay = Duration::from_secs(
                            (5_u64.saturating_mul(1 << failures.min(6))).min(300),
                        );
                        backoff.insert(node_id, (Instant::now() + delay, failures));
                        tracing::debug!(%node_id, %error, "membership exchange will retry");
                    }
                }
            }
        }
    })
}
