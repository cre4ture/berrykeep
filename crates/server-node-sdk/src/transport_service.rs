use anyhow::{Context, Result};
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, Request, StatusCode, Uri};
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use bytes::Bytes;
use percent_encoding::percent_decode_str;
use std::borrow::Cow;
use tower::ServiceExt;

use crate::{
    BufferedTransportRequest, BufferedTransportResponse, InternalCaller,
    PUBLIC_API_V1_MEDIA_THUMBNAIL_ROUTE, PUBLIC_API_V1_PREFIX, ServerState,
    StoreIndexChangeWaitQuery, StoreIndexDeltaQuery, StoreIndexQuery, TransportHeader,
    build_internal_peer_api, cluster_status, commit_version, complete_upload_session_route,
    confirm_version, copy_object_path, delete_object, delete_object_by_id, delete_object_by_query,
    delete_upload_session, enroll_client_device, execute_replication_cleanup, get_media_thumbnail,
    get_media_thumbnail_response, get_object, get_object_by_id, get_object_response,
    get_store_index_delta, get_upload_session, head_object, health, latency_diagnostic,
    list_gallery_map_cluster_entries, list_gallery_map_clusters, list_nodes, list_snapshots,
    list_store_history, list_store_index, list_store_index_response, list_tombstone_archives,
    list_versions, list_versions_response, placement_for_key, process_stats_current,
    process_stats_history, put_object, put_object_by_id, reconcile_from_node,
    redeem_client_bootstrap_claim, rename_object_by_id, rename_object_path,
    rendezvous_contact_config, renew_device_rendezvous_identity, replication, replication_plan,
    request_has_admin_auth, require_client_auth, require_client_or_admin_auth,
    require_internal_caller, require_signed_client_auth, restore_history_entries,
    restore_snapshot_path, restore_version_path, run_cleanup, run_tombstone_archive_purge,
    run_tombstone_archive_restore, run_tombstone_compaction, s3_frontend, set_media_labels,
    start_upload_session, storage_stats_current, storage_stats_history, store_index_delta_response,
    transport_headers_from_response, trigger_replication_audit, upload_session_chunk,
    validate_client_auth_request, wait_for_store_index_change, web_maps, web_service_proxy,
};

#[derive(Clone)]
pub(super) enum TransportExecutionScope {
    Public,
    /// Compatibility identity from a relay without end-to-end authentication.
    Internal(InternalCaller),
    VerifiedInternal(InternalCaller),
}

impl TransportExecutionScope {
    /// Called only after the mode-specific relay handshake has completed.
    pub(super) fn from_relay_peer(
        caller: InternalCaller,
        mode: transport_sdk::RelayTunnelSecurityMode,
    ) -> Self {
        match mode {
            transport_sdk::RelayTunnelSecurityMode::InnerMtls => Self::VerifiedInternal(caller),
            transport_sdk::RelayTunnelSecurityMode::LegacyPlaintext => Self::Internal(caller),
        }
    }
}

pub(super) fn strip_public_api_v1_prefix(path: &str) -> &str {
    if let Some(rest) = path.strip_prefix(PUBLIC_API_V1_PREFIX)
        && !rest.is_empty()
        && (rest.starts_with('/') || rest.starts_with('?'))
    {
        rest
    } else {
        path
    }
}

pub(super) fn normalize_public_api_v1_path_and_query(path_and_query: &str) -> Cow<'_, str> {
    let normalized = strip_public_api_v1_prefix(path_and_query);
    if normalized == path_and_query {
        Cow::Borrowed(path_and_query)
    } else {
        Cow::Owned(normalized.to_string())
    }
}

fn is_reserved_store_api_path(path: &str) -> bool {
    matches!(
        path,
        "/store/history"
            | "/store/history/restore"
            | "/store/index"
            | "/store/index/delta"
            | "/store/index/changes/wait"
    ) || path.starts_with("/store/uploads/")
}

fn is_legacy_gallery_map_api_path(path: &str) -> bool {
    matches!(path, "/store/map/clusters" | "/store/map/cluster-entries")
}

pub(super) fn is_store_object_path(path_and_query: &str) -> bool {
    let path_only = path_and_query
        .trim()
        .split_once('?')
        .map(|(path, _)| path)
        .unwrap_or(path_and_query.trim());
    let path_only = strip_public_api_v1_prefix(path_only);

    path_only
        .strip_prefix("/store/")
        .is_some_and(|tail| !tail.is_empty() && !is_reserved_store_api_path(path_only))
}

fn is_store_object_rpc_path(path_and_query: &str) -> bool {
    let path_only = path_and_query
        .trim()
        .split_once('?')
        .map(|(path, _)| path)
        .unwrap_or(path_and_query.trim());
    let path_only = strip_public_api_v1_prefix(path_only);
    is_store_object_path(path_only) && !is_legacy_gallery_map_api_path(path_only)
}

pub(super) fn is_streamed_object_read_path(path_and_query: &str) -> bool {
    let path_only = path_and_query
        .trim()
        .split_once('?')
        .map(|(path, _)| path)
        .unwrap_or(path_and_query.trim());
    let path_only = strip_public_api_v1_prefix(path_only);
    if s3_frontend::is_transport_path(path_only) {
        return true;
    }
    is_store_object_path(path_only)
}

pub(super) async fn execute_buffered_transport_request(
    state: &ServerState,
    scope: &TransportExecutionScope,
    request: &BufferedTransportRequest,
) -> Result<BufferedTransportResponse> {
    if let TransportExecutionScope::Internal(caller)
    | TransportExecutionScope::VerifiedInternal(caller) = scope
        && let Err(status) = crate::membership_sync::authorize_peer(
            state,
            caller,
            request.method.trim(),
            request.path.trim(),
        )
        .await
    {
        return buffered_response_from_axum_response(
            request.request_id.clone(),
            status.into_response(),
        )
        .await;
    }
    if matches!(scope, TransportExecutionScope::Public)
        && state.cluster.lock().await.is_retired(state.node_id)
        && !strip_public_api_v1_prefix(request.path.split('?').next().unwrap_or(&request.path))
            .starts_with("/auth/")
    {
        return buffered_response_from_axum_response(
            request.request_id.clone(),
            StatusCode::SERVICE_UNAVAILABLE.into_response(),
        )
        .await;
    }
    if let Some(response) = try_execute_direct_transport_request(state, scope, request).await? {
        return Ok(response);
    }

    execute_fallback_local_router_request(state, scope, request).await
}

async fn try_execute_direct_transport_request(
    state: &ServerState,
    scope: &TransportExecutionScope,
    request: &BufferedTransportRequest,
) -> Result<Option<BufferedTransportResponse>> {
    let method = request.method.trim();
    let raw_path = request.path.trim();
    let normalized_raw_path = normalize_public_api_v1_path_and_query(raw_path);
    let path_only = raw_path
        .split_once('?')
        .map(|(path, _)| path)
        .unwrap_or(raw_path);
    let path_only = strip_public_api_v1_prefix(path_only);
    let headers = header_map_from_transport_headers(&request.headers)?;

    let response = match (method, path_only) {
        ("GET", "/health") => Some(health(State(state.clone())).await.into_response()),
        ("GET", "/cluster/status") => {
            if let Some(response) = authorize_direct_transport_fast_path(
                state,
                scope,
                &request.request_id,
                &headers,
                method,
                raw_path,
                DirectAuthPolicy::ClientOrAdmin,
            )
            .await?
            {
                return Ok(Some(response));
            }
            Some(cluster_status(State(state.clone())).await.into_response())
        }
        ("GET", "/cluster/nodes") => {
            if let Some(response) = authorize_direct_transport_fast_path(
                state,
                scope,
                &request.request_id,
                &headers,
                method,
                raw_path,
                DirectAuthPolicy::ClientOrAdmin,
            )
            .await?
            {
                return Ok(Some(response));
            }
            Some(list_nodes(State(state.clone())).await.into_response())
        }
        ("GET", "/diagnostics/latency") => {
            if let Some(response) = authorize_direct_transport_fast_path(
                state,
                scope,
                &request.request_id,
                &headers,
                method,
                raw_path,
                DirectAuthPolicy::Client,
            )
            .await?
            {
                return Ok(Some(response));
            }
            let query = parse_query::<crate::LatencyDiagnosticQuery>(raw_path).map_err(|err| {
                anyhow::anyhow!("failed parsing latency diagnostic query {raw_path}: {err}")
            })?;
            Some(latency_diagnostic(State(state.clone()), Query(query)).await)
        }
        (method @ ("GET" | "HEAD" | "PUT" | "DELETE" | "POST"), path)
            if s3_frontend::is_transport_path(path) =>
        {
            if let Some(response) = authorize_direct_transport_fast_path(
                state,
                scope,
                &request.request_id,
                &headers,
                method,
                raw_path,
                DirectAuthPolicy::Client,
            )
            .await?
            {
                return Ok(Some(response));
            }
            let method = axum::http::Method::from_bytes(method.as_bytes()).map_err(|err| {
                anyhow::anyhow!("failed parsing S3 transport method {method}: {err}")
            })?;
            Some(
                s3_frontend::execute_transport_request(
                    state.clone(),
                    method,
                    raw_path,
                    headers.clone(),
                    Bytes::from(request.body.clone()),
                )
                .await,
            )
        }
        ("GET", "/store/index") => {
            if let Some(response) = authorize_direct_transport_fast_path(
                state,
                scope,
                &request.request_id,
                &headers,
                method,
                raw_path,
                DirectAuthPolicy::Client,
            )
            .await?
            {
                return Ok(Some(response));
            }
            let query = parse_query::<StoreIndexQuery>(&normalized_raw_path).map_err(|err| {
                anyhow::anyhow!("failed parsing store index query {raw_path}: {err}")
            })?;
            Some(list_store_index_response(state, query, PUBLIC_API_V1_MEDIA_THUMBNAIL_ROUTE).await)
        }
        ("GET", "/store/index/delta") => {
            if let Some(response) = authorize_direct_transport_fast_path(
                state,
                scope,
                &request.request_id,
                &headers,
                method,
                raw_path,
                DirectAuthPolicy::Client,
            )
            .await?
            {
                return Ok(Some(response));
            }
            let query =
                parse_query::<StoreIndexDeltaQuery>(&normalized_raw_path).map_err(|err| {
                    anyhow::anyhow!("failed parsing store index delta query {raw_path}: {err}")
                })?;
            Some(
                store_index_delta_response(state, query, PUBLIC_API_V1_MEDIA_THUMBNAIL_ROUTE).await,
            )
        }
        ("GET", "/store/index/changes/wait") => {
            if let Some(response) = authorize_direct_transport_fast_path(
                state,
                scope,
                &request.request_id,
                &headers,
                method,
                raw_path,
                DirectAuthPolicy::Client,
            )
            .await?
            {
                return Ok(Some(response));
            }
            let query =
                parse_query::<StoreIndexChangeWaitQuery>(&normalized_raw_path).map_err(|err| {
                    anyhow::anyhow!(
                        "failed parsing store index change wait query {raw_path}: {err}"
                    )
                })?;
            Some(
                wait_for_store_index_change(State(state.clone()), Query(query))
                    .await
                    .into_response(),
            )
        }
        ("GET", "/media/thumbnail") => {
            if let Some(response) = authorize_direct_transport_fast_path(
                state,
                scope,
                &request.request_id,
                &headers,
                method,
                raw_path,
                DirectAuthPolicy::Client,
            )
            .await?
            {
                return Ok(Some(response));
            }
            let query =
                parse_query::<crate::MediaThumbnailQuery>(&normalized_raw_path).map_err(|err| {
                    anyhow::anyhow!("failed parsing media thumbnail query {raw_path}: {err}")
                })?;
            Some(get_media_thumbnail_response(state, query).await)
        }
        ("GET", path) if path.starts_with("/store/uploads/") => {
            if let Some(response) = authorize_direct_transport_fast_path(
                state,
                scope,
                &request.request_id,
                &headers,
                method,
                raw_path,
                DirectAuthPolicy::Client,
            )
            .await?
            {
                return Ok(Some(response));
            }
            let upload_id = decode_route_tail(path, "/store/uploads/")?;
            Some(
                get_upload_session(State(state.clone()), headers.clone(), Path(upload_id))
                    .await
                    .into_response(),
            )
        }
        ("GET", path) if is_store_object_rpc_path(path) => {
            if let Some(response) = authorize_direct_transport_fast_path(
                state,
                scope,
                &request.request_id,
                &headers,
                method,
                raw_path,
                DirectAuthPolicy::Client,
            )
            .await?
            {
                return Ok(Some(response));
            }
            let query = parse_query::<crate::ObjectGetQuery>(&normalized_raw_path)
                .map_err(|err| anyhow::anyhow!("failed parsing object query {raw_path}: {err}"))?;
            let key = decode_route_tail(path, "/store/")?;
            Some(get_object_response(state, &key, query, &headers, false).await)
        }
        ("HEAD", path) if is_store_object_rpc_path(path) => {
            if let Some(response) = authorize_direct_transport_fast_path(
                state,
                scope,
                &request.request_id,
                &headers,
                method,
                raw_path,
                DirectAuthPolicy::Client,
            )
            .await?
            {
                return Ok(Some(response));
            }
            let query =
                parse_query::<crate::ObjectGetQuery>(&normalized_raw_path).map_err(|err| {
                    anyhow::anyhow!("failed parsing object HEAD query {raw_path}: {err}")
                })?;
            let key = decode_route_tail(path, "/store/")?;
            Some(get_object_response(state, &key, query, &headers, true).await)
        }
        ("GET", path) if path.starts_with("/versions/") => {
            if let Some(response) = authorize_direct_transport_fast_path(
                state,
                scope,
                &request.request_id,
                &headers,
                method,
                raw_path,
                DirectAuthPolicy::Client,
            )
            .await?
            {
                return Ok(Some(response));
            }
            let key = decode_route_tail(path, "/versions/")?;
            Some(
                list_versions_response(state, &key, crate::PUBLIC_API_V1_MEDIA_THUMBNAIL_ROUTE)
                    .await,
            )
        }
        _ => None,
    };

    let Some(response) = response else {
        return Ok(None);
    };
    Ok(Some(
        buffered_response_from_axum_response(request.request_id.clone(), response).await?,
    ))
}

#[derive(Clone, Copy)]
enum DirectAuthPolicy {
    Client,
    ClientOrAdmin,
}

async fn authorize_direct_transport_fast_path(
    state: &ServerState,
    scope: &TransportExecutionScope,
    request_id: &str,
    headers: &HeaderMap,
    method: &str,
    raw_path: &str,
    policy: DirectAuthPolicy,
) -> Result<Option<BufferedTransportResponse>> {
    let authorized: std::result::Result<(), StatusCode> = match scope {
        TransportExecutionScope::Internal(_) | TransportExecutionScope::VerifiedInternal(_) => {
            Ok(())
        }
        TransportExecutionScope::Public => match policy {
            DirectAuthPolicy::Client => {
                if state.access.client_auth_control.require_client_auth {
                    validate_client_auth_request(state, headers, method, raw_path)
                        .await
                        .map(|_| ())
                } else {
                    Ok(())
                }
            }
            DirectAuthPolicy::ClientOrAdmin => {
                if request_has_admin_auth(state, headers).await
                    || !state.access.client_auth_control.require_client_auth
                {
                    Ok(())
                } else {
                    validate_client_auth_request(state, headers, method, raw_path)
                        .await
                        .map(|_| ())
                }
            }
        },
    };

    match authorized {
        Ok(()) => Ok(None),
        Err(status) => Ok(Some(
            buffered_response_from_axum_response(request_id.to_string(), status.into_response())
                .await?,
        )),
    }
}

async fn execute_fallback_local_router_request(
    state: &ServerState,
    scope: &TransportExecutionScope,
    request: &BufferedTransportRequest,
) -> Result<BufferedTransportResponse> {
    let method = request
        .method
        .parse::<axum::http::Method>()
        .with_context(|| {
            format!(
                "invalid multiplexed transport fallback HTTP method {}",
                request.method
            )
        })?;
    let uri: Uri = request.path.parse().with_context(|| {
        format!(
            "invalid multiplexed transport fallback URI {}",
            request.path
        )
    })?;
    let mut builder = Request::builder().method(method).uri(uri);
    for header in &request.headers {
        if header.name.eq_ignore_ascii_case("host")
            || header.name.eq_ignore_ascii_case("content-length")
        {
            continue;
        }
        builder = builder.header(&header.name, &header.value);
    }
    let mut outbound = builder
        .body(Body::from(request.body.clone()))
        .context("failed building fallback local multiplex transport request")?;
    outbound
        .extensions_mut()
        .insert(crate::TransportRequestAuthPath(request.path.clone()));
    if let TransportExecutionScope::Internal(caller)
    | TransportExecutionScope::VerifiedInternal(caller) = scope
    {
        outbound.extensions_mut().insert(caller.clone());
    }
    if matches!(scope, TransportExecutionScope::VerifiedInternal(_)) {
        outbound
            .extensions_mut()
            .insert(crate::VerifiedPeerTransport);
    }

    let response = match scope {
        TransportExecutionScope::Public => build_public_transport_router(state.clone())
            .oneshot(outbound)
            .await
            .context("failed executing public fallback local multiplex transport request")?,
        TransportExecutionScope::Internal(_) | TransportExecutionScope::VerifiedInternal(_) => {
            build_internal_transport_router(state.clone())
                .oneshot(outbound)
                .await
                .context("failed executing internal fallback local multiplex transport request")?
        }
    };
    buffered_response_from_axum_response(request.request_id.clone(), response).await
}

pub(super) fn parse_query<T>(path_and_query: &str) -> Result<T>
where
    T: serde::de::DeserializeOwned,
{
    let uri: Uri = path_and_query
        .parse()
        .with_context(|| format!("invalid transport request URI {path_and_query}"))?;
    Ok(Query::<T>::try_from_uri(&uri)?.0)
}

pub(super) fn decode_route_tail(path: &str, prefix: &str) -> Result<String> {
    let tail = path.strip_prefix(prefix).ok_or_else(|| {
        anyhow::anyhow!("transport request path {path} did not start with {prefix}")
    })?;
    percent_decode_str(tail)
        .decode_utf8()
        .map(|value| value.into_owned())
        .context("failed decoding percent-encoded transport path tail")
}

pub(super) fn header_map_from_transport_headers(headers: &[TransportHeader]) -> Result<HeaderMap> {
    let mut header_map = HeaderMap::new();
    for header in headers {
        let name = header
            .name
            .parse::<axum::http::HeaderName>()
            .with_context(|| format!("invalid transport header name {}", header.name))?;
        let value = HeaderValue::from_str(&header.value)
            .with_context(|| format!("invalid transport header value for {}", header.name))?;
        header_map.append(name, value);
    }
    Ok(header_map)
}

async fn buffered_response_from_axum_response(
    request_id: String,
    response: Response,
) -> Result<BufferedTransportResponse> {
    let (parts, body) = response.into_parts();
    let body = to_bytes(
        body,
        transport_sdk::MAX_BUFFERED_TRANSPORT_RESPONSE_BODY_BYTES,
    )
    .await
    .context("failed buffering transport service response body")?;
    Ok(BufferedTransportResponse {
        request_id,
        status: parts.status.as_u16(),
        headers: transport_headers_from_response(&parts.headers),
        body: body.into(),
    })
}

fn build_public_transport_router(state: ServerState) -> Router {
    // Web service ACLs are device-specific, including when the request reaches
    // the public API through a multiplexed direct or relay transport session.
    let web_service_client_api = Router::new()
        .route(
            "/web-services",
            get(web_service_proxy::list_client_services),
        )
        .layer(middleware::from_fn_with_state(
            state.clone(),
            require_signed_client_auth,
        ));

    let public_client_api = Router::new()
        .route("/diagnostics/latency", get(latency_diagnostic))
        .route(
            "/auth/device/renew-rendezvous-identity",
            post(renew_device_rendezvous_identity),
        )
        .route("/snapshots", get(list_snapshots))
        .route("/store/index", get(list_store_index))
        .route("/store/history", get(list_store_history))
        .route("/store/history/restore", post(restore_history_entries))
        .route("/store/index/delta", get(get_store_index_delta))
        .route("/gallery/map/clusters", get(list_gallery_map_clusters))
        .route(
            "/gallery/map/cluster-entries",
            get(list_gallery_map_cluster_entries),
        )
        // Keep the store-scoped map paths for clients that have not yet migrated.
        .route("/store/map/clusters", get(list_gallery_map_clusters))
        .route(
            "/store/map/cluster-entries",
            get(list_gallery_map_cluster_entries),
        )
        .route(
            "/store/index/changes/wait",
            get(wait_for_store_index_change),
        )
        .route("/store/uploads/start", post(start_upload_session))
        .route(
            "/store/uploads/{upload_id}",
            get(get_upload_session).delete(delete_upload_session),
        )
        .route(
            "/store/uploads/{upload_id}/chunk/{index}",
            put(upload_session_chunk),
        )
        .route(
            "/store/uploads/{upload_id}/complete",
            post(complete_upload_session_route),
        )
        .route("/media/thumbnail", get(get_media_thumbnail))
        .route("/maps/config", get(crate::map_config::public_config))
        .route("/maps/mbtiles-metadata", get(web_maps::mbtiles_metadata))
        .route("/maps/tiles/{z}/{x}/{y}", get(web_maps::xyz_tile))
        .route("/maps/vector-tiles/{z}/{x}/{y}", get(web_maps::vector_tile))
        .route("/maps/fonts/{fontstack}/{range}", get(web_maps::font_range))
        .route(
            "/cluster/rendezvous-contacts",
            get(rendezvous_contact_config::public_config),
        )
        .route("/store/delete", post(delete_object_by_query))
        .route("/store/rename", post(rename_object_path))
        .route("/store/copy", post(copy_object_path))
        .route("/store/labels", post(set_media_labels))
        .route("/store/restore", post(restore_snapshot_path))
        .route(
            "/objects/{object_id}",
            get(get_object_by_id)
                .put(put_object_by_id)
                .delete(delete_object_by_id),
        )
        .route("/objects/{object_id}/rename", post(rename_object_by_id))
        .route(
            "/store/{key}",
            put(put_object)
                .get(get_object)
                .head(head_object)
                .delete(delete_object),
        )
        .route("/versions/{key}", get(list_versions))
        .route(
            "/versions/{key}/confirm/{version_id}",
            post(confirm_version),
        )
        .route(
            "/versions/{key}/restore/{version_id}",
            post(restore_version_path),
        )
        .route("/versions/{key}/commit/{version_id}", post(commit_version))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            require_client_auth,
        ));

    let public_cluster_info_api = Router::new()
        .route("/cluster/status", get(cluster_status))
        .route("/cluster/nodes", get(list_nodes))
        .route("/cluster/replication/plan", get(replication_plan))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            require_client_or_admin_auth,
        ));

    let public_api_v1 = Router::new()
        .route("/health", get(health))
        .route(
            "/auth/bootstrap-claims/redeem",
            post(redeem_client_bootstrap_claim),
        )
        .route("/auth/device/enroll", post(enroll_client_device))
        .route("/storage/stats/current", get(storage_stats_current))
        .route("/storage/stats/history", get(storage_stats_history))
        .route("/process/stats/current", get(process_stats_current))
        .route("/process/stats/history", get(process_stats_history))
        .route("/cluster/placement/{key}", get(placement_for_key))
        .route(
            "/cluster/replication/audit",
            post(trigger_replication_audit),
        )
        .route(
            "/cluster/replication/repair",
            post(replication::execute_replication_repair_public),
        )
        .route(
            "/cluster/replication/cleanup",
            post(execute_replication_cleanup),
        )
        .route("/cluster/reconcile/{node_id}", post(reconcile_from_node))
        .route("/maintenance/cleanup", post(run_cleanup))
        .route(
            "/maintenance/tombstones/compact",
            post(run_tombstone_compaction),
        )
        .route(
            "/maintenance/tombstones/archive",
            get(list_tombstone_archives),
        )
        .route(
            "/maintenance/tombstones/archive/restore",
            post(run_tombstone_archive_restore),
        )
        .route(
            "/maintenance/tombstones/archive/purge",
            post(run_tombstone_archive_purge),
        )
        .merge(public_cluster_info_api.clone())
        .merge(web_service_client_api.clone())
        .merge(public_client_api.clone());

    let legacy_public_api = Router::new()
        .route("/health", get(health))
        .route(
            "/auth/bootstrap-claims/redeem",
            post(redeem_client_bootstrap_claim),
        )
        .route("/auth/device/enroll", post(enroll_client_device))
        .route("/storage/stats/current", get(storage_stats_current))
        .route("/storage/stats/history", get(storage_stats_history))
        .route("/process/stats/current", get(process_stats_current))
        .route("/process/stats/history", get(process_stats_history))
        .route("/cluster/placement/{key}", get(placement_for_key))
        .route(
            "/cluster/replication/audit",
            post(trigger_replication_audit),
        )
        .route(
            "/cluster/replication/repair",
            post(replication::execute_replication_repair_public),
        )
        .route(
            "/cluster/replication/cleanup",
            post(execute_replication_cleanup),
        )
        .route("/cluster/reconcile/{node_id}", post(reconcile_from_node))
        .route("/maintenance/cleanup", post(run_cleanup))
        .route(
            "/maintenance/tombstones/compact",
            post(run_tombstone_compaction),
        )
        .route(
            "/maintenance/tombstones/archive",
            get(list_tombstone_archives),
        )
        .route(
            "/maintenance/tombstones/archive/restore",
            post(run_tombstone_archive_restore),
        )
        .route(
            "/maintenance/tombstones/archive/purge",
            post(run_tombstone_archive_purge),
        )
        .merge(public_cluster_info_api)
        .merge(web_service_client_api)
        .merge(public_client_api);

    Router::new()
        .nest(PUBLIC_API_V1_PREFIX, public_api_v1)
        .merge(legacy_public_api)
        .with_state(state)
}

fn build_internal_transport_router(state: ServerState) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/diagnostics/latency", get(latency_diagnostic))
        .route(
            "/auth/bootstrap-claims/redeem",
            post(redeem_client_bootstrap_claim),
        )
        .route("/auth/device/enroll", post(enroll_client_device))
        .route("/cluster/status", get(cluster_status))
        .route("/cluster/nodes", get(list_nodes))
        .route("/storage/stats/current", get(storage_stats_current))
        .route("/storage/stats/history", get(storage_stats_history))
        .route("/process/stats/current", get(process_stats_current))
        .route("/process/stats/history", get(process_stats_history))
        .route("/cluster/placement/{key}", get(placement_for_key))
        .route("/cluster/replication/plan", get(replication_plan))
        .route("/snapshots", get(list_snapshots))
        .route("/store/index", get(list_store_index))
        .route("/store/index/delta", get(get_store_index_delta))
        .route("/gallery/map/clusters", get(list_gallery_map_clusters))
        .route(
            "/gallery/map/cluster-entries",
            get(list_gallery_map_cluster_entries),
        )
        // Keep the store-scoped map paths for peers that have not yet migrated.
        .route("/store/map/clusters", get(list_gallery_map_clusters))
        .route(
            "/store/map/cluster-entries",
            get(list_gallery_map_cluster_entries),
        )
        .route(
            "/store/index/changes/wait",
            get(wait_for_store_index_change),
        )
        .route("/store/uploads/start", post(start_upload_session))
        .route(
            "/store/uploads/{upload_id}",
            get(get_upload_session).delete(delete_upload_session),
        )
        .route(
            "/store/uploads/{upload_id}/chunk/{index}",
            put(upload_session_chunk),
        )
        .route(
            "/store/uploads/{upload_id}/complete",
            post(complete_upload_session_route),
        )
        .route("/media/thumbnail", get(get_media_thumbnail))
        .route("/store/delete", post(delete_object_by_query))
        .route("/store/rename", post(rename_object_path))
        .route("/store/copy", post(copy_object_path))
        .route("/store/labels", post(set_media_labels))
        .route("/store/restore", post(restore_snapshot_path))
        .route(
            "/objects/{object_id}",
            get(get_object_by_id)
                .put(put_object_by_id)
                .delete(delete_object_by_id),
        )
        .route("/objects/{object_id}/rename", post(rename_object_by_id))
        .route(
            "/store/{key}",
            put(put_object)
                .get(get_object)
                .head(head_object)
                .delete(delete_object),
        )
        .route("/versions/{key}", get(list_versions))
        .route(
            "/versions/{key}/confirm/{version_id}",
            post(confirm_version),
        )
        .route(
            "/versions/{key}/restore/{version_id}",
            post(restore_version_path),
        )
        .route("/versions/{key}/commit/{version_id}", post(commit_version))
        .merge(build_internal_peer_api())
        .with_state(state.clone())
        .layer(middleware::from_fn_with_state(
            state,
            require_internal_caller,
        ))
}

#[cfg(test)]
mod tests {
    use axum::body::Body;
    use axum::http::StatusCode;
    use axum::response::Response;

    use super::*;

    #[test]
    fn streamed_object_read_path_excludes_reserved_routes() {
        assert!(is_streamed_object_read_path("/store/file.txt"));
        assert!(is_streamed_object_read_path(
            "/api/v1/store/folder%2Ffile.txt?version=test"
        ));
        assert!(is_streamed_object_read_path("/s3/demo.example/path.txt"));
        assert!(is_streamed_object_read_path(
            "/api/v1/s3/demo.example/path.txt?versionId=test"
        ));
        assert!(!is_streamed_object_read_path("/store/index"));
        assert!(!is_streamed_object_read_path(
            "/store/index/changes/wait?since=1"
        ));
        assert!(!is_streamed_object_read_path("/store/history"));
        assert!(!is_streamed_object_read_path("/store/history/restore"));
        assert!(is_streamed_object_read_path(
            "/store/map/clusters?version=test"
        ));
        assert!(is_streamed_object_read_path(
            "/api/v1/store/map/cluster-entries?query_token=token&cluster_id=0_0"
        ));
        assert!(!is_store_object_rpc_path("/store/map/clusters"));
        assert!(!is_store_object_rpc_path(
            "/api/v1/store/map/cluster-entries?query_token=token&cluster_id=0_0"
        ));
        assert!(is_streamed_object_read_path("/store/uploads"));
        assert!(!is_streamed_object_read_path("/store/uploads/session-1"));
        assert!(!is_streamed_object_read_path("/cluster/status"));
    }

    #[tokio::test]
    async fn buffered_response_from_axum_response_enforces_body_limit() {
        let oversized = vec![b'X'; transport_sdk::MAX_BUFFERED_TRANSPORT_RESPONSE_BODY_BYTES + 1];
        let response = Response::builder()
            .status(StatusCode::OK)
            .body(Body::from(oversized))
            .expect("response should build");

        let err = buffered_response_from_axum_response("request-id".to_string(), response)
            .await
            .expect_err("oversized buffered transport response should fail");
        assert!(
            err.to_string()
                .contains("failed buffering transport service response body")
        );
    }
}
