use super::*;
use crate::{InternalCaller, membership, membership_service, membership_sync};
use axum::extract::Request;
use axum::middleware;
use axum::middleware::Next;

async fn set_membership_test_endpoint(state: &ServerState, url: &str) -> cluster::NodeDescriptor {
    let mut cluster = state.cluster.lock().await;
    let mut descriptor = cluster.node(state.node_id).unwrap().clone();
    descriptor.reachability.peer_api_url = Some(url.into());
    descriptor.reachability.peer_direct_urls = vec![url.into()];
    descriptor.reachability.peer_direct_candidates.clear();
    cluster.register_node(descriptor.clone());
    descriptor
}

fn serve_membership_test_peer(
    state: ServerState,
    listener: tokio::net::TcpListener,
) -> tokio::task::JoinHandle<()> {
    let cluster_id = state.cluster_id;
    let app = crate::build_internal_peer_api()
        .with_state(state.clone())
        .layer(middleware::from_fn_with_state(
            state,
            crate::require_internal_caller,
        ))
        // Only this localhost fixture substitutes a source header for certificate authentication.
        // Production always derives InternalCaller from the authenticated transport identity.
        .layer(middleware::from_fn(
            move |mut request: Request, next: Next| async move {
                if let Some(node_id) = request
                    .headers()
                    .get("x-berrykeep-node-id")
                    .and_then(|value| value.to_str().ok())
                    .and_then(|value| value.parse::<NodeId>().ok())
                {
                    request.extensions_mut().insert(InternalCaller {
                        node_id,
                        cluster_id,
                    });
                }
                next.run(request).await
            },
        ));
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    })
}

#[tokio::test]
async fn retirement_exchange_propagates_once_and_catches_up_after_origin_loss() {
    let a = build_test_state(1, false, MainTestBackend::Sqlite).await;
    let mut b = build_test_state(1, false, MainTestBackend::Sqlite).await;
    let mut c = build_test_state(1, false, MainTestBackend::Sqlite).await;
    b.cluster_id = a.cluster_id;
    c.cluster_id = a.cluster_id;
    b.membership =
        membership_service::MembershipRuntime::new(membership::MembershipState::new(a.cluster_id));
    c.membership =
        membership_service::MembershipRuntime::new(membership::MembershipState::new(a.cluster_id));
    let listener_a = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let listener_b = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let listener_c = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_c = listener_c.local_addr().unwrap();
    let descriptor_a =
        set_membership_test_endpoint(&a, &format!("http://{}", listener_a.local_addr().unwrap()))
            .await;
    let descriptor_b =
        set_membership_test_endpoint(&b, &format!("http://{}", listener_b.local_addr().unwrap()))
            .await;
    let descriptor_c = set_membership_test_endpoint(&c, &format!("http://{addr_c}")).await;
    let dead = NodeId::new_v4();
    let mut dead_descriptor = descriptor_a.clone();
    dead_descriptor.node_id = dead;
    dead_descriptor.status = cluster::NodeStatus::Offline;
    dead_descriptor.reachability = cluster::NodeReachability::default();
    // A knows only B, and C knows only B. There is no A-C connection.
    a.cluster.lock().await.register_node(descriptor_b.clone());
    b.cluster.lock().await.register_node(descriptor_a);
    b.cluster.lock().await.register_node(descriptor_c);
    c.cluster.lock().await.register_node(descriptor_b.clone());
    for state in [&a, &b, &c] {
        let mut cluster = state.cluster.lock().await;
        cluster.import_nodes(vec![dead_descriptor.clone()]);
        cluster.note_replica("file@version", dead);
    }
    let server_a = serve_membership_test_peer(a.clone(), listener_a);
    let server_b = serve_membership_test_peer(b.clone(), listener_b);
    let server_c = serve_membership_test_peer(c.clone(), listener_c);
    let worker_a = membership_sync::spawn_membership_synchronizer(a.clone(), 1);
    let worker_b = membership_sync::spawn_membership_synchronizer(b.clone(), 1);
    let worker_c = membership_sync::spawn_membership_synchronizer(c.clone(), 1);
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if a.membership.state.lock().await.supports(b.node_id)
                && b.membership.state.lock().await.supports(c.node_id)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("connected peers must negotiate retirement support");
    worker_c.abort();
    server_c.abort();
    let _ = worker_c.await;
    let _ = server_c.await;
    let request = membership_service::RetireRequest {
        confirm_node_id: dead,
        reason: "Permanently failed host".into(),
        idempotency_key: uuid::Uuid::new_v4(),
    };
    let operation = membership_service::create_retirement(&a, dead, &request, "operator")
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !b.cluster.lock().await.is_retired(dead) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("one admin action must automatically reach the connected peer");
    assert!(!c.cluster.lock().await.is_retired(dead));
    // B has durably applied the record. The origin can now disappear completely.
    worker_a.abort();
    server_a.abort();
    let _ = worker_a.await;
    let _ = server_a.await;
    let listener_c = tokio::net::TcpListener::bind(addr_c).await.unwrap();
    let server_c = serve_membership_test_peer(c.clone(), listener_c);
    let worker_c = membership_sync::spawn_membership_synchronizer(c.clone(), 1);
    tokio::time::timeout(Duration::from_secs(10), async {
        while !c.cluster.lock().await.is_retired(dead) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("C must catch up from B without the initiating node");
    membership_sync::sync_peer_once(&c, &descriptor_b)
        .await
        .unwrap();
    let records = read_store(&c, "test.retirement.catchup")
        .await
        .load_membership_records()
        .await
        .unwrap();
    let mut durable = membership::MembershipState::new(c.cluster_id);
    durable.merge(&records).unwrap();
    assert!(durable.retired_nodes().contains(&dead));
    assert_eq!(
        durable
            .retirements()
            .iter()
            .filter(|record| record.retirement_id == operation.retirement.retirement_id)
            .count(),
        1
    );
    for state in [&a, &b, &c] {
        let cluster = state.cluster.lock().await;
        assert!(cluster.node(dead).is_none());
        assert!(
            cluster
                .export_replicas_by_key()
                .values()
                .all(|nodes| !nodes.contains(&dead))
        );
        assert!(
            !cluster
                .placement_for_key("file")
                .selected_nodes
                .contains(&dead)
        );
    }
    worker_b.abort();
    worker_c.abort();
    server_b.abort();
    server_c.abort();
    let _ = worker_b.await;
    let _ = worker_c.await;
    let _ = server_b.await;
    let _ = server_c.await;
    for state in [&a, &b, &c] {
        cleanup_test_state(state).await;
    }
}

#[tokio::test]
async fn retirement_exchange_rejects_cross_cluster_and_retired_callers() {
    let state = build_test_state(1, false, MainTestBackend::Sqlite).await;
    let mut descriptor = state
        .cluster
        .lock()
        .await
        .node(state.node_id)
        .unwrap()
        .clone();
    descriptor.node_id = NodeId::new_v4();
    state
        .cluster
        .lock()
        .await
        .import_nodes(vec![descriptor.clone()]);
    let request = membership_service::RetireRequest {
        confirm_node_id: descriptor.node_id,
        reason: "Lost".into(),
        idempotency_key: uuid::Uuid::new_v4(),
    };
    membership_service::create_retirement(&state, descriptor.node_id, &request, "operator")
        .await
        .unwrap();
    let retired_caller = InternalCaller {
        node_id: descriptor.node_id,
        cluster_id: state.cluster_id,
    };
    let batch = membership_sync::MembershipBatch {
        sender: descriptor,
        records: Vec::new(),
        complete: true,
    };
    let response = membership_sync::import_membership(
        State(state.clone()),
        retired_caller.clone(),
        Json(batch),
    )
    .await;
    assert_eq!(response.status(), StatusCode::GONE);
    let response = membership_sync::export_membership(
        State(state.clone()),
        retired_caller,
        Query(membership_sync::MembershipQuery::default()),
    )
    .await;
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "a retired host can learn the decision about itself"
    );
    let caller = InternalCaller {
        node_id: NodeId::new_v4(),
        cluster_id: ClusterId::new_v4(),
    };
    let response = membership_sync::export_membership(
        State(state.clone()),
        caller,
        Query(membership_sync::MembershipQuery::default()),
    )
    .await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    cleanup_test_state(&state).await;
}

#[tokio::test]
async fn retirement_completes_when_the_request_waiter_disconnects() {
    let state = build_test_state(1, false, MainTestBackend::Sqlite).await;
    let target = NodeId::new_v4();
    {
        let mut cluster = state.cluster.lock().await;
        let mut descriptor = cluster.node(state.node_id).unwrap().clone();
        descriptor.node_id = target;
        cluster.import_nodes(vec![descriptor]);
    }
    let locked = state.membership.state.lock().await;
    let requester = tokio::spawn({
        let state = state.clone();
        async move {
            let request = membership_service::RetireRequest {
                confirm_node_id: target,
                reason: "Host permanently lost".into(),
                idempotency_key: uuid::Uuid::new_v4(),
            };
            membership_service::create_retirement(&state, target, &request, "operator").await
        }
    });
    tokio::task::yield_now().await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    requester.abort();
    let _ = requester.await;
    drop(locked);
    tokio::time::timeout(Duration::from_secs(2), async {
        while !state.cluster.lock().await.is_retired(target) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("request cancellation must not strand an accepted durable decision");
    cleanup_test_state(&state).await;
}

#[tokio::test]
async fn retirement_blocks_existing_rpc_sessions_and_preserves_only_bootstrap_identity() {
    let state = build_test_state(1, false, MainTestBackend::Sqlite).await;
    let target = NodeId::new_v4();
    let event = membership::NodeRetirement {
        schema_version: 1,
        retirement_id: uuid::Uuid::new_v4(),
        cluster_id: state.cluster_id,
        target_node_id: target,
        initiated_by_node_id: state.node_id,
        request_id: uuid::Uuid::new_v4(),
        hostname: Some("failed-host".into()),
        quic_endpoint_ids: vec!["remembered-endpoint".into()],
        actor: "operator".into(),
        reason: "Hardware lost".into(),
        created_at_unix: 123,
    };
    membership_service::apply_records(&state, &[membership::MembershipRecord::Retirement(event)])
        .await
        .unwrap();
    assert!(crate::direct_quic_peer_matches_node(&state, target, "remembered-endpoint").await);
    assert!(!crate::direct_quic_peer_matches_node(&state, target, "another-endpoint").await);
    let caller = InternalCaller {
        node_id: target,
        cluster_id: state.cluster_id,
    };
    assert_eq!(
        membership_sync::authorize_peer(&state, &caller, "POST", "/cluster/nodes/heartbeat").await,
        Err(StatusCode::GONE)
    );
    assert!(
        membership_sync::authorize_peer(&state, &caller, "GET", membership_sync::EXCHANGE_PATH)
            .await
            .is_ok()
    );
    assert_eq!(
        crate::ensure_node_can_enroll(&state, Some(target)).await,
        Err(StatusCode::CONFLICT)
    );
    let request = transport_sdk::BufferedTransportRequest {
        request_id: "retired-session".into(),
        kind: transport_sdk::TransportStreamKind::Rpc,
        method: "GET".into(),
        path: "/health".into(),
        headers: Vec::new(),
        body: Vec::new(),
    };
    let response = crate::transport_service::execute_buffered_transport_request(
        &state,
        &crate::transport_service::TransportExecutionScope::Internal(caller),
        &request,
    )
    .await
    .unwrap();
    assert_eq!(response.status, StatusCode::GONE.as_u16());
    cleanup_test_state(&state).await;
}

#[tokio::test]
async fn retirement_exchange_avoids_retransmitting_unchanged_membership() {
    let state = build_test_state(1, false, MainTestBackend::Sqlite).await;
    membership_service::apply_records(&state, &[])
        .await
        .unwrap();
    let digest = state.membership.state.lock().await.digest();
    let caller = InternalCaller {
        node_id: NodeId::new_v4(),
        cluster_id: state.cluster_id,
    };
    let response = membership_sync::export_membership(
        State(state.clone()),
        caller,
        Query(membership_sync::MembershipQuery {
            after: None,
            known_digest: Some(digest.clone()),
        }),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let payload: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(payload["unchanged"], true);
    assert_eq!(payload["digest"], digest);
    assert_eq!(payload["records"], serde_json::json!([]));
    cleanup_test_state(&state).await;
}

#[tokio::test]
async fn retirement_old_backup_cannot_rejoin_distribution_before_catchup() {
    let a = build_test_state(1, false, MainTestBackend::Sqlite).await;
    let mut old = build_test_state(1, false, MainTestBackend::Sqlite).await;
    old.cluster_id = a.cluster_id;
    old.membership =
        membership_service::MembershipRuntime::new(membership::MembershipState::new(a.cluster_id));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let descriptor_a =
        set_membership_test_endpoint(&a, &format!("http://{}", listener.local_addr().unwrap()))
            .await;
    let mut descriptor_old = old.cluster.lock().await.node(old.node_id).unwrap().clone();
    descriptor_old.status = cluster::NodeStatus::Offline;
    a.cluster.lock().await.import_nodes(vec![descriptor_old]);
    old.cluster.lock().await.register_node(descriptor_a.clone());
    old.cluster
        .lock()
        .await
        .require_membership_sync(old.node_id);
    membership_service::create_retirement(
        &a,
        old.node_id,
        &membership_service::RetireRequest {
            confirm_node_id: old.node_id,
            reason: "Old machine permanently removed".into(),
            idempotency_key: uuid::Uuid::new_v4(),
        },
        "operator",
    )
    .await
    .unwrap();
    let server = serve_membership_test_peer(a.clone(), listener);
    assert!(!old.cluster.lock().await.summary().membership_ready);
    membership_sync::sync_peer_once(&old, &descriptor_a)
        .await
        .unwrap();
    let cluster = old.cluster.lock().await;
    assert!(cluster.summary().local_node_retired);
    assert!(!cluster.summary().membership_ready);
    assert!(
        !cluster
            .placement_for_key("file")
            .selected_nodes
            .contains(&old.node_id)
    );
    drop(cluster);
    server.abort();
    let _ = server.await;
    cleanup_test_state(&a).await;
    cleanup_test_state(&old).await;
}

#[tokio::test]
async fn retirement_cleanup_rejects_a_stale_membership_generation_before_io() {
    let state = build_test_state(1, false, MainTestBackend::Sqlite).await;
    let peer_id = NodeId::new_v4();
    let dead_id = NodeId::new_v4();
    let peer = {
        let mut cluster = state.cluster.lock().await;
        let mut peer = cluster.node(state.node_id).unwrap().clone();
        peer.node_id = peer_id;
        peer.reachability.peer_api_url = Some("http://127.0.0.1:9".into());
        peer.reachability.peer_direct_urls = vec!["http://127.0.0.1:9".into()];
        peer.reachability.peer_direct_candidates.clear();
        cluster.register_node(peer.clone());
        let mut dead = peer.clone();
        dead.node_id = dead_id;
        cluster.import_nodes(vec![dead]);
        peer
    };
    membership_service::apply_records(
        &state,
        &[membership::MembershipRecord::Supports {
            cluster_id: state.cluster_id,
            node_id: peer_id,
            protocol_version: 1,
        }],
    )
    .await
    .unwrap();
    let generation = state
        .membership
        .generation
        .load(std::sync::atomic::Ordering::SeqCst);
    let operation = membership_service::create_retirement(
        &state,
        dead_id,
        &membership_service::RetireRequest {
            confirm_node_id: dead_id,
            reason: "Dead".into(),
            idempotency_key: uuid::Uuid::new_v4(),
        },
        "operator",
    )
    .await
    .unwrap();
    membership_service::apply_records(
        &state,
        &[membership::MembershipRecord::Applied {
            cluster_id: state.cluster_id,
            retirement_id: operation.retirement.retirement_id,
            node_id: peer_id,
        }],
    )
    .await
    .unwrap();
    state.cluster.lock().await.mark_membership_synced(peer_id);
    let result = crate::execute_peer_request_with_generation(
        &state,
        &peer,
        reqwest::Method::POST,
        "/cluster/replication/drop?key=file&version_id=v1",
        Vec::new(),
        Vec::new(),
        Some(generation),
    )
    .await;
    let error = match result {
        Err(error) => error,
        Ok(_) => panic!("stale cleanup must be rejected"),
    };
    assert!(
        error.to_string().contains("membership changed"),
        "{error:#}"
    );
    cleanup_test_state(&state).await;
}

#[tokio::test]
async fn retirement_exchange_preserves_legacy_operation_before_any_retirements() {
    let state = build_test_state(1, false, MainTestBackend::Sqlite).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let mut peer = state
        .cluster
        .lock()
        .await
        .node(state.node_id)
        .unwrap()
        .clone();
    peer.node_id = NodeId::new_v4();
    peer.reachability.peer_api_url = Some(url.clone());
    peer.reachability.peer_direct_urls = vec![url];
    peer.reachability.peer_direct_candidates.clear();
    state.cluster.lock().await.register_node(peer.clone());
    state
        .cluster
        .lock()
        .await
        .require_membership_sync(state.node_id);
    let app = axum::Router::new().route(
        membership_sync::EXCHANGE_PATH,
        axum::routing::get(|| async { StatusCode::NOT_FOUND }),
    );
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    membership_sync::sync_peer_once(&state, &peer)
        .await
        .unwrap();
    assert!(state.cluster.lock().await.summary().membership_ready);
    assert!(
        !state.membership.state.lock().await.supports(peer.node_id),
        "a legacy response must not claim retirement support"
    );
    let event = membership::NodeRetirement {
        schema_version: 1,
        retirement_id: uuid::Uuid::new_v4(),
        cluster_id: state.cluster_id,
        target_node_id: NodeId::new_v4(),
        initiated_by_node_id: state.node_id,
        request_id: uuid::Uuid::new_v4(),
        hostname: None,
        quic_endpoint_ids: Vec::new(),
        actor: "operator".into(),
        reason: "Retirement from another supported peer".into(),
        created_at_unix: 123,
    };
    membership_service::apply_records(&state, &[membership::MembershipRecord::Retirement(event)])
        .await
        .unwrap();
    let mut stale = peer.clone();
    stale.last_heartbeat_unix = 0;
    stale.status = cluster::NodeStatus::Offline;
    state.cluster.lock().await.import_nodes(vec![stale]);
    assert!(
        membership_sync::sync_peer_once(&state, &peer)
            .await
            .is_err()
    );
    assert_eq!(
        state
            .cluster
            .lock()
            .await
            .peer_candidates()
            .into_iter()
            .find(|node| node.node_id == peer.node_id)
            .unwrap()
            .status,
        cluster::NodeStatus::Online,
        "an authenticated error response proves liveness without granting admission"
    );
    assert!(
        state.cluster.lock().await.node(peer.node_id).is_none(),
        "legacy peers cannot be admitted after retirement is active"
    );
    server.abort();
    let _ = server.await;
    cleanup_test_state(&state).await;
}
