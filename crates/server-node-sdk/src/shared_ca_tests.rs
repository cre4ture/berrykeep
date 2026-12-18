use super::*;
use crate::shared_ca::SharedCaMaterial;
use serde_json::json;

async fn state_with_cluster_ca() -> (ServerState, SharedCaMaterial) {
    let mut state = build_test_state(1, false, MainTestBackend::Sqlite).await;
    let (ca_cert_pem, ca_key_pem) = generate_test_internal_ca();
    state.network.cluster_ca_pem = Some(ca_cert_pem.clone());
    state.network.public_ca_pem = Some(ca_cert_pem.clone());
    state.network.internal_ca_key_pem = Some(ca_key_pem.clone());
    (
        state,
        SharedCaMaterial {
            ca_cert_pem,
            ca_key_pem,
        },
    )
}

#[tokio::test]
async fn shared_ca_enables_node_and_client_issuance_without_restart() {
    let (mut state, material) = state_with_cluster_ca().await;
    state.network.internal_ca_key_pem = None;
    state.network.rendezvous_mtls_required = true;
    material.persist(state.managed_paths.data_dir()).unwrap();

    assert!(
        crate::issue_internal_node_tls_material_for_identity(
            &state,
            state.cluster_id,
            NodeId::new_v4(),
            default_tls_issue_policy(),
        )
        .is_ok(),
        "a received CA key must become available to node issuance immediately"
    );
    assert!(
        crate::issue_client_rendezvous_identity_pem(&state, &NodeId::new_v4().to_string(), None)
            .unwrap()
            .is_some(),
        "client issuance must use the same live signing material"
    );
    cleanup_test_state(&state).await;
}

async fn install_enrollment(state: &mut ServerState) -> PathBuf {
    let request: crate::NodeBootstrapIssueRequest = serde_json::from_value(json!({
        "node_id": state.node_id,
        "data_dir": state.managed_paths.data_dir(),
        "bind_addr": "127.0.0.1:18443",
        "public_url": "https://survivor.example:18443",
        "internal_bind_addr": "127.0.0.1:19443",
        "internal_url": "https://survivor.example:19443",
        "internal_tls": { "ca_cert_path": "tls/ca.pem", "cert_path": "tls/node.pem", "key_path": "tls/node.key" }
    })).unwrap();
    let bootstrap = crate::build_issued_node_bootstrap(
        state,
        request,
        Some("https://unreachable-original-issuer.invalid".into()),
    )
    .unwrap();
    let internal =
        crate::issue_internal_node_tls_material(state, &bootstrap, default_tls_issue_policy())
            .unwrap();
    let package = transport_sdk::NodeEnrollmentPackage {
        bootstrap,
        public_tls_material: None,
        internal_tls_material: Some(internal),
    };
    let path = state.managed_paths.data_dir().join("node-enrollment.json");
    package.write_to_path(&path).unwrap();
    let config = ServerNodeConfig::from_enrollment_path(&path).unwrap();
    let tls = config.internal_tls.unwrap();
    state.network.node_enrollment_path = Some(path.clone());
    state.network.internal_tls_runtime = Some(crate::InternalTlsRuntime {
        config: crate::build_internal_mtls_rustls_config(
            &tls.ca_cert_path,
            &tls.cert_path,
            &tls.key_path,
        )
        .unwrap(),
        ca_cert_path: tls.ca_cert_path,
        cert_path: tls.cert_path,
        key_path: tls.key_path,
        metadata_path: tls.metadata_path,
    });
    path
}

#[tokio::test]
async fn shared_ca_renews_locally_after_origin_loss_including_last_survivor_restart() {
    for awaiting_membership in [false, true] {
        let (mut state, material) = state_with_cluster_ca().await;
        let path = install_enrollment(&mut state).await;
        let previous = transport_sdk::NodeEnrollmentPackage::from_path(&path).unwrap();
        material.persist(state.managed_paths.data_dir()).unwrap();
        state.network.internal_ca_key_pem = None;
        if awaiting_membership {
            state
                .cluster
                .lock()
                .await
                .require_membership_sync(state.node_id);
        }
        assert!(
            crate::renew_node_enrollment_package(&state, &path, None, true)
                .await
                .unwrap()
        );
        let renewed = transport_sdk::NodeEnrollmentPackage::from_path(&path).unwrap();
        assert_eq!(renewed.bootstrap.node_id, state.node_id);
        assert_eq!(renewed.bootstrap.cluster_id, state.cluster_id);
        assert_ne!(
            previous.internal_tls_material.unwrap().key_pem,
            renewed.internal_tls_material.unwrap().key_pem
        );

        let mut no_issuer = transport_sdk::NodeEnrollmentPackage::from_path(&path).unwrap();
        no_issuer.bootstrap.enrollment_issuer_url = None;
        no_issuer.write_to_path(&path).unwrap();
        let config = ServerNodeConfig::from_enrollment_path(&path).unwrap();
        assert!(crate::default_node_enrollment_auto_renew_enabled(&config));
        assert!(
            crate::renew_node_enrollment_package(&state, &path, None, true)
                .await
                .unwrap()
        );

        state.cluster.lock().await.retire_node(state.node_id);
        assert!(
            crate::renew_node_enrollment_package(&state, &path, None, true)
                .await
                .is_err(),
            "durable local retirement must prevent renewal even with a retained CA key"
        );
        cleanup_test_state(&state).await;
    }
}

#[tokio::test]
async fn shared_ca_export_requires_secure_current_admitted_cluster_membership() {
    let (mut state, material) = state_with_cluster_ca().await;
    let peer = NodeId::new_v4();
    let caller = crate::InternalCaller {
        node_id: peer,
        cluster_id: state.cluster_id,
    };
    assert_eq!(
        crate::shared_ca::export(State(state.clone()), caller.clone())
            .await
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    install_enrollment(&mut state).await;
    assert_eq!(
        crate::shared_ca::export(State(state.clone()), caller.clone())
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    register_cluster_node(&state, peer, None, Some("https://approved.example")).await;
    let wrong_cluster = crate::InternalCaller {
        node_id: peer,
        cluster_id: ClusterId::new_v4(),
    };
    assert_eq!(
        crate::shared_ca::export(State(state.clone()), wrong_cluster)
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    let response = crate::shared_ca::export(State(state.clone()), caller.clone()).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        response.headers()["cache-control"]
            .to_str()
            .unwrap()
            .contains("no-store")
    );
    let body = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(value["cluster_id"], state.cluster_id.to_string());
    assert_eq!(value["source_node_id"], state.node_id.to_string());
    assert_eq!(value["target_node_id"], peer.to_string());
    assert_eq!(value["material"]["ca_key_pem"], material.ca_key_pem);

    state.cluster.lock().await.require_membership_sync(peer);
    assert_eq!(
        crate::shared_ca::export(State(state.clone()), caller.clone())
            .await
            .status(),
        StatusCode::CONFLICT
    );
    state.cluster.lock().await.mark_membership_synced(peer);
    state
        .cluster
        .lock()
        .await
        .require_membership_sync(state.node_id);
    assert_eq!(
        crate::shared_ca::export(State(state.clone()), caller.clone())
            .await
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    state
        .cluster
        .lock()
        .await
        .mark_membership_synced(state.node_id);
    state.cluster.lock().await.retire_node(peer);
    assert_eq!(
        crate::shared_ca::export(State(state.clone()), caller)
            .await
            .status(),
        StatusCode::GONE
    );
    cleanup_test_state(&state).await;
}

#[tokio::test]
async fn shared_ca_crosses_real_mtls_then_survivor_renews_with_origin_offline() {
    let (mut source, material) = state_with_cluster_ca().await;
    install_enrollment(&mut source).await;
    let mut target = build_test_state(1, false, MainTestBackend::Sqlite).await;
    target.cluster_id = source.cluster_id;
    target.membership = crate::membership_service::MembershipRuntime::new(
        crate::membership::MembershipState::new(source.cluster_id),
    );
    target.network.cluster_ca_pem = Some(material.ca_cert_pem.clone());
    target.network.public_ca_pem = Some(material.ca_cert_pem.clone());
    target.network.internal_ca_key_pem = Some(material.ca_key_pem.clone());
    let target_enrollment = install_enrollment(&mut target).await;
    target.network.internal_ca_key_pem = None;

    let plain_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let plain_url = format!("http://{}", plain_listener.local_addr().unwrap());
    let plain_requests = Arc::new(AtomicUsize::new(0));
    let observed = plain_requests.clone();
    let plain_app = Router::new().route(
        crate::shared_ca::EXCHANGE_PATH,
        axum::routing::get(move || {
            observed.fetch_add(1, Ordering::SeqCst);
            async { StatusCode::PRECONDITION_FAILED }
        }),
    );
    let plain_server = tokio::spawn(async move {
        axum::serve(plain_listener, plain_app).await.unwrap();
    });
    register_cluster_node(&target, source.node_id, None, Some(&plain_url)).await;
    assert!(!crate::shared_ca::synchronize_once(&target).await.unwrap());
    assert_eq!(
        plain_requests.load(Ordering::SeqCst),
        0,
        "signing material requests must never use plaintext HTTP"
    );
    plain_server.abort();
    let _ = plain_server.await;

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let source_url = format!("https://{}", listener.local_addr().unwrap());
    register_cluster_node(&target, source.node_id, None, Some(&source_url)).await;
    register_cluster_node(
        &source,
        target.node_id,
        None,
        Some("https://approved.example"),
    )
    .await;
    let app = crate::build_internal_peer_api()
        .route("/health", axum::routing::get(|| async { StatusCode::OK }))
        .with_state(source.clone())
        .layer(axum::middleware::from_fn_with_state(
            source.clone(),
            crate::require_internal_caller,
        ));
    let tls = source
        .network
        .internal_tls_runtime
        .as_ref()
        .unwrap()
        .config
        .clone();
    let shutdown = axum_server::Handle::new();
    let handle = shutdown.clone();
    let server = tokio::spawn(async move {
        axum_server::from_tcp(listener)
            .unwrap()
            .handle(handle)
            .acceptor(crate::MtlsCallerAcceptor::new(tls))
            .serve(app.into_make_service())
            .await
            .unwrap();
    });
    let target_tls = target.network.internal_tls_runtime.as_ref().unwrap();
    let http = crate::build_internal_mtls_http_client_for_expected_peer(
        &target_tls.ca_cert_path,
        &target_tls.cert_path,
        &target_tls.key_path,
        source.node_id,
        source.cluster_id,
    )
    .unwrap();
    wait_for_http_status(
        &http,
        &format!("{source_url}/health"),
        StatusCode::OK,
        Duration::from_secs(5),
    )
    .await;
    assert!(crate::shared_ca::synchronize_once(&target).await.unwrap());
    assert!(
        !crate::shared_ca::synchronize_once(&target).await.unwrap(),
        "already installed material needs no further transfer"
    );
    shutdown.shutdown();
    server.await.unwrap();
    assert!(
        crate::renew_node_enrollment_package(&target, &target_enrollment, None, true)
            .await
            .unwrap()
    );
    cleanup_test_state(&source).await;
    cleanup_test_state(&target).await;
}
