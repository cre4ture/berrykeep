use super::*;
use crate::shared_ca::SharedCaMaterial;
use serde_json::json;

async fn export_for_verified_test(
    state: State<ServerState>,
    caller: crate::InternalCaller,
) -> axum::response::Response {
    crate::shared_ca::export(
        state,
        caller,
        Some(axum::Extension(crate::VerifiedPeerTransport)),
    )
    .await
}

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

#[tokio::test]
async fn shared_ca_configured_signer_outranks_cache_without_creating_another_key_copy() {
    let (mut state, material) = state_with_cluster_ca().await;
    install_enrollment(&mut state).await;
    assert!(!crate::shared_ca::synchronize_once(&state).await.unwrap());
    assert!(!crate::shared_ca::material_path(state.managed_paths.data_dir()).exists());
    let cached = SharedCaMaterial {
        ca_cert_pem: material.ca_cert_pem.clone(),
        ca_key_pem: material.ca_key_pem.replace('\n', "\r\n"),
    };
    cached.persist(state.managed_paths.data_dir()).unwrap();
    assert!(
        crate::load_live_trust_material(&state)
            .unwrap()
            .internal_ca_key_pem
            .as_deref()
            == Some(material.ca_key_pem.as_str()),
        "the configured key must outrank a cached copy"
    );
    let (other_ca, other_key) = generate_test_internal_ca();
    SharedCaMaterial {
        ca_cert_pem: other_ca,
        ca_key_pem: other_key,
    }
    .persist(state.managed_paths.data_dir())
    .unwrap();
    let trust = crate::load_live_trust_material(&state)
        .expect("a stale cache must not abort startup or issuance");
    assert_eq!(
        trust.internal_ca_key_pem.as_deref(),
        Some(material.ca_key_pem.as_str())
    );
    assert!(!crate::shared_ca::synchronize_once(&state).await.unwrap());
    assert!(crate::shared_ca::load(state.managed_paths.data_dir(), &material.ca_cert_pem).is_err());
    std::fs::write(
        crate::shared_ca::material_path(state.managed_paths.data_dir()),
        b"corrupt",
    )
    .unwrap();
    assert!(crate::load_live_trust_material(&state).is_ok());
    assert!(!crate::shared_ca::synchronize_once(&state).await.unwrap());
    cleanup_test_state(&state).await;
}

#[tokio::test]
async fn shared_ca_stale_configured_keys_cannot_sign_or_suppress_the_issuer_fallback() {
    let (mut state, material) = state_with_cluster_ca().await;
    install_enrollment(&mut state).await;
    let (_, stale_key) = generate_test_internal_ca();
    state.network.internal_ca_key_pem = Some(stale_key.clone());
    state.network.public_ca_key_pem = Some(stale_key);

    assert!(
        !crate::shared_ca::can_issue_node_enrollment(&state, true).unwrap(),
        "a key from another cluster must not suppress the remote issuer fallback"
    );
    assert!(
        crate::issue_internal_node_tls_material_for_identity(
            &state,
            state.cluster_id,
            NodeId::new_v4(),
            default_tls_issue_policy(),
        )
        .is_err()
    );
    assert!(
        crate::issue_public_node_tls_material_with_subject_alt_names(
            &state,
            state.node_id,
            Vec::new(),
            default_tls_issue_policy(),
        )
        .is_err()
    );

    material.persist(state.managed_paths.data_dir()).unwrap();
    let trust = crate::load_live_trust_material(&state).unwrap();
    assert_eq!(
        trust.internal_ca_key_pem.as_deref(),
        Some(material.ca_key_pem.as_str())
    );
    assert_eq!(
        trust.public_ca_key_pem.as_deref(),
        Some(material.ca_key_pem.as_str())
    );
    assert!(crate::shared_ca::can_issue_node_enrollment(&state, true).unwrap());
    cleanup_test_state(&state).await;
}

#[tokio::test]
async fn shared_ca_unavailable_authority_does_not_warn_on_each_request() {
    struct WarningCounter(Arc<AtomicUsize>);
    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for WarningCounter {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _: tracing_subscriber::layer::Context<'_, S>,
        ) {
            if *event.metadata().level() == tracing::Level::WARN {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
    }
    let (mut state, _) = state_with_cluster_ca().await;
    state.network.public_ca_pem = Some(generate_test_internal_ca().0);
    let cache_path = crate::shared_ca::material_path(state.managed_paths.data_dir());
    std::fs::create_dir_all(cache_path.parent().unwrap()).unwrap();
    std::fs::write(&cache_path, b"corrupt").unwrap();
    let warnings = Arc::new(AtomicUsize::new(0));
    let subscriber = tracing_subscriber::layer::SubscriberExt::with(
        tracing_subscriber::registry(),
        WarningCounter(warnings.clone()),
    );
    tracing::subscriber::with_default(subscriber, || {
        let trust = crate::load_live_trust_material(&state).unwrap();
        assert!(trust.internal_ca_key_pem.is_some());
        assert!(trust.public_ca_key_pem.is_none());
        state.network.internal_ca_key_pem = Some(generate_test_internal_ca().1);
        for _ in 0..3 {
            assert!(
                crate::load_live_trust_material(&state)
                    .unwrap()
                    .internal_ca_key_pem
                    .is_none()
            );
        }
    });
    assert_eq!(
        warnings.load(Ordering::SeqCst),
        0,
        "supported absent or unusable authority must not emit a warning per request"
    );
    cleanup_test_state(&state).await;
}

#[tokio::test]
async fn shared_ca_staged_import_is_not_published_after_source_retirement() {
    let (mut state, material) = state_with_cluster_ca().await;
    install_enrollment(&mut state).await;
    state.network.internal_ca_key_pem = None;
    let source = NodeId::new_v4();
    register_cluster_node(&state, source, None, Some("https://approved.example")).await;
    state.cluster.lock().await.retire_node(source);
    assert!(
        crate::shared_ca::install_from_peer(&state, source, material)
            .await
            .is_err()
    );
    assert!(!crate::shared_ca::material_path(state.managed_paths.data_dir()).exists());
    assert_eq!(
        std::fs::read_dir(crate::setup::managed_signer_dir(
            state.managed_paths.data_dir()
        ))
        .unwrap()
        .count(),
        0,
        "denied publication must discard its private staged copy"
    );
    cleanup_test_state(&state).await;
}

#[tokio::test]
async fn shared_ca_global_registration_retries_when_a_peer_signer_arrives() {
    let (mut state, material) = state_with_cluster_ca().await;
    state.network.internal_ca_key_pem = None;
    let listener = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let address = listener.local_addr().unwrap();
    let (service_ca, _, service_cert, service_key) =
        generate_test_https_ca_and_server_material(address, "deferred-global-registration");
    let root = state.managed_paths.data_dir();
    let client_ca_path = root.join("registration-client-ca.pem");
    let cert_path = root.join("registration-service.pem");
    let key_path = root.join("registration-service.key");
    std::fs::write(&client_ca_path, &material.ca_cert_pem).unwrap();
    std::fs::write(&cert_path, service_cert).unwrap();
    std::fs::write(&key_path, service_key).unwrap();
    let captured = GlobalRendezvousRegistrationCaptureState {
        challenge: transport_sdk::ClusterRegistrationChallengeResponse {
            protocol_version: transport_sdk::CLUSTER_REGISTRATION_PROTOCOL_VERSION,
            cluster_id: state.cluster_id,
            cluster_ca_fingerprint_sha256: transport_sdk::cluster_ca_fingerprint_sha256(
                &material.ca_cert_pem,
            )
            .unwrap(),
            proof_algorithm: transport_sdk::ClusterRegistrationProofAlgorithm::EcdsaP256Sha256Asn1,
            challenge_id: uuid::Uuid::now_v7(),
            challenge_nonce_b64u: "BwcHBwcHBwcHBwcHBwcHBw".into(),
            expires_at_unix: crate::unix_ts() + 60,
        },
        challenge_request: Arc::new(Mutex::new(None)),
        completion_request: Arc::new(Mutex::new(None)),
        completion_response: GlobalRendezvousRegistrationCompletionResponse::Record,
    };
    let server = spawn_global_rendezvous_registration_capture_server(
        listener,
        &client_ca_path,
        &cert_path,
        &key_path,
        captured.clone(),
        Arc::new(Mutex::new(None)),
    );
    let retry = crate::spawn_global_rendezvous_registration_retry(
        state.clone(),
        vec![format!("https://{address}")],
        Some(service_ca),
        1,
    );
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert!(captured.challenge_request.lock().await.is_none());
    assert!(
        !retry.is_finished(),
        "missing authority must remain retryable"
    );
    material.persist(state.managed_paths.data_dir()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), retry)
        .await
        .unwrap()
        .unwrap();
    assert!(captured.completion_request.lock().await.is_some());
    server.abort();
    let _ = server.await;
    cleanup_test_state(&state).await;
}

#[tokio::test]
async fn shared_ca_issuerless_node_starts_auto_renew_before_receiving_a_key() {
    let (mut state, _) = state_with_cluster_ca().await;
    let path = install_enrollment(&mut state).await;
    let mut package = transport_sdk::NodeEnrollmentPackage::from_path(&path).unwrap();
    package.bootstrap.enrollment_issuer_url = None;
    package.write_to_path(&path).unwrap();
    let config = ServerNodeConfig::from_enrollment_path(&path).unwrap();
    assert!(config.internal_ca_key_path.is_none());
    assert!(!crate::shared_ca::material_path(&config.data_dir).exists());
    assert!(
        crate::default_node_enrollment_auto_renew_enabled(&config),
        "receiving a key later must not require restarting the renewal loop"
    );
    cleanup_test_state(&state).await;
}

#[tokio::test]
async fn shared_ca_rejects_internal_identity_without_verified_encrypted_transport() {
    let (mut state, _) = state_with_cluster_ca().await;
    install_enrollment(&mut state).await;
    let peer = NodeId::new_v4();
    register_cluster_node(&state, peer, None, Some("https://approved.example")).await;
    let caller = crate::InternalCaller {
        node_id: peer,
        cluster_id: state.cluster_id,
    };
    let request = transport_sdk::BufferedTransportRequest::new(
        transport_sdk::TransportStreamKind::Rpc,
        "GET",
        crate::shared_ca::EXCHANGE_PATH,
        Vec::new(),
        Vec::new(),
    );
    let response = crate::transport_service::execute_buffered_transport_request(
        &state,
        &crate::transport_service::TransportExecutionScope::from_relay_peer(
            caller.clone(),
            transport_sdk::RelayTunnelSecurityMode::LegacyPlaintext,
        ),
        &request,
    )
    .await
    .unwrap();
    assert_eq!(
        response.status,
        StatusCode::FORBIDDEN.as_u16(),
        "a legacy relay identity alone must never authorize CA export"
    );
    assert!(!String::from_utf8_lossy(&response.body).contains("PRIVATE KEY"));
    let verified = crate::transport_service::execute_buffered_transport_request(
        &state,
        &crate::transport_service::TransportExecutionScope::from_relay_peer(
            caller,
            transport_sdk::RelayTunnelSecurityMode::InnerMtls,
        ),
        &request,
    )
    .await
    .unwrap();
    assert_eq!(verified.status, StatusCode::OK.as_u16());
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
        assert_eq!(
            renewed.bootstrap.enrollment_issuer_url, previous.bootstrap.enrollment_issuer_url,
            "self-renewal must preserve the original remote issuer fallback"
        );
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
        assert!(
            transport_sdk::NodeEnrollmentPackage::from_path(&path)
                .unwrap()
                .bootstrap
                .enrollment_issuer_url
                .is_none()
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
        export_for_verified_test(State(state.clone()), caller.clone())
            .await
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    install_enrollment(&mut state).await;
    assert_eq!(
        export_for_verified_test(State(state.clone()), caller.clone())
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
        export_for_verified_test(State(state.clone()), wrong_cluster)
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    let response = export_for_verified_test(State(state.clone()), caller.clone()).await;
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
        export_for_verified_test(State(state.clone()), caller.clone())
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
        export_for_verified_test(State(state.clone()), caller.clone())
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
        export_for_verified_test(State(state.clone()), caller)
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
    // A configured key left over from another cluster must neither grant
    // signing authority nor prevent recovery from the authenticated peer.
    target.network.internal_ca_key_pem = Some(generate_test_internal_ca().1);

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
    register_cluster_node(
        &source,
        source.node_id,
        Some(&source_url),
        Some(&source_url),
    )
    .await;
    register_cluster_node(
        &target,
        source.node_id,
        Some(&source_url),
        Some(&source_url),
    )
    .await;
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
    let mut package = transport_sdk::NodeEnrollmentPackage::from_path(&target_enrollment).unwrap();
    package.bootstrap.enrollment_issuer_url = Some(source_url.clone());
    package.write_to_path(&target_enrollment).unwrap();
    assert!(
        crate::renew_node_enrollment_package(&target, &target_enrollment, None, true)
            .await
            .unwrap(),
        "an unusable configured key must preserve remote renewal"
    );
    let renewed_http = crate::build_internal_mtls_http_client_for_expected_peer(
        &target_tls.ca_cert_path,
        &target_tls.cert_path,
        &target_tls.key_path,
        source.node_id,
        source.cluster_id,
    )
    .unwrap();
    wait_for_http_status(
        &renewed_http,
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
    assert!(
        crate::renew_node_enrollment_package(&target, &target_enrollment, None, true)
            .await
            .unwrap()
    );
    assert_eq!(
        transport_sdk::NodeEnrollmentPackage::from_path(&target_enrollment)
            .unwrap()
            .bootstrap
            .enrollment_issuer_url
            .as_deref(),
        Some(source_url.as_str())
    );
    std::fs::remove_file(crate::shared_ca::material_path(
        target.managed_paths.data_dir(),
    ))
    .unwrap();
    assert!(
        crate::renew_node_enrollment_package(&target, &target_enrollment, None, true)
            .await
            .unwrap(),
        "losing local signing authority after self-renewal must preserve remote renewal"
    );
    assert!(crate::shared_ca::synchronize_once(&target).await.unwrap());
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
