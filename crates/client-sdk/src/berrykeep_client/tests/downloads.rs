use super::*;

#[derive(Clone)]
struct InterruptedRangeServer {
    payload: Arc<Vec<u8>>,
    failing_offset: usize,
    failures_remaining: Arc<AtomicUsize>,
    failure_status: StatusCode,
    ranges: Arc<Mutex<Vec<(usize, usize)>>>,
    exact_objects: Arc<std::sync::atomic::AtomicBool>,
    accept_ranges: Arc<std::sync::atomic::AtomicBool>,
    requests: Arc<Mutex<Vec<(String, String)>>>,
}

async fn interrupted_range_ws(
    State(state): State<InterruptedRangeServer>,
    websocket: WebSocketUpgrade,
) -> impl IntoResponse {
    websocket.on_upgrade(move |socket| async move {
        let transport = WebSocketByteStream::new(RelayTestSocketAdapter { socket });
        let mut session =
            MultiplexedSession::spawn(transport, MultiplexMode::Server, MultiplexConfig::default())
                .expect("download session should spawn");
        perform_transport_server_handshake(
            &mut session,
            TransportSessionControlMessage::Ready {
                protocol_version: TRANSPORT_PROTOCOL_VERSION,
                session_id: Uuid::new_v4().to_string(),
                max_concurrent_streams: MultiplexConfig::default().max_num_streams,
            },
        )
        .await
        .expect("download handshake should succeed");

        while let Ok(Some(mut stream)) = session.accept_stream().await {
            let state = state.clone();
            tokio::spawn(async move {
                let request = read_buffered_transport_request(&mut stream)
                    .await
                    .expect("download request should decode");
                state
                    .requests
                    .lock()
                    .await
                    .push((request.method.clone(), request.path.clone()));
                let url =
                    reqwest::Url::parse(&format!("http://download.test{}", request.path)).unwrap();
                let query = url
                    .query_pairs()
                    .collect::<std::collections::BTreeMap<_, _>>();
                let payload = if state.exact_objects.load(Ordering::SeqCst)
                    && (query.get("object_id").map(|value| value.as_ref()) != Some("object-A")
                        || query.get("version").map(|value| value.as_ref())
                            != Some("shared-version"))
                {
                    Arc::new(vec![255; state.payload.len()])
                } else {
                    state.payload.clone()
                };
                let mut headers = vec![
                    TransportHeader {
                        name: ACCEPT_RANGES.to_string(),
                        value: "bytes".to_string(),
                    },
                    TransportHeader {
                        name: ETAG.to_string(),
                        value: "\"download-etag\"".to_string(),
                    },
                ];
                if !state.accept_ranges.load(Ordering::SeqCst) {
                    headers.retain(|header| header.name != ACCEPT_RANGES.as_str());
                }
                let (status, body) = if request.method == "HEAD" {
                    headers.push(TransportHeader {
                        name: CONTENT_LENGTH.to_string(),
                        value: payload.len().to_string(),
                    });
                    (StatusCode::OK, Vec::new())
                } else if let Some(range) = request
                    .headers
                    .iter()
                    .find(|header| header.name.eq_ignore_ascii_case("range"))
                {
                    let (start, end) = parse_range_header(&range.value, payload.len());
                    state.ranges.lock().await.push((start, end));
                    assert!(request.headers.iter().any(|header| {
                        header.name.eq_ignore_ascii_case(IF_RANGE.as_str())
                            && header.value == "\"download-etag\""
                    }));
                    headers.extend([
                        TransportHeader {
                            name: CONTENT_LENGTH.to_string(),
                            value: (end - start + 1).to_string(),
                        },
                        TransportHeader {
                            name: CONTENT_RANGE.to_string(),
                            value: format!("bytes {start}-{end}/{}", payload.len()),
                        },
                    ]);
                    let interrupted = start >= state.failing_offset
                        && start < state.failing_offset + DOWNLOAD_SEGMENT_SIZE_BYTES
                        && state
                            .failures_remaining
                            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| {
                                remaining.checked_sub(1)
                            })
                            .is_ok();
                    if interrupted && state.failure_status != StatusCode::PARTIAL_CONTENT {
                        headers.retain(|header| {
                            header.name != CONTENT_LENGTH.as_str()
                                && header.name != CONTENT_RANGE.as_str()
                        });
                        headers.push(TransportHeader {
                            name: CONTENT_LENGTH.to_string(),
                            value: "4".to_string(),
                        });
                        (state.failure_status, b"junk".to_vec())
                    } else {
                        let body_end = if interrupted {
                            start + (end - start + 1) / 4
                        } else {
                            end + 1
                        };
                        (
                            StatusCode::PARTIAL_CONTENT,
                            payload[start..body_end].to_vec(),
                        )
                    }
                } else if request.path == "/api/v1/health" {
                    (StatusCode::OK, Vec::new())
                } else if request.method == "GET" {
                    headers.push(TransportHeader {
                        name: CONTENT_LENGTH.to_string(),
                        value: payload.len().to_string(),
                    });
                    (StatusCode::OK, payload.as_ref().clone())
                } else {
                    (StatusCode::NOT_FOUND, Vec::new())
                };
                write_buffered_transport_response(
                    &mut stream,
                    &MultiplexBufferedTransportResponse {
                        request_id: request.request_id,
                        status: status.as_u16(),
                        headers,
                        body,
                    },
                )
                .await
                .expect("download response should write");
            });
        }
    })
}

async fn spawn_interrupted_range_server(
    failures: usize,
) -> (
    BerryKeepClient,
    InterruptedRangeServer,
    tokio::task::JoinHandle<()>,
) {
    spawn_range_response_server(
        failures,
        DOWNLOAD_SEGMENT_SIZE_BYTES,
        StatusCode::PARTIAL_CONTENT,
    )
    .await
}

async fn spawn_range_response_server(
    failures: usize,
    failing_offset: usize,
    failure_status: StatusCode,
) -> (
    BerryKeepClient,
    InterruptedRangeServer,
    tokio::task::JoinHandle<()>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("download listener should bind");
    let state = InterruptedRangeServer {
        payload: Arc::new(
            (0..DOWNLOAD_SEGMENT_SIZE_BYTES * 2 + 17)
                .map(|index| (index % 251) as u8)
                .collect(),
        ),
        failing_offset,
        failures_remaining: Arc::new(AtomicUsize::new(failures)),
        failure_status,
        ranges: Arc::new(Mutex::new(Vec::new())),
        exact_objects: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        accept_ranges: Arc::new(std::sync::atomic::AtomicBool::new(true)),
        requests: Arc::new(Mutex::new(Vec::new())),
    };
    let mut identity = ClientIdentityMaterial::generate(Uuid::now_v7(), None, None)
        .expect("download identity should generate");
    identity.credential_pem = Some("issued-credential".to_string());
    let client = BerryKeepClient::from_direct_base_url(format!(
        "http://{}",
        listener.local_addr().expect("download listener address")
    ))
    .with_client_identity(identity);
    let router = Router::new()
        .route("/transport/ws", get(interrupted_range_ws))
        .with_state(state.clone());
    let server = tokio::spawn(async move {
        axum::serve(listener, router)
            .await
            .expect("download server should run");
    });
    (client, state, server)
}

#[tokio::test]
async fn bound_range_download_never_reads_the_replacement_at_the_same_path_and_version() {
    let (client, state, server) = spawn_interrupted_range_server(0).await;
    state.exact_objects.store(true, Ordering::SeqCst);
    let mut output = Vec::new();
    client
        .download_range_to_writer_with_progress(
            DownloadRangeRequest {
                key: "reused",
                snapshot: None,
                version: Some("shared-version"),
                object_id: Some("object-A"),
                range: RequestedRange {
                    offset: 3,
                    length: 8,
                },
            },
            &mut output,
            &mut |_| {},
            &|| false,
        )
        .await
        .unwrap();
    assert!(
        output == state.payload[3..11],
        "path/version lookup hydrated replacement object B instead of bound A"
    );
    assert_bound_requests(&state, "object-A").await;
    server.abort();
}

async fn assert_bound_requests(state: &InterruptedRangeServer, object_id: &str) {
    let requests = state.requests.lock().await;
    let mut head = false;
    let mut get = false;
    for (method, path) in requests.iter() {
        let url = reqwest::Url::parse(&format!("http://download.test{path}")).unwrap();
        if !url.path().ends_with("/reused") {
            continue;
        }
        let query = url
            .query_pairs()
            .collect::<std::collections::BTreeMap<_, _>>();
        assert_eq!(
            query.get("object_id").map(|value| value.as_ref()),
            Some(object_id)
        );
        assert_eq!(
            query.get("version").map(|value| value.as_ref()),
            Some("shared-version")
        );
        head |= method == "HEAD";
        get |= method == "GET";
    }
    assert!(
        head && get,
        "download did not validate metadata and fetch data: {requests:?}"
    );
}

#[tokio::test]
async fn bound_staged_download_pins_head_and_every_get_to_the_original_object() {
    for range_support in [false, true] {
        let (client, state, server) = spawn_interrupted_range_server(0).await;
        state.exact_objects.store(true, Ordering::SeqCst);
        state.accept_ranges.store(range_support, Ordering::SeqCst);
        let stage =
            std::env::temp_dir().join(format!("berrykeep-bound-download-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&stage).unwrap();
        let expected = state.payload.clone();
        tokio::task::spawn_blocking(move || {
            let mut output = Vec::new();
            client
                .download_object_to_writer_resumable_staged(
                    "reused",
                    "object-A",
                    "shared-version",
                    &mut output,
                    &stage,
                )
                .unwrap();
            assert!(
                output == *expected,
                "staged hydration downloaded replacement B instead of bound A"
            );
        })
        .await
        .unwrap();
        assert_bound_requests(&state, "object-A").await;
        server.abort();
    }
}

#[tokio::test]
async fn bound_staged_download_discards_another_objects_partial_even_with_the_same_etag() {
    let (client, state, server) = spawn_interrupted_range_server(0).await;
    state.exact_objects.store(true, Ordering::SeqCst);
    let stage = std::env::temp_dir().join(format!("berrykeep-bound-resume-{}", Uuid::new_v4()));
    fs::create_dir_all(&stage).unwrap();
    let source = ObjectReadSource {
        key: "reused",
        snapshot: None,
        version: Some("shared-version"),
        object_id: Some("object-B"),
    };
    let (_, partial, metadata) = source.staged_paths(&stage).unwrap();
    fs::write(&partial, b"AA").unwrap();
    fs::write(&metadata,serde_json::to_vec(&serde_json::json!({"key":"reused","snapshot":null,"version":"shared-version","object_id":"object-A","expected_size_bytes":state.payload.len(),"etag":"\"download-etag\""})).unwrap()).unwrap();
    tokio::task::spawn_blocking(move || {
        let mut output = Vec::new();
        client
            .download_object_to_writer_resumable_staged(
                "reused",
                "object-B",
                "shared-version",
                &mut output,
                &stage,
            )
            .unwrap();
        assert!(
            output.iter().all(|byte| *byte == 255),
            "partial bytes from object A contaminated B"
        );
    })
    .await
    .unwrap();
    assert_eq!(
        state.ranges.lock().await.first().map(|range| range.0),
        Some(0)
    );
    assert_bound_requests(&state, "object-B").await;
    server.abort();
}

#[tokio::test]
async fn bound_download_rejects_incomplete_or_mixed_selectors_before_network_access() {
    let (client, state, server) = spawn_interrupted_range_server(0).await;
    for (object_id, version, snapshot) in [
        ("", Some("v"), None),
        ("A", None, None),
        ("A", Some(" "), None),
        ("A", Some("v"), Some("snapshot")),
    ] {
        let result = client
            .download_range_to_writer_with_progress(
                DownloadRangeRequest {
                    key: "reused",
                    object_id: Some(object_id),
                    version,
                    snapshot,
                    range: RequestedRange {
                        offset: 0,
                        length: 1,
                    },
                },
                &mut Vec::new(),
                &mut |_| {},
                &|| false,
            )
            .await;
        assert!(
            result.is_err(),
            "invalid selector fell back to a mutable path read"
        );
    }
    assert!(state.requests.lock().await.is_empty());
    server.abort();
}

#[tokio::test]
async fn interrupted_range_retries_only_the_failed_segment_without_duplicate_bytes() {
    let (client, state, server) = spawn_interrupted_range_server(1).await;
    let mut output = Vec::new();
    let mut progress = Vec::new();
    let result = client
        .download_range_to_writer_with_progress(
            DownloadRangeRequest {
                key: "large.bin",
                snapshot: None,
                version: None,
                object_id: None,
                range: RequestedRange {
                    offset: 0,
                    length: state.payload.len() as u64,
                },
            },
            &mut output,
            &mut |update| progress.push(update.bytes_downloaded),
            &|| false,
        )
        .await
        .expect("an interrupted segment should recover within the download");
    assert_eq!(output, *state.payload);
    assert_eq!(result.bytes_downloaded, state.payload.len() as u64);
    assert_eq!(progress, vec![0, 1_048_576, 2_097_152, 2_097_169]);
    assert_eq!(
        *state.ranges.lock().await,
        vec![
            (0, 1_048_575),
            (1_048_576, 2_097_151),
            (1_310_720, 2_097_151),
            (2_097_152, 2_097_168)
        ]
    );
    let attempts = client
        .connection_diagnostics()
        .endpoints
        .remove(0)
        .recent_attempts;
    assert!(attempts.iter().any(|attempt| {
        attempt.outcome == "failure"
            && attempt
                .error
                .as_deref()
                .is_some_and(|error| error.contains("incomplete"))
    }));
    server.abort();
}

#[tokio::test]
async fn interrupted_range_fails_over_without_replaying_written_bytes() {
    let (primary, primary_state, primary_server) = spawn_interrupted_range_server(usize::MAX).await;
    let (fallback, fallback_state, fallback_server) = spawn_interrupted_range_server(0).await;
    let client = BerryKeepClient::combine(vec![primary, fallback]).expect("routes should combine");
    let mut output = Vec::new();
    client
        .download_with_range_requests("large.bin", None, None, &mut output)
        .await
        .expect("another route should recover the interrupted segment");
    assert_eq!(output, *primary_state.payload);
    assert_eq!(primary_state.ranges.lock().await.len(), 2);
    assert_eq!(
        fallback_state.ranges.lock().await[0],
        (1_310_720, 2_097_151)
    );
    primary_server.abort();
    fallback_server.abort();
}

#[tokio::test]
async fn interrupted_range_exhaustion_preserves_the_valid_staged_prefix() {
    let (client, state, server) = spawn_interrupted_range_server(usize::MAX).await;
    let staging_root =
        std::env::temp_dir().join(format!("berrykeep-interrupted-{}", Uuid::new_v4()));
    let (target, partial, resume_state) =
        staged_download_paths(&staging_root, "large.bin", None, None);
    let worker_client = client.clone();
    let worker_root = staging_root.clone();
    let (result, output) = tokio::task::spawn_blocking(move || {
        let mut output = Vec::new();
        let result = worker_client.download_to_writer_resumable_staged(
            "large.bin",
            None,
            None,
            &mut output,
            worker_root,
        );
        (result, output)
    })
    .await
    .expect("download worker should finish");
    let error = result.expect_err("repeated interruptions must exhaust a finite retry budget");
    assert!(format!("{error:#}").contains("incomplete"));
    assert!(output.is_empty());
    assert!(!target.exists());
    assert!(resume_state.exists());
    let partial_bytes = fs::read(&partial).expect("partial file should remain");
    let resume_offset = partial_bytes.len();
    assert!(resume_offset > DOWNLOAD_SEGMENT_SIZE_BYTES);
    assert!(partial_bytes == state.payload[..resume_offset]);
    assert!(
        state.ranges.lock().await.len() <= 4,
        "retry budget must be bounded"
    );

    state.failures_remaining.store(0, Ordering::SeqCst);
    state.ranges.lock().await.clear();
    let output = tokio::task::spawn_blocking(move || {
        let mut output = Vec::new();
        client
            .download_to_writer_resumable_staged(
                "large.bin",
                None,
                None,
                &mut output,
                &staging_root,
            )
            .expect("a later download should resume after completed segments");
        fs::remove_dir_all(staging_root).expect("staging directory should be removed");
        output
    })
    .await
    .expect("resume worker should finish");
    assert_eq!(output, *state.payload);
    assert_eq!(state.ranges.lock().await[0].0, resume_offset);
    server.abort();
}

#[tokio::test]
async fn interrupted_range_retry_backoff_remains_cancellable() {
    let (client, state, server) = spawn_interrupted_range_server(usize::MAX).await;
    let mut output = Vec::new();
    let error = client
        .download_range_to_writer_with_progress(
            DownloadRangeRequest {
                key: "large.bin",
                snapshot: None,
                version: None,
                object_id: None,
                range: RequestedRange {
                    offset: 0,
                    length: state.payload.len() as u64,
                },
            },
            &mut output,
            &mut |_| {},
            &|| {
                state
                    .ranges
                    .try_lock()
                    .is_ok_and(|ranges| ranges.len() >= 2)
            },
        )
        .await
        .expect_err("cancellation should interrupt range retry backoff");
    assert!(error.to_string().contains("download canceled"));
    assert_eq!(state.ranges.lock().await.len(), 2);
    assert!(output.len() >= DOWNLOAD_SEGMENT_SIZE_BYTES);
    assert!(output.len() <= DOWNLOAD_SEGMENT_SIZE_BYTES + DOWNLOAD_SEGMENT_SIZE_BYTES / 4);
    assert!(output == state.payload[..output.len()]);
    server.abort();
}

#[tokio::test]
async fn interrupted_range_retries_keep_qualified_snapshots_on_their_owner() {
    let (other, other_state, other_server) = spawn_interrupted_range_server(0).await;
    let (owner, owner_state, owner_server) = spawn_interrupted_range_server(1).await;
    let owner_node_id = NodeId::new_v4();
    let ClientRequestAuth::SignedIdentity(identity) = owner.auth_snapshot() else {
        panic!("fixture should use a signed identity");
    };
    let owner = direct_http_test_client_for_node(
        owner
            .direct_server_base_url()
            .expect("owner URL should exist"),
        owner_node_id,
    )
    .with_client_identity(identity);
    let client = BerryKeepClient::combine(vec![other, owner]).expect("routes should combine");
    let selector = client_snapshot_selector(owner_node_id, "snapshot-1");
    let mut output = Vec::new();
    client
        .download_with_range_requests("large.bin", Some(&selector), None, &mut output)
        .await
        .expect("snapshot range retry should recover on its owner");
    assert_eq!(output, *owner_state.payload);
    assert!(other_state.ranges.lock().await.is_empty());
    assert_eq!(owner_state.ranges.lock().await.len(), 4);
    other_server.abort();
    owner_server.abort();
}

struct BrokenDownloadWriter {
    fail_on_flush: bool,
}

impl Write for BrokenDownloadWriter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        if self.fail_on_flush {
            Ok(buffer.len())
        } else {
            Err(io::Error::other("destination unavailable"))
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        Err(io::Error::other("destination unavailable"))
    }
}

#[tokio::test]
async fn object_range_output_errors_do_not_retry_or_penalize_routes() {
    for fail_on_flush in [false, true] {
        let (primary, primary_state, primary_server) = spawn_interrupted_range_server(0).await;
        let (fallback, fallback_state, fallback_server) = spawn_interrupted_range_server(0).await;
        let client =
            BerryKeepClient::combine(vec![primary, fallback]).expect("routes should combine");
        let error = client
            .download_with_range_requests(
                "large.bin",
                None,
                None,
                &mut BrokenDownloadWriter { fail_on_flush },
            )
            .await
            .expect_err("a destination failure should stop the operation");
        assert!(format!("{error:#}").contains("destination unavailable"));
        assert_eq!(primary_state.ranges.lock().await.len(), 1);
        assert!(fallback_state.ranges.lock().await.is_empty());
        assert!(
            client
                .connection_diagnostics()
                .endpoints
                .iter()
                .all(|endpoint| endpoint.total_failures == 0)
        );
        primary_server.abort();
        fallback_server.abort();
    }
}

fn object_read_test_response(
    status: StatusCode,
    chunks: Vec<io::Result<Bytes>>,
) -> StreamedRelativePathResponse {
    StreamedRelativePathResponse {
        status,
        headers: HeaderMap::from_iter([(CONTENT_LENGTH, HeaderValue::from_static("4"))]),
        body: Box::pin(futures_util::stream::iter(chunks)),
    }
}

#[tokio::test]
async fn object_range_body_errors_report_the_valid_prefix_for_resume() {
    for (chunks, expected_prefix) in [
        (vec![], b"".as_slice()),
        (vec![Ok(Bytes::from_static(b"ab"))], b"ab".as_slice()),
        (vec![Ok(Bytes::from_static(b"abcde"))], b"".as_slice()),
        (
            vec![
                Ok(Bytes::from_static(b"ab")),
                Err(io::ErrorKind::UnexpectedEof.into()),
            ],
            b"ab".as_slice(),
        ),
    ] {
        let mut output = b"previous segment".to_vec();
        let result = read_object_response_to_writer(
            object_read_test_response(StatusCode::PARTIAL_CONTENT, chunks),
            ObjectReadOptions::range((10, 13), false),
            &mut output,
        )
        .await;
        assert!(
            matches!(result, Err(ObjectReadFailure::InterruptedRange { bytes_written, .. }) if bytes_written == expected_prefix.len() as u64)
        );
        assert_eq!(
            output,
            [b"previous segment".as_slice(), expected_prefix].concat()
        );
    }
}

#[tokio::test]
async fn object_read_full_response_cannot_be_replayed_after_partial_output() {
    for chunks in [
        vec![Ok(Bytes::from_static(b"ab"))],
        vec![
            Ok(Bytes::from_static(b"ab")),
            Err(io::ErrorKind::UnexpectedEof.into()),
        ],
    ] {
        let mut output = Vec::new();
        let result = read_object_response_to_writer(
            object_read_test_response(StatusCode::OK, chunks),
            ObjectReadOptions::range((0, 3), true),
            &mut output,
        )
        .await;
        assert!(matches!(
            result,
            Err(ObjectReadFailure::Transport {
                output_reusable: false,
                ..
            })
        ));
        assert_eq!(output, b"ab");
    }
}

#[tokio::test]
async fn rejected_range_response_does_not_contaminate_resumable_downloads() {
    for status in [
        StatusCode::NOT_FOUND,
        StatusCode::FORBIDDEN,
        StatusCode::RANGE_NOT_SATISFIABLE,
        StatusCode::BAD_GATEWAY,
        StatusCode::OK,
    ] {
        let (client, state, server) =
            spawn_range_response_server(1, DOWNLOAD_SEGMENT_SIZE_BYTES, status).await;
        let staging_root =
            std::env::temp_dir().join(format!("berrykeep-rejected-{}", Uuid::new_v4()));
        let (_, partial, _) = staged_download_paths(&staging_root, "large.bin", None, None);
        let worker_client = client.clone();
        let worker_root = staging_root.clone();
        let (result, output) = tokio::task::spawn_blocking(move || {
            let mut output = Vec::new();
            let result = worker_client.download_to_writer_resumable_staged(
                "large.bin",
                None,
                None,
                &mut output,
                worker_root,
            );
            (result, output)
        })
        .await
        .expect("rejected download worker should finish");
        result.expect_err("the rejected range response must stop this download");
        assert!(output.is_empty());
        if !is_retryable_transport_status(status) {
            assert_eq!(
                client.connection_diagnostics().endpoints[0].total_failures,
                0,
                "a definitive {status} response must not penalize a healthy route"
            );
        }
        assert!(
            fs::read(&partial).expect("partial file should remain")
                == state.payload[..DOWNLOAD_SEGMENT_SIZE_BYTES],
            "rejected {status} payload must not enter the partial file"
        );
        let output = tokio::task::spawn_blocking(move || {
            let mut output = Vec::new();
            client
                .download_to_writer_resumable_staged(
                    "large.bin",
                    None,
                    None,
                    &mut output,
                    &staging_root,
                )
                .expect("the next download should resume without rejected response bytes");
            fs::remove_dir_all(staging_root).expect("staging root should be removed");
            output
        })
        .await
        .expect("resume worker should finish");
        assert_eq!(output, *state.payload);
        server.abort();
    }
}

#[tokio::test]
async fn rejected_full_response_for_a_partial_range_never_reaches_the_writer() {
    let (client, _, server) = spawn_range_response_server(1, 0, StatusCode::OK).await;
    let mut output = Vec::new();
    client
        .download_range_to_writer_with_progress(
            DownloadRangeRequest {
                key: "large.bin",
                snapshot: None,
                version: None,
                object_id: None,
                range: RequestedRange {
                    offset: 0,
                    length: 4,
                },
            },
            &mut output,
            &mut |_| {},
            &|| false,
        )
        .await
        .expect_err("a full response cannot satisfy a partial-object range");
    assert!(output.is_empty());
    server.abort();
}

fn capture_download_operations(
    name: &'static str,
) -> Arc<std::sync::Mutex<Vec<ClientConnectionOperationResult>>> {
    let operations = Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = operations.clone();
    set_connection_diagnostics_observer(Some(Arc::new(move |event| {
        if event.connection_name.as_deref() == Some(name)
            && let Some(operation) = event.completed_operation
        {
            captured.lock().expect("operations lock").push(operation);
        }
    })));
    operations
}

#[tokio::test]
async fn interrupted_range_owner_disappearance_preserves_and_publishes_the_read_failure() {
    let _guard = CONNECTION_DIAGNOSTICS_OBSERVER_TEST_LOCK.lock().await;
    let operations = capture_download_operations("download-owner-disappeared");
    let _reset = ConnectionDiagnosticsObserverReset;
    let (client, _, server) = spawn_interrupted_range_server(1).await;
    let owner_id = NodeId::new_v4();
    let client =
        direct_http_test_client_for_node(client.direct_server_base_url().unwrap(), owner_id)
            .with_client_identity(match client.auth_snapshot() {
                ClientRequestAuth::SignedIdentity(identity) => identity,
                _ => unreachable!(),
            })
            .with_connection_name("download-owner-disappeared");
    let disappearing_client = client.clone();
    client.set_transport_failure_refresh_observer(Some(Arc::new(move || {
        disappearing_client
            .transport_router
            .endpoints
            .write()
            .expect("route registry lock")
            .clear();
    })));
    let error = client
        .download_with_range_requests(
            "large.bin",
            Some(&client_snapshot_selector(owner_id, "snapshot-1")),
            None,
            &mut Vec::new(),
        )
        .await
        .expect_err("removing the snapshot owner must finish the failed operation");
    client.set_transport_failure_refresh_observer(None);
    assert!(
        format!("{error:#}").contains("incomplete"),
        "original read failure was lost: {error:#}"
    );
    assert!(operations.lock().unwrap().iter().any(|operation| {
        operation
            .attempt
            .error
            .as_deref()
            .is_some_and(|error| error.contains("incomplete"))
    }));
    server.abort();
}

struct FailAfterPartialRangeWriter(usize);

impl Write for FailAfterPartialRangeWriter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        if self.0 >= DOWNLOAD_SEGMENT_SIZE_BYTES + DOWNLOAD_SEGMENT_SIZE_BYTES / 4 {
            return Err(io::Error::other("destination unavailable"));
        }
        self.0 += buffer.len();
        Ok(buffer.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn interrupted_range_output_failure_still_publishes_previous_route_failures() {
    let _guard = CONNECTION_DIAGNOSTICS_OBSERVER_TEST_LOCK.lock().await;
    let operations = capture_download_operations("download-output-failed");
    let _reset = ConnectionDiagnosticsObserverReset;
    let (primary, _, primary_server) = spawn_interrupted_range_server(usize::MAX).await;
    let (fallback, _, fallback_server) = spawn_interrupted_range_server(0).await;
    let client = BerryKeepClient::combine(vec![primary, fallback])
        .unwrap()
        .with_connection_name("download-output-failed");
    let error = client
        .download_with_range_requests("large.bin", None, None, &mut FailAfterPartialRangeWriter(0))
        .await
        .expect_err("the destination failure must stop range replay");
    assert!(format!("{error:#}").contains("destination unavailable"));
    assert!(operations.lock().unwrap().iter().any(|operation| {
        operation
            .attempt
            .error
            .as_deref()
            .is_some_and(|error| error.contains("incomplete"))
    }));
    primary_server.abort();
    fallback_server.abort();
}

#[tokio::test]
async fn interrupted_range_without_an_object_validator_cannot_resume_partial_output() {
    let (state, server) = spawn_direct_transport_test_server(
        206,
        vec![RelayHttpHeader {
            name: "content-length".into(),
            value: "1048576".into(),
        }],
        vec![0x69; DOWNLOAD_SEGMENT_SIZE_BYTES / 4],
    )
    .await;
    let client = direct_transport_test_client(
        &state,
        relay_test_identity(&state.security, "unvalidated-range"),
    );
    let mut output = Vec::new();
    client
        .stream_object_source_to_writer(
            ObjectReadSource {
                key: "large.bin",
                snapshot: None,
                version: None,
                object_id: None,
            },
            ObjectReadOptions::range((0, DOWNLOAD_SEGMENT_SIZE_BYTES as u64 - 1), true),
            None,
            &mut output,
        )
        .await
        .expect_err("partial output without an ETag or immutable selector must not be resumed");
    assert_eq!(output.len(), DOWNLOAD_SEGMENT_SIZE_BYTES / 4);
    assert_eq!(
        client.connection_diagnostics().endpoints[0]
            .recent_attempts
            .iter()
            .filter(|attempt| attempt.url.contains("/store/large.bin"))
            .count(),
        1
    );
    server.abort();
}

#[tokio::test]
async fn interrupted_range_never_appends_a_full_response_after_partial_output() {
    let mut options = ObjectReadOptions::range((0, 3), true);
    options.resume_after(2);
    let mut output = b"ab".to_vec();
    let result = read_object_response_to_writer(
        object_read_test_response(StatusCode::OK, vec![Ok(Bytes::from_static(b"junk"))]),
        options,
        &mut output,
    )
    .await;
    assert!(matches!(
        result,
        Err(ObjectReadFailure::RejectedResponse(StatusCode::OK))
    ));
    assert_eq!(output, b"ab");
}

#[tokio::test]
async fn rejected_retryable_status_fails_over_without_writing_the_error_body() {
    for status in [
        StatusCode::BAD_GATEWAY,
        StatusCode::SERVICE_UNAVAILABLE,
        StatusCode::GATEWAY_TIMEOUT,
    ] {
        let (primary, primary_state, primary_server) =
            spawn_range_response_server(1, DOWNLOAD_SEGMENT_SIZE_BYTES, status).await;
        let (fallback, fallback_state, fallback_server) = spawn_interrupted_range_server(0).await;
        let client = BerryKeepClient::combine(vec![primary, fallback]).unwrap();
        let mut output = Vec::new();
        client
            .download_with_range_requests("large.bin", None, None, &mut output)
            .await
            .expect("a transient HTTP status should fail over to the remaining route");
        assert!(output == *primary_state.payload);
        assert_eq!(
            fallback_state.ranges.lock().await[0].0,
            DOWNLOAD_SEGMENT_SIZE_BYTES
        );
        assert!(
            client
                .connection_diagnostics()
                .endpoints
                .iter()
                .flat_map(|endpoint| &endpoint.recent_attempts)
                .any(|attempt| attempt.outcome == "failure"
                    && attempt.status_code == Some(status.as_u16()))
        );
        primary_server.abort();
        fallback_server.abort();
    }
}
