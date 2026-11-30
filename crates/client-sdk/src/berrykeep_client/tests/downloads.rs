use super::*;

#[derive(Clone)]
struct InterruptedRangeServer {
    payload: Arc<Vec<u8>>,
    failing_offset: usize,
    failures_remaining: Arc<AtomicUsize>,
    ranges: Arc<Mutex<Vec<(usize, usize)>>>,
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
                let (status, body) = if request.method == "HEAD" {
                    headers.push(TransportHeader {
                        name: CONTENT_LENGTH.to_string(),
                        value: state.payload.len().to_string(),
                    });
                    (StatusCode::OK, Vec::new())
                } else if let Some(range) = request
                    .headers
                    .iter()
                    .find(|header| header.name.eq_ignore_ascii_case("range"))
                {
                    let (start, end) = parse_range_header(&range.value, state.payload.len());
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
                            value: format!("bytes {start}-{end}/{}", state.payload.len()),
                        },
                    ]);
                    let interrupted = start == state.failing_offset
                        && state
                            .failures_remaining
                            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| {
                                remaining.checked_sub(1)
                            })
                            .is_ok();
                    let body_end = if interrupted {
                        start + (end - start + 1) / 4
                    } else {
                        end + 1
                    };
                    (
                        StatusCode::PARTIAL_CONTENT,
                        state.payload[start..body_end].to_vec(),
                    )
                } else if request.path == "/api/v1/health" {
                    (StatusCode::OK, Vec::new())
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
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("download listener should bind");
    let state = InterruptedRangeServer {
        payload: Arc::new(
            (0..DOWNLOAD_SEGMENT_SIZE_BYTES * 2 + 17)
                .map(|index| (index % 251) as u8)
                .collect(),
        ),
        failing_offset: DOWNLOAD_SEGMENT_SIZE_BYTES,
        failures_remaining: Arc::new(AtomicUsize::new(failures)),
        ranges: Arc::new(Mutex::new(Vec::new())),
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
            (1_048_576, 2_097_151),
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
async fn interrupted_range_fails_over_without_appending_the_partial_attempt() {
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
        (1_048_576, 2_097_151)
    );
    primary_server.abort();
    fallback_server.abort();
}

#[tokio::test]
async fn interrupted_range_exhaustion_preserves_only_completed_staged_segments() {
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
    assert_eq!(
        fs::read(&partial).expect("partial file should remain"),
        state.payload[..DOWNLOAD_SEGMENT_SIZE_BYTES]
    );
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
    assert_eq!(state.ranges.lock().await[0].0, DOWNLOAD_SEGMENT_SIZE_BYTES);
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
    assert_eq!(output, state.payload[..DOWNLOAD_SEGMENT_SIZE_BYTES]);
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
async fn object_range_body_errors_and_invalid_lengths_never_reach_the_destination() {
    for chunks in [
        vec![],
        vec![Ok(Bytes::from_static(b"ab"))],
        vec![Ok(Bytes::from_static(b"abcde"))],
        vec![
            Ok(Bytes::from_static(b"ab")),
            Err(io::ErrorKind::UnexpectedEof.into()),
        ],
    ] {
        let mut output = b"previous segment".to_vec();
        let result = read_object_response_to_writer(
            object_read_test_response(StatusCode::PARTIAL_CONTENT, chunks),
            Some((10, 13)),
            &mut output,
        )
        .await;
        assert!(matches!(
            result,
            Err(ObjectReadFailure::InterruptedRange(_))
        ));
        assert_eq!(output, b"previous segment");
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
            Some((0, 3)),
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
