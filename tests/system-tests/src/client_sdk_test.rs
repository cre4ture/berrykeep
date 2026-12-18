#[cfg(test)]
mod tests {
    const CHUNK_UPLOAD_THRESHOLD_BYTES: usize = 1024 * 1024;
    const KNOWN_EXPIRED_RENDEZVOUS_CLIENT_IDENTITY_NOT_AFTER_UNIX: i64 = 1_776_690_574;
    const KNOWN_EXPIRED_RENDEZVOUS_CLIENT_IDENTITY_PEM: &str = concat!(
        "-----BEGIN CERTIFICATE-----\n",
        "MIIB3DCCAYKgAwIBAgITK3r0r5jwkdN+susWXewPKMOgPDAKBggqhkjOPQQDAjBA\n",
        "MT4wPAYDVQQDDDVpcm9ubWVzaC1jbHVzdGVyLTAxOWQwMmViLWFiMzktNzIyMC05\n",
        "MTFhLWMwZWFmY2IzODI0OTAeFw0yNjAzMjExMzA5MzRaFw0yNjA0MjAxMzA5MzRa\n",
        "MD8xPTA7BgNVBAMMNGlyb25tZXNoLWRldmljZS0wMTlkMTA4My1lYTIzLTdiZjEt\n",
        "YjVjYi0xZDVmY2ViNTBlOGEwWTATBgcqhkjOPQIBBggqhkjOPQMBBwNCAASeG/Cl\n",
        "E3s04e07hBjVXH8/IMPXIiGewwOLPXEcJM4pU0ELoDcfpgZ0evvEiOKFC+R19CI3\n",
        "/dbbU02U0VnXMMXxo1wwWjBDBgNVHREEPDA6hjh1cm46aXJvbm1lc2g6ZGV2aWNl\n",
        "OjAxOWQxMDgzLWVhMjMtN2JmMS1iNWNiLTFkNWZjZWI1MGU4YTATBgNVHSUEDDAK\n",
        "BggrBgEFBQcDAjAKBggqhkjOPQQDAgNIADBFAiBPOa5XZSZLs8CqhQO9PscDS2Il\n",
        "jkjn2HXRB0g2pB2aeAIhALe+yYYMAqULo8WmhjcudAgQm/1vYSjowEWtUcMCY2J3\n",
        "-----END CERTIFICATE-----\n",
        "-----BEGIN PRIVATE KEY-----\n",
        "MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgaxQmF3EgQxM8/nYg\n",
        "C4fi+hVjqma6xwFK4pwamjmotA+hRANCAASeG/ClE3s04e07hBjVXH8/IMPXIiGe\n",
        "wwOLPXEcJM4pU0ELoDcfpgZ0evvEiOKFC+R19CI3/dbbU02U0VnXMMXx\n",
        "-----END PRIVATE KEY-----\n"
    );

    use std::fs;
    use std::io::Cursor;
    use std::time::{Duration, UNIX_EPOCH};

    use anyhow::{Context, Result};
    use bytes::Bytes;
    use client_sdk::{
        BootstrapEndpointUse, ClientConnectionDiagnosticImpact, ClientNode,
        ClientRouteMaintenancePolicy, ConnectionBootstrap, ContentAddressedClientCache,
        BerryKeepClient, LatencyProbeConfig,
        PlannedConnectionBootstrapTarget, UploadMode, UploadSessionChunkRef,
        build_http_client_from_planned_targets,
        build_http_client_with_identity_from_planned_targets, enroll_connection_input_blocking,
    };
    use rcgen::{CertificateParams, KeyPair, SanType};
    use serde_json::json;
    use time::OffsetDateTime;
    use transport_sdk::{
        rendezvous_client_identity_has_expected_cluster_uri_san,
        rendezvous_client_identity_is_expired_at, rendezvous_client_identity_needs_renewal_at,
    };
    use uuid::Uuid;

    use crate::framework::{
        EnrolledTestClient, TEST_ADMIN_TOKEN, fresh_data_dir, issue_bootstrap_bundle,
        issue_bootstrap_bundle_and_enroll_client, issue_bootstrap_claim,
        latest_snapshot_id_for_client, localhost_internal_base_url_from_public_bind, register_node,
        start_authenticated_server, start_open_server_with_config, start_open_server_with_env,
        start_rendezvous_service, start_rendezvous_service_with_env, stop_server,
        wait_for_online_nodes, wait_for_rendezvous_candidate_endpoint,
        wait_for_rendezvous_mesh_peer_connected, wait_for_rendezvous_registered_endpoints,
    };

    fn legacy_rendezvous_identity_without_cluster_san() -> String {
        let key_pair = KeyPair::generate().expect("legacy identity key should generate");
        let now = OffsetDateTime::now_utc();
        let mut params = CertificateParams::new(Vec::new()).expect("legacy certificate params");
        params.not_before = now - time::Duration::days(1);
        params.not_after = now + time::Duration::days(30);
        params.subject_alt_names = vec![SanType::URI(
            format!("urn:berrykeep:device:{}", Uuid::now_v7())
                .try_into()
                .expect("legacy device SAN should parse"),
        )];
        let certificate = params
            .self_signed(&key_pair)
            .expect("legacy identity certificate should issue");
        format!("{}{}", certificate.pem(), key_pair.serialize_pem())
    }

    async fn start_authenticated_test_client(
        bind: &str,
        server_name: &str,
        client_name: &str,
    ) -> Result<(crate::framework::ChildGuard, EnrolledTestClient)> {
        let data_dir = fresh_data_dir(server_name);
        let client_dir = fresh_data_dir(client_name);
        let node_id = Uuid::new_v4().to_string();
        let server = start_authenticated_server(bind, &data_dir, &node_id, 1).await?;
        let base_url = format!("http://{bind}");
        let http = reqwest::Client::new();
        let enrolled = issue_bootstrap_bundle_and_enroll_client(
            &http,
            &base_url,
            TEST_ADMIN_TOKEN,
            &client_dir,
            "client.bootstrap.json",
            Some(client_name),
            Some(3600),
        )
        .await?;
        Ok((server, enrolled))
    }

    fn count_files_recursively(root: &std::path::Path) -> Result<usize> {
        fn visit(path: &std::path::Path, total: &mut usize) -> Result<()> {
            for entry in std::fs::read_dir(path)? {
                let entry = entry?;
                let path = entry.path();
                if path.is_dir() {
                    visit(&path, total)?;
                } else {
                    *total += 1;
                }
            }
            Ok(())
        }

        let mut total = 0;
        visit(root, &mut total)?;
        Ok(total)
    }

    #[tokio::test]
    async fn sdk_roundtrip_against_live_server() -> Result<()> {
        let bind = "127.0.0.1:19230";
        let (mut server, enrolled) =
            start_authenticated_test_client(bind, "sdk-roundtrip-server", "sdk-roundtrip-client")
                .await?;

        let client = ClientNode::with_client(enrolled.build_client_async().await?);
        let key = "sdk-roundtrip";
        let value = Bytes::from_static(b"hello-from-sdk");

        client.put(key, value.clone()).await?;
        let fetched = client.get(key).await?;
        assert_eq!(fetched, value);

        stop_server(&mut server).await;
        Ok(())
    }

    #[tokio::test]
    async fn sdk_can_overwrite_existing_key_with_empty_bytes() -> Result<()> {
        let bind = "127.0.0.1:19249";
        let (mut server, enrolled) = start_authenticated_test_client(
            bind,
            "sdk-empty-overwrite-server",
            "sdk-empty-overwrite-client",
        )
        .await?;

        let result = async {
            let sdk = enrolled.build_client_async().await?;

            sdk.put_large_aware("zero-byte-overwrite.txt", Bytes::from_static(b"seed"))
                .await?;
            sdk.put_large_aware("zero-byte-overwrite.txt", Bytes::new())
                .await?;

            let fetched = sdk.get("zero-byte-overwrite.txt").await?;
            assert_eq!(fetched, Bytes::new());

            let head = sdk
                .head_object("zero-byte-overwrite.txt", None, None)
                .await?;
            assert_eq!(head.total_size_bytes, 0);

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut server).await;
        result
    }

    #[tokio::test]
    async fn android_style_enrollment_verifies_signed_store_index() -> Result<()> {
        let bind = "127.0.0.1:19243";
        let data_dir = fresh_data_dir("android-style-enroll-server");
        let node_id = Uuid::new_v4().to_string();
        let mut server = start_authenticated_server(bind, &data_dir, &node_id, 1).await?;

        let result = async {
            let base_url = format!("http://{bind}");
            let http = reqwest::Client::new();
            let issued_bootstrap = issue_bootstrap_bundle(
                &http,
                &base_url,
                TEST_ADMIN_TOKEN,
                Some("android-style-client"),
                Some(3600),
            )
            .await?;

            let bootstrap_json = issued_bootstrap.to_json_pretty()?;
            let enrolled = tokio::task::spawn_blocking(move || {
                enroll_connection_input_blocking(
                    &bootstrap_json,
                    None,
                    Some("android-style-client"),
                )
            })
            .await
            .context("android-style enrollment task panicked")??;
            let connection_bootstrap_json = enrolled
                .connection_bootstrap_json
                .clone()
                .context("enrollment response did not include connection_bootstrap_json")?;
            let client_identity_json = enrolled
                .client_identity_material()
                .context("failed to build Android-style client identity material")?
                .to_json_pretty()?;

            let server_ca_pem = enrolled.server_ca_pem.clone();
            let sdk = tokio::task::spawn_blocking(move || {
                sync_agent_core::build_configured_client(
                    None,
                    Some(&connection_bootstrap_json),
                    server_ca_pem.as_deref(),
                    Some(&client_identity_json),
                )
            })
            .await
            .context("Android-style client reconstruction task panicked")?
            .context("failed to rebuild client from Android-style persisted state")?;

            sdk.store_index(None, 1, None)
                .await
                .context("Android-style signed access verification failed")?;

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut server).await;
        result
    }

    #[tokio::test]
    async fn android_style_claim_enrollment_uses_credential_issuer_direct_endpoint() -> Result<()> {
        let rendezvous_bind = "127.0.0.1:19244";
        let bind_b = "127.0.0.1:19245";
        let bind_a = "127.0.0.1:19246";
        let cluster_id = "11111111-1111-7111-8111-111111111144";
        let node_id_a = "00000000-0000-0000-0000-000000000924";
        let node_id_b = "00000000-0000-0000-0000-000000000110";

        let rendezvous_url = format!("http://{rendezvous_bind}");
        let base_a = format!("http://{bind_a}");
        let base_b = format!("http://{bind_b}");
        let data_a = fresh_data_dir("android-style-claim-node-a");
        let data_b = fresh_data_dir("android-style-claim-node-b");

        let node_env = [
            ("BERRYKEEP_CLUSTER_ID", cluster_id),
            ("BERRYKEEP_RENDEZVOUS_URLS", rendezvous_url.as_str()),
            ("BERRYKEEP_RELAY_MODE", "fallback"),
            ("BERRYKEEP_ADMIN_TOKEN", TEST_ADMIN_TOKEN),
            ("BERRYKEEP_REQUIRE_CLIENT_AUTH", "true"),
            ("BERRYKEEP_PUBLIC_PEER_API_ENABLED", "true"),
        ];

        let mut rendezvous = start_rendezvous_service(rendezvous_bind).await?;
        let mut node_b =
            start_open_server_with_env(bind_b, &data_b, node_id_b, 2, &node_env).await?;
        let mut node_a =
            start_open_server_with_env(bind_a, &data_a, node_id_a, 2, &node_env).await?;

        let result = async {
            let http = reqwest::Client::new();
            register_node(&http, &base_a, node_id_b, &base_b, "dc-b", "rack-b").await?;
            register_node(&http, &base_b, node_id_a, &base_a, "dc-a", "rack-a").await?;
            wait_for_online_nodes(&http, &base_a, 2, 120).await?;
            wait_for_rendezvous_registered_endpoints(&rendezvous_url, 2, 120).await?;

            let issued = issue_bootstrap_claim(
                &http,
                &base_a,
                TEST_ADMIN_TOKEN,
                Some("android-style-claim-client"),
                Some(3600),
                None,
            )
            .await?;
            issued.validate()?;

            assert_eq!(issued.bootstrap_claim.target_node_id.to_string(), node_id_a);

            let claim_json = issued.bootstrap_claim.to_json_pretty()?;
            let enrolled = tokio::task::spawn_blocking(move || {
                enroll_connection_input_blocking(
                    &claim_json,
                    None,
                    Some("android-style-claim-client"),
                )
            })
            .await
            .context("Android-style claim enrollment task panicked")??;
            let connection_bootstrap_json = enrolled
                .connection_bootstrap_json
                .clone()
                .context("claim enrollment response did not include connection_bootstrap_json")?;
            let persisted_bootstrap =
                ConnectionBootstrap::from_json_str(&connection_bootstrap_json)
                    .context("failed to parse Android-style persisted claim bootstrap")?;
            let public_direct_node_ids = persisted_bootstrap
                .direct_endpoints
                .iter()
                .filter(|endpoint| endpoint.usage == Some(BootstrapEndpointUse::PublicApi))
                .filter_map(|endpoint| endpoint.node_id.map(|node_id| node_id.to_string()))
                .collect::<Vec<_>>();
            let mut public_direct_node_ids = public_direct_node_ids;
            public_direct_node_ids.sort();
            let mut expected_public_direct_node_ids =
                vec![node_id_a.to_string(), node_id_b.to_string()];
            expected_public_direct_node_ids.sort();
            assert_eq!(
                public_direct_node_ids,
                expected_public_direct_node_ids
            );

            let client_identity_json = enrolled
                .client_identity_material()
                .context("failed to build Android-style claim identity material")?
                .to_json_pretty()?;
            let server_ca_pem = enrolled.server_ca_pem.clone();
            let sdk = tokio::task::spawn_blocking(move || {
                sync_agent_core::build_configured_client(
                    None,
                    Some(&connection_bootstrap_json),
                    server_ca_pem.as_deref(),
                    Some(&client_identity_json),
                )
            })
            .await
            .context("Android-style claim client reconstruction task panicked")?
            .context("failed to rebuild client from Android-style persisted claim state")?;

            sdk.store_index(None, 1, None)
                .await
                .context("Android-style claim signed access verification failed")?;

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut rendezvous).await;
        stop_server(&mut node_a).await;
        stop_server(&mut node_b).await;
        let _ = fs::remove_dir_all(&data_a);
        let _ = fs::remove_dir_all(&data_b);
        result
    }

    #[tokio::test]
    async fn client_node_cache_entries_and_remove_cached_work() -> Result<()> {
        let bind = "127.0.0.1:19231";
        let (mut server, enrolled) = start_authenticated_test_client(
            bind,
            "client-node-cache-server",
            "client-node-cache-client",
        )
        .await?;

        let client = ClientNode::with_client(enrolled.build_client_async().await?);
        let key = "cache-key";
        let payload = Bytes::from_static(b"cached-value");

        let result = async {
            client.put(key, payload.clone()).await?;

            let fetched = client.get(key).await?;
            assert_eq!(fetched, payload);

            let entries = client.cache_entries().await;
            assert!(
                entries
                    .iter()
                    .any(|entry| { entry.key == key && entry.size_bytes == payload.len() })
            );

            client.remove_cached(key).await?;
            assert!(client.remove_cached(key).await.is_err());

            let refetched = client.get_cached_or_fetch(key).await?;
            assert_eq!(refetched, payload);
            let entries = client.cache_entries().await;
            assert!(entries.iter().any(|entry| entry.key == key));

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut server).await;
        result
    }

    #[tokio::test]
    async fn client_node_snapshot_and_reader_writer_paths_work() -> Result<()> {
        let bind = "127.0.0.1:19232";
        let (mut server, enrolled) = start_authenticated_test_client(
            bind,
            "client-node-snapshots-server",
            "client-node-snapshots-client",
        )
        .await?;

        let sdk = enrolled.build_client_async().await?;
        let client = ClientNode::with_client(sdk.clone());

        let result = async {
            let versioned_key = "history/client-node";
            let first = Bytes::from_static(b"v1-from-client-node");
            let second = Bytes::from_static(b"v2-from-client-node");

            client.put(versioned_key, first.clone()).await?;
            let snapshot_id = latest_snapshot_id_for_client(&sdk).await?;
            client
                .put_large_aware(versioned_key, second.clone())
                .await?;

            let historical = client
                .get_with_selector(versioned_key, Some(&snapshot_id), None)
                .await?;
            assert_eq!(historical, first);

            let latest = client.get(versioned_key).await?;
            assert_eq!(latest, second);

            let snapshot_for_writer = snapshot_id.clone();
            let writer_client = client.clone();
            let historical_writer = tokio::task::spawn_blocking(move || -> Result<Vec<u8>> {
                let mut historical_writer = Vec::new();
                writer_client.get_with_selector_writer(
                    versioned_key,
                    Some(&snapshot_for_writer),
                    None,
                    &mut historical_writer,
                )?;
                Ok(historical_writer)
            })
            .await
            .context("client_node get_with_selector_writer task join failed")??;
            assert_eq!(historical_writer, first);

            let chunked_key = "reader/client-node";
            client
                .put(chunked_key, Bytes::from_static(b"old-value"))
                .await?;

            let chunked_payload =
                vec![b'R'; CHUNK_UPLOAD_THRESHOLD_BYTES + (CHUNK_UPLOAD_THRESHOLD_BYTES / 4)];
            let expected_chunked_payload = chunked_payload.clone();
            let chunked_payload_len = chunked_payload.len() as u64;
            let blocking_client = client.clone();
            tokio::task::spawn_blocking(move || -> Result<()> {
                let mut reader = Cursor::new(chunked_payload);
                let report = blocking_client.put_large_aware_reader(
                    chunked_key,
                    &mut reader,
                    chunked_payload_len,
                )?;
                assert!(matches!(report.upload_mode, UploadMode::Chunked));
                Ok(())
            })
            .await
            .context("put_large_aware_reader task join failed")??;

            let entries = client.cache_entries().await;
            assert!(
                !entries.iter().any(|entry| entry.key == chunked_key),
                "put_large_aware_reader should invalidate cached entry for the key"
            );

            let refreshed = client.get_cached_or_fetch(chunked_key).await?;
            assert_eq!(refreshed, Bytes::from(expected_chunked_payload));

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut server).await;
        result
    }

    #[tokio::test]
    async fn berrykeep_client_upload_modes_and_reader_writer_paths_work() -> Result<()> {
        let bind = "127.0.0.1:19233";
        let (mut server, enrolled) = start_authenticated_test_client(
            bind,
            "berrykeep-client-upload-modes-server",
            "berrykeep-client-upload-modes-client",
        )
        .await?;

        let sdk = enrolled.build_client_async().await?;

        let result = async {
            let direct_report = sdk
                .put_large_aware("large-aware/direct", Bytes::from_static(b"small"))
                .await?;
            assert!(matches!(direct_report.upload_mode, UploadMode::Direct));
            assert_eq!(direct_report.chunk_size_bytes, None);
            assert_eq!(direct_report.chunk_count, None);

            let large_payload = vec![b'L'; CHUNK_UPLOAD_THRESHOLD_BYTES + 128];
            let large_report = sdk
                .put_large_aware("large-aware/chunked", Bytes::from(large_payload.clone()))
                .await?;
            assert!(matches!(large_report.upload_mode, UploadMode::Chunked));
            assert_eq!(
                large_report.chunk_size_bytes,
                Some(CHUNK_UPLOAD_THRESHOLD_BYTES)
            );
            assert!(large_report.chunk_count.unwrap_or(0) >= 2);
            let fetched_large = sdk.get("large-aware/chunked").await?;
            assert_eq!(fetched_large, Bytes::from(large_payload));

            let small_reader_sdk = sdk.clone();
            let small_reader_report = tokio::task::spawn_blocking(move || -> Result<_> {
                let payload = b"reader-direct";
                let mut reader = Cursor::new(payload.to_vec());
                small_reader_sdk.put_large_aware_reader(
                    "reader/direct",
                    &mut reader,
                    payload.len() as u64,
                )
            })
            .await
            .context("put_large_aware_reader task join failed")??;
            assert!(matches!(
                small_reader_report.upload_mode,
                UploadMode::Direct
            ));
            assert_eq!(
                sdk.get("reader/direct").await?,
                Bytes::from_static(b"reader-direct")
            );

            let chunked_reader_sdk = sdk.clone();
            tokio::task::spawn_blocking(move || -> Result<_> {
                let payload =
                    vec![b'C'; CHUNK_UPLOAD_THRESHOLD_BYTES + (CHUNK_UPLOAD_THRESHOLD_BYTES / 2)];
                let payload_len = payload.len() as u64;
                let mut reader = Cursor::new(payload);
                chunked_reader_sdk.put_large_aware_reader(
                    "reader/chunked",
                    &mut reader,
                    payload_len,
                )
            })
            .await
            .context("put_large_aware_reader task join failed")??;

            let writer_sdk = sdk.clone();
            let writer = tokio::task::spawn_blocking(move || -> Result<Vec<u8>> {
                let mut writer = Vec::new();
                writer_sdk.get_with_selector_writer("reader/chunked", None, None, &mut writer)?;
                Ok(writer)
            })
            .await
            .context("get_with_selector_writer task join failed")??;
            assert_eq!(
                writer,
                vec![b'C'; CHUNK_UPLOAD_THRESHOLD_BYTES + (CHUNK_UPLOAD_THRESHOLD_BYTES / 2)]
            );

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut server).await;
        result
    }

    #[tokio::test]
    async fn berrykeep_client_put_large_aware_covers_small_and_large_bytes_and_reader_uploads()
    -> Result<()> {
        let bind = "127.0.0.1:19237";
        let (mut server, enrolled) = start_authenticated_test_client(
            bind,
            "berrykeep-client-large-aware-server",
            "berrykeep-client-large-aware-client",
        )
        .await?;

        let sdk = enrolled.build_client_async().await?;

        let result = async {
            let small_bytes_payload = Bytes::from_static(b"bytes-small-upload");
            let small_bytes_report = sdk
                .put_large_aware("coverage/bytes-small", small_bytes_payload.clone())
                .await?;
            assert!(matches!(small_bytes_report.upload_mode, UploadMode::Direct));
            assert_eq!(
                small_bytes_report.meta.size_bytes,
                small_bytes_payload.len()
            );
            assert_eq!(sdk.get("coverage/bytes-small").await?, small_bytes_payload);

            let large_bytes_payload = vec![b'B'; CHUNK_UPLOAD_THRESHOLD_BYTES + 257];
            let large_bytes_report = sdk
                .put_large_aware(
                    "coverage/bytes-large",
                    Bytes::from(large_bytes_payload.clone()),
                )
                .await?;
            assert!(matches!(
                large_bytes_report.upload_mode,
                UploadMode::Chunked
            ));
            assert_eq!(
                large_bytes_report.chunk_size_bytes,
                Some(CHUNK_UPLOAD_THRESHOLD_BYTES)
            );
            assert_eq!(large_bytes_report.chunk_count, Some(2));
            assert_eq!(
                sdk.get("coverage/bytes-large").await?,
                Bytes::from(large_bytes_payload)
            );

            let small_reader_sdk = sdk.clone();
            let small_reader_payload = b"reader-small-upload".to_vec();
            let small_reader_expected = small_reader_payload.clone();
            let small_reader_report = tokio::task::spawn_blocking(move || -> Result<_> {
                let mut reader = Cursor::new(small_reader_payload.clone());
                small_reader_sdk.put_large_aware_reader(
                    "coverage/reader-small",
                    &mut reader,
                    small_reader_payload.len() as u64,
                )
            })
            .await
            .context("small put_large_aware_reader task join failed")??;
            assert!(matches!(
                small_reader_report.upload_mode,
                UploadMode::Direct
            ));
            assert_eq!(
                small_reader_report.meta.size_bytes,
                small_reader_expected.len()
            );
            assert_eq!(
                sdk.get("coverage/reader-small").await?,
                Bytes::from(small_reader_expected)
            );

            let large_reader_sdk = sdk.clone();
            let large_reader_payload =
                vec![b'R'; CHUNK_UPLOAD_THRESHOLD_BYTES + (CHUNK_UPLOAD_THRESHOLD_BYTES / 2)];
            let large_reader_expected = large_reader_payload.clone();
            let expected_chunk_count = large_reader_payload
                .len()
                .div_ceil(CHUNK_UPLOAD_THRESHOLD_BYTES);
            let large_reader_report = tokio::task::spawn_blocking(move || -> Result<_> {
                let mut reader = Cursor::new(large_reader_payload.clone());
                large_reader_sdk.put_large_aware_reader(
                    "coverage/reader-large",
                    &mut reader,
                    large_reader_payload.len() as u64,
                )
            })
            .await
            .context("large put_large_aware_reader task join failed")??;
            assert!(matches!(
                large_reader_report.upload_mode,
                UploadMode::Chunked
            ));
            assert_eq!(
                large_reader_report.chunk_size_bytes,
                Some(CHUNK_UPLOAD_THRESHOLD_BYTES)
            );
            assert_eq!(large_reader_report.chunk_count, Some(expected_chunk_count));
            assert_eq!(
                sdk.get("coverage/reader-large").await?,
                Bytes::from(large_reader_expected)
            );

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut server).await;
        result
    }

    #[tokio::test]
    async fn berrykeep_client_snapshot_store_index_and_snapshot_loading_work() -> Result<()> {
        let bind = "127.0.0.1:19234";
        let (mut server, enrolled) = start_authenticated_test_client(
            bind,
            "berrykeep-client-snapshots-server",
            "berrykeep-client-snapshots-client",
        )
        .await?;

        let sdk = enrolled.build_client_async().await?;

        let result = async {
            let versioned_key = "history/sdk";
            sdk.put(versioned_key, Bytes::from_static(b"sdk-v1"))
                .await?;
            let snapshot_id = latest_snapshot_id_for_client(&sdk).await?;
            sdk.put(versioned_key, Bytes::from_static(b"sdk-v2"))
                .await?;

            let latest = sdk.get_with_selector(versioned_key, None, None).await?;
            assert_eq!(latest, Bytes::from_static(b"sdk-v2"));

            let historical = sdk
                .get_with_selector(versioned_key, Some(&snapshot_id), None)
                .await?;
            assert_eq!(historical, Bytes::from_static(b"sdk-v1"));

            for key in ["docs/readme.txt", "docs/guide/intro.md", "docs/api/v1.json"] {
                sdk.put(key, Bytes::from_static(b"x")).await?;
            }

            let index = sdk.store_index(Some("docs"), 1, None).await?;
            assert!(index.entry_count >= 3);
            assert!(
                index
                    .entries
                    .iter()
                    .any(|entry| { entry.path == "docs/readme.txt" && entry.entry_type == "key" })
            );
            assert!(
                index
                    .entries
                    .iter()
                    .any(|entry| { entry.path == "docs/api/" && entry.entry_type == "prefix" })
            );
            assert!(
                index
                    .entries
                    .iter()
                    .any(|entry| { entry.path == "docs/guide/" && entry.entry_type == "prefix" })
            );

            let blocking_sdk = sdk.clone();
            let blocking_index = tokio::task::spawn_blocking(move || {
                blocking_sdk.store_index_blocking(Some("docs"), 1, None)
            })
            .await
            .context("store_index_blocking task join failed")??;
            assert_eq!(blocking_index.entries.len(), index.entries.len());

            let loaded_snapshot = sdk.load_snapshot_from_server(Some("docs"), 1, None).await?;
            assert!(loaded_snapshot.local.is_empty());
            let readme_index_entry = index
                .entries
                .iter()
                .find(|entry| entry.path == "docs/readme.txt" && entry.entry_type == "key")
                .context("docs/readme.txt entry missing from store index response")?;
            let expected_version = readme_index_entry
                .version
                .as_deref()
                .unwrap_or("server-head");
            let expected_content_hash = readme_index_entry
                .content_hash
                .as_deref()
                .map(ToString::to_string)
                .unwrap_or_else(|| "server-head:docs/readme.txt".to_string());
            assert!(loaded_snapshot.remote.iter().any(|entry| {
                entry.path == "docs/readme.txt"
                    && entry.version.as_deref() == Some(expected_version)
                    && entry.content_hash.as_deref() == Some(expected_content_hash.as_str())
            }));
            assert!(loaded_snapshot.remote.iter().any(|entry| {
                entry.path == "docs/api" && entry.version.is_none() && entry.content_hash.is_none()
            }));

            let blocking_sdk = sdk.clone();
            let blocking_snapshot = tokio::task::spawn_blocking(move || {
                blocking_sdk.load_snapshot_from_server_blocking(Some("docs"), 1, None)
            })
            .await
            .context("load_snapshot_from_server_blocking task join failed")??;
            assert_eq!(blocking_snapshot.remote.len(), loaded_snapshot.remote.len());

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut server).await;
        result
    }

    #[tokio::test]
    async fn berrykeep_client_missing_object_returns_errors() -> Result<()> {
        let bind = "127.0.0.1:19235";
        let (mut server, enrolled) = start_authenticated_test_client(
            bind,
            "berrykeep-client-missing-object-server",
            "berrykeep-client-missing-object-client",
        )
        .await?;

        let sdk = enrolled.build_client_async().await?;

        let result = async {
            assert!(sdk.get("missing-key").await.is_err());
            assert!(
                sdk.get_with_selector("missing-key", None, None)
                    .await
                    .is_err()
            );

            let missing_writer_sdk = sdk.clone();
            let writer_result = tokio::task::spawn_blocking(move || {
                let mut writer = Vec::new();
                missing_writer_sdk.get_with_selector_writer("missing-key", None, None, &mut writer)
            })
            .await
            .context("missing-key writer task join failed")?;
            assert!(writer_result.is_err());

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut server).await;
        result
    }

    #[tokio::test]
    async fn content_addressed_client_cache_persists_and_reuses_local_content() -> Result<()> {
        let bind = "127.0.0.1:19236";
        let (mut server, enrolled) = start_authenticated_test_client(
            bind,
            "content-addressed-cache-server",
            "content-addressed-cache-client",
        )
        .await?;
        let cache_dir = fresh_data_dir("content-addressed-client-cache");

        let result = async {
            let client = ContentAddressedClientCache::with_client(
                enrolled.build_client_async().await?,
                &cache_dir,
            )?;
            let payload = Bytes::from(vec![b'Z'; CHUNK_UPLOAD_THRESHOLD_BYTES + 4096]);

            client.put("cached/a", payload.clone()).await?;
            client.copy_path("cached/a", "cached/b", false).await?;

            let entries = client.cache_entries().await?;
            assert_eq!(entries.len(), 2);
            assert!(entries.iter().any(|entry| entry.key == "cached/a"));
            assert!(entries.iter().any(|entry| entry.key == "cached/b"));

            let chunk_count_before_rename = count_files_recursively(&cache_dir.join("chunks"))?;

            client.rename_path("cached/b", "cached/c", false).await?;
            client.delete_path("cached/a").await?;

            let persisted_client = ContentAddressedClientCache::with_client(
                enrolled.build_client_async().await?,
                &cache_dir,
            )?;
            let cached = persisted_client.get_cached_or_fetch("cached/c").await?;
            assert_eq!(cached, payload);

            let entries = persisted_client.cache_entries().await?;
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].key, "cached/c");

            let chunk_count_after_restart = count_files_recursively(&cache_dir.join("chunks"))?;
            assert_eq!(chunk_count_after_restart, chunk_count_before_rename);

            persisted_client.remove_cached("cached/c").await?;
            assert!(persisted_client.remove_cached("cached/c").await.is_err());

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut server).await;
        result
    }

    #[tokio::test]
    async fn upload_sessions_survive_server_restart_and_complete() -> Result<()> {
        let bind = "127.0.0.1:19238";
        let server_data_dir = fresh_data_dir("upload-session-restart-server");
        let node_id = Uuid::new_v4().to_string();
        let base_url = format!("http://{bind}");
        let http = reqwest::Client::new();

        let mut server = start_open_server_with_config(bind, &server_data_dir, &node_id, 1).await?;

        let payload = vec![b'U'; (CHUNK_UPLOAD_THRESHOLD_BYTES * 2) + 333];
        let start_response = http
            .post(format!("{base_url}/store/uploads/start"))
            .header("content-type", "application/json")
            .body(
                serde_json::to_vec(&json!({
                    "key": "resumable/upload.bin",
                    "total_size_bytes": payload.len(),
                }))
                .context("failed to encode upload session start request")?,
            )
            .send()
            .await?;
        assert_eq!(start_response.status(), reqwest::StatusCode::CREATED);
        let start_json = start_response
            .json::<serde_json::Value>()
            .await
            .context("failed to decode upload session start response")?;
        let upload_id = start_json
            .get("upload_id")
            .and_then(|value| value.as_str())
            .context("upload session start response missing upload_id")?
            .to_string();

        let first_chunk_response = http
            .put(format!("{base_url}/store/uploads/{upload_id}/chunk/0"))
            .body(payload[..CHUNK_UPLOAD_THRESHOLD_BYTES].to_vec())
            .send()
            .await?;
        assert_eq!(first_chunk_response.status(), reqwest::StatusCode::OK);

        stop_server(&mut server).await;
        server = start_open_server_with_config(bind, &server_data_dir, &node_id, 1).await?;

        let session_after_restart = http
            .get(format!("{base_url}/store/uploads/{upload_id}"))
            .send()
            .await?;
        assert_eq!(session_after_restart.status(), reqwest::StatusCode::OK);
        let session_json = session_after_restart
            .json::<serde_json::Value>()
            .await
            .context("failed to decode upload session after restart")?;
        assert_eq!(
            session_json
                .get("received_indexes")
                .and_then(|value| value.as_array())
                .cloned()
                .unwrap_or_default(),
            vec![serde_json::Value::from(0_u64)]
        );

        for (index, chunk) in payload
            .chunks(CHUNK_UPLOAD_THRESHOLD_BYTES)
            .enumerate()
            .skip(1)
        {
            let response = http
                .put(format!(
                    "{base_url}/store/uploads/{upload_id}/chunk/{index}"
                ))
                .body(chunk.to_vec())
                .send()
                .await?;
            assert_eq!(response.status(), reqwest::StatusCode::OK);
        }

        let complete_response = http
            .post(format!("{base_url}/store/uploads/{upload_id}/complete"))
            .send()
            .await?;
        assert_eq!(complete_response.status(), reqwest::StatusCode::OK);

        let sdk = BerryKeepClient::from_direct_base_url(&base_url);
        let fetched = sdk.get("resumable/upload.bin").await?;
        assert_eq!(fetched, Bytes::from(payload));

        stop_server(&mut server).await;
        Ok(())
    }

    #[tokio::test]
    async fn upload_session_start_with_chunk_refs_only_requires_missing_chunks() -> Result<()> {
        let bind = "127.0.0.1:19239";
        let (mut server, enrolled) = start_authenticated_test_client(
            bind,
            "upload-session-missing-chunks-server",
            "upload-session-missing-chunks-client",
        )
        .await?;
        let sdk = enrolled.build_client_async().await?;

        let first_chunk = vec![b'R'; CHUNK_UPLOAD_THRESHOLD_BYTES];
        let seed_tail = vec![b'S'; 123];
        let mut seed_payload = first_chunk.clone();
        seed_payload.extend(seed_tail);
        sdk.put_large_aware("seed/existing.bin", Bytes::from(seed_payload))
            .await?;

        let missing_tail = vec![b'T'; 257];
        let mut target_payload = first_chunk.clone();
        target_payload.extend(missing_tail.clone());
        let chunk_refs = target_payload
            .chunks(CHUNK_UPLOAD_THRESHOLD_BYTES)
            .map(|chunk| UploadSessionChunkRef {
                hash: blake3::hash(chunk).to_hex().to_string(),
                size_bytes: chunk.len(),
            })
            .collect::<Vec<_>>();

        let session = sdk
            .begin_upload_session_with_chunk_refs(
                "uploads/reused-first-chunk.bin",
                target_payload.len() as u64,
                chunk_refs,
            )
            .await?;
        assert_eq!(session.received_indexes, vec![0]);
        assert_eq!(session.chunk_count, 2);

        let chunk_status = sdk
            .upload_session_chunk_bytes(&session.upload_id, 1, missing_tail)
            .await?;
        assert_eq!(chunk_status.received_index, 1);

        let completed = sdk.finalize_upload_session(&session.upload_id).await?;
        assert_eq!(completed.total_size_bytes, target_payload.len() as u64);

        let fetched = sdk.get("uploads/reused-first-chunk.bin").await?;
        assert_eq!(fetched, Bytes::from(target_payload));

        stop_server(&mut server).await;
        Ok(())
    }

    #[tokio::test]
    async fn berrykeep_client_resumable_file_helpers_roundtrip_large_files() -> Result<()> {
        let bind = "127.0.0.1:19253";
        let (mut server, enrolled) = start_authenticated_test_client(
            bind,
            "resumable-file-helpers-server",
            "resumable-file-helpers-client",
        )
        .await?;
        let working_dir = fresh_data_dir("resumable-file-helpers-work");
        fs::create_dir_all(&working_dir)?;

        let sdk = enrolled.build_client_async().await?;
        let upload_source = working_dir.join("source.bin");
        let upload_state = working_dir.join("upload.state.json");
        let download_target = working_dir.join("downloaded.bin");
        let download_temp = working_dir.join("downloaded.part");
        let download_state = working_dir.join("download.state.json");
        let payload = vec![b'F'; (CHUNK_UPLOAD_THRESHOLD_BYTES * 2) + 517];
        fs::write(&upload_source, &payload)?;

        let upload_client = sdk.clone();
        let upload_source_clone = upload_source.clone();
        let upload_state_clone = upload_state.clone();
        let upload_report = tokio::task::spawn_blocking(move || {
            upload_client.put_file_resumable(
                "resumable/file.bin",
                &upload_source_clone,
                &upload_state_clone,
            )
        })
        .await
        .context("resumable file upload task join failed")??;
        assert!(matches!(upload_report.upload_mode, UploadMode::Chunked));
        assert!(!upload_state.exists());

        let head = sdk.head_object("resumable/file.bin", None, None).await?;
        let etag = head
            .etag
            .context("missing etag on resumable download head response")?;

        fs::write(&download_temp, &payload[..CHUNK_UPLOAD_THRESHOLD_BYTES])?;
        fs::write(
            &download_state,
            serde_json::to_vec_pretty(&json!({
                "key": "resumable/file.bin",
                "snapshot": null,
                "version": null,
                "expected_size_bytes": payload.len(),
                "etag": etag,
            }))?,
        )?;

        let download_client = sdk.clone();
        let download_target_clone = download_target.clone();
        let download_temp_clone = download_temp.clone();
        let download_state_clone = download_state.clone();
        tokio::task::spawn_blocking(move || {
            download_client.download_file_resumable(
                "resumable/file.bin",
                None,
                None,
                &download_target_clone,
                &download_temp_clone,
                &download_state_clone,
            )
        })
        .await
        .context("resumable file download task join failed")??;

        assert_eq!(fs::read(&download_target)?, payload);
        assert!(!download_temp.exists());
        assert!(!download_state.exists());

        stop_server(&mut server).await;
        Ok(())
    }

    #[tokio::test]
    async fn resumable_upload_resumes_over_relay_after_direct_path_change_for_same_node()
    -> Result<()> {
        let rendezvous_bind = "127.0.0.1:19247";
        let bind = "127.0.0.1:19248";
        let cluster_id = "11111111-1111-7111-8111-111111111147";
        let node_id = "00000000-0000-0000-0000-000000000947";
        let client_dir = fresh_data_dir("resumable-direct-to-relay-client");
        let server_data_dir = fresh_data_dir("resumable-direct-to-relay-server");
        let working_dir = fresh_data_dir("resumable-direct-to-relay-work");
        fs::create_dir_all(&client_dir)?;
        fs::create_dir_all(&working_dir)?;

        let rendezvous_url = format!("http://{rendezvous_bind}");
        let base_url = format!("http://{bind}");
        let node_env = [
            ("BERRYKEEP_CLUSTER_ID", cluster_id),
            ("BERRYKEEP_RENDEZVOUS_URLS", rendezvous_url.as_str()),
            ("BERRYKEEP_RELAY_MODE", "fallback"),
            ("BERRYKEEP_PUBLIC_PEER_API_ENABLED", "true"),
            ("BERRYKEEP_REPLICATION_AUDIT_INTERVAL_SECS", "2"),
            ("BERRYKEEP_REPLICA_VIEW_SYNC_INTERVAL_SECS", "2"),
            ("BERRYKEEP_STARTUP_REPAIR_DELAY_SECS", "1"),
            ("BERRYKEEP_ADMIN_TOKEN", TEST_ADMIN_TOKEN),
            ("BERRYKEEP_REQUIRE_CLIENT_AUTH", "true"),
        ];

        let mut rendezvous = start_rendezvous_service(rendezvous_bind).await?;
        let mut server =
            start_open_server_with_env(bind, &server_data_dir, node_id, 1, &node_env).await?;
        let http = reqwest::Client::new();

        let result = async {
            wait_for_rendezvous_registered_endpoints(&rendezvous_url, 1, 120).await?;

            let enrolled = issue_bootstrap_bundle_and_enroll_client(
                &http,
                &base_url,
                TEST_ADMIN_TOKEN,
                &client_dir,
                "relay-resume.bootstrap.json",
                Some("relay-resume"),
                Some(3600),
            )
            .await?;

            let public_api_node_ids = enrolled
                .bootstrap
                .direct_endpoints
                .iter()
                .filter(|endpoint| endpoint.usage == Some(BootstrapEndpointUse::PublicApi))
                .filter_map(|endpoint| endpoint.node_id.map(|node_id| node_id.to_string()))
                .collect::<Vec<_>>();
            assert_eq!(public_api_node_ids, vec![node_id.to_string()]);

            let source_path = working_dir.join("source.bin");
            let state_path = working_dir.join("upload.state.json");
            let key = "resumable/direct-to-relay.bin";
            let payload = vec![b'R'; (CHUNK_UPLOAD_THRESHOLD_BYTES * 2) + 257];
            fs::write(&source_path, &payload)?;

            stop_server(&mut rendezvous).await;

            let direct_client = enrolled.build_client_async().await?;
            let session = direct_client
                .begin_upload_session(key, payload.len() as u64)
                .await?;
            assert!(!session.completed);
            assert!(session.received_indexes.is_empty());
            assert!(session.chunk_count >= 2);

            let first_chunk_len = session.chunk_size_bytes.min(payload.len());
            let first_chunk = payload[..first_chunk_len].to_vec();
            let first_chunk_status = direct_client
                .upload_session_chunk_bytes(&session.upload_id, 0, first_chunk)
                .await?;
            assert!(first_chunk_status.stored);
            assert_eq!(first_chunk_status.received_index, 0);

            let source_metadata = fs::metadata(&source_path).with_context(|| {
                format!("failed to inspect upload source {}", source_path.display())
            })?;
            let source_modified_unix_ms = source_metadata
                .modified()
                .context("failed to read upload source modified time")?
                .duration_since(UNIX_EPOCH)
                .context("upload source modified time predates unix epoch")?
                .as_millis();

            fs::write(
                &state_path,
                serde_json::to_vec_pretty(&json!({
                    "upload_id": session.upload_id,
                    "key": key,
                    "source_size_bytes": payload.len(),
                    "source_modified_unix_ms": source_modified_unix_ms,
                    "chunk_size_bytes": session.chunk_size_bytes,
                    "target_node_id": node_id,
                    "preferred_request_base_url": base_url,
                }))?,
            )?;

            rendezvous = start_rendezvous_service(rendezvous_bind).await?;
            wait_for_rendezvous_registered_endpoints(&rendezvous_url, 1, 120).await?;

            let mut relay_resume_bootstrap = enrolled.bootstrap.clone();
            for endpoint in &mut relay_resume_bootstrap.direct_endpoints {
                if endpoint.usage == Some(BootstrapEndpointUse::PublicApi) {
                    endpoint.url = "http://127.0.0.1:9".to_string();
                }
            }

            let resume_client = {
                let bootstrap = relay_resume_bootstrap;
                let identity = enrolled.identity.clone();
                tokio::task::spawn_blocking(move || bootstrap.build_client_with_identity(&identity))
                    .await
                    .context("relay resume client construction task panicked")??
            };
            assert!(resume_client.uses_relay_transport());

            let resume_client_for_upload = resume_client.clone();
            let source_path_for_upload = source_path.clone();
            let state_path_for_upload = state_path.clone();
            let upload_report = tokio::task::spawn_blocking(move || {
                resume_client_for_upload.put_file_resumable(
                    key,
                    &source_path_for_upload,
                    &state_path_for_upload,
                )
            })
            .await
            .context("relay resume upload task join failed")??;

            assert!(matches!(upload_report.upload_mode, UploadMode::Chunked));
            assert!(!state_path.exists());

            let fetched = direct_client.get(key).await?;
            assert_eq!(fetched, Bytes::from(payload));

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut rendezvous).await;
        stop_server(&mut server).await;
        let _ = fs::remove_dir_all(&client_dir);
        let _ = fs::remove_dir_all(&server_data_dir);
        let _ = fs::remove_dir_all(&working_dir);

        result
    }

    #[tokio::test]
    async fn relay_only_startup_probe_reports_expired_rendezvous_client_identity() -> Result<()> {
        let rendezvous_bind = "127.0.0.1:19250";
        let bind = "127.0.0.1:19251";
        let cluster_id = "11111111-1111-7111-8111-111111111150";
        let node_id = "00000000-0000-0000-0000-000000000950";
        let client_dir = fresh_data_dir("expired-rendezvous-identity-client");
        let server_data_dir = fresh_data_dir("expired-rendezvous-identity-server");
        fs::create_dir_all(&client_dir)?;

        let rendezvous_url = format!("http://{rendezvous_bind}");
        let base_url = format!("http://{bind}");
        let node_env = [
            ("BERRYKEEP_CLUSTER_ID", cluster_id),
            ("BERRYKEEP_RENDEZVOUS_URLS", rendezvous_url.as_str()),
            ("BERRYKEEP_RELAY_MODE", "fallback"),
            ("BERRYKEEP_PUBLIC_PEER_API_ENABLED", "true"),
            ("BERRYKEEP_REPLICATION_AUDIT_INTERVAL_SECS", "2"),
            ("BERRYKEEP_REPLICA_VIEW_SYNC_INTERVAL_SECS", "2"),
            ("BERRYKEEP_STARTUP_REPAIR_DELAY_SECS", "1"),
            ("BERRYKEEP_ADMIN_TOKEN", TEST_ADMIN_TOKEN),
            ("BERRYKEEP_REQUIRE_CLIENT_AUTH", "true"),
        ];

        let mut rendezvous = start_rendezvous_service(rendezvous_bind).await?;
        let mut server =
            start_open_server_with_env(bind, &server_data_dir, node_id, 1, &node_env).await?;
        let http = reqwest::Client::new();

        assert!(
            OffsetDateTime::now_utc().unix_timestamp()
                > KNOWN_EXPIRED_RENDEZVOUS_CLIENT_IDENTITY_NOT_AFTER_UNIX,
            "expired rendezvous identity fixture is no longer expired for the current test clock"
        );

        let result = async {
            wait_for_rendezvous_registered_endpoints(&rendezvous_url, 1, 120).await?;

            let enrolled = issue_bootstrap_bundle_and_enroll_client(
                &http,
                &base_url,
                TEST_ADMIN_TOKEN,
                &client_dir,
                "expired-rendezvous.bootstrap.json",
                Some("expired-rendezvous"),
                Some(3600),
            )
            .await?;

            let mut relay_only_bootstrap = enrolled.bootstrap.clone();
            relay_only_bootstrap.relay_mode = transport_sdk::RelayMode::Required;
            let mut extra_relay_target = relay_only_bootstrap
                .direct_endpoints
                .iter()
                .find(|endpoint| endpoint.usage == Some(BootstrapEndpointUse::PublicApi))
                .cloned()
                .context("expected bootstrap public endpoint for relay startup probe test")?;
            extra_relay_target.node_id = Some(Uuid::new_v4());
            relay_only_bootstrap.direct_endpoints.push(extra_relay_target);
            for endpoint in &mut relay_only_bootstrap.direct_endpoints {
                if endpoint.usage == Some(BootstrapEndpointUse::PublicApi) {
                    endpoint.url = "http://127.0.0.1:9".to_string();
                }
            }

            let mut expired_identity = enrolled.identity.clone();
            expired_identity.rendezvous_client_identity_pem =
                Some(KNOWN_EXPIRED_RENDEZVOUS_CLIENT_IDENTITY_PEM.to_string());

            let error = {
                let bootstrap = relay_only_bootstrap;
                let identity = expired_identity;
                tokio::task::spawn_blocking(move || match bootstrap.build_client_with_identity(&identity) {
                    Ok(_) => panic!(
                        "relay-only client with expired rendezvous identity should fail startup probing"
                    ),
                    Err(error) => error,
                })
                .await
                .context("expired relay client construction task panicked")?
            };

            let message = format!("{error:#}");
            assert!(
                message.contains("startup connection quality probe failed for all client transport targets"),
                "expected startup probe failure, got {message}"
            );
            assert!(
                message.contains("local rendezvous client identity is expired at"),
                "expected expired rendezvous identity diagnostic, got {message}"
            );

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut server).await;
        stop_server(&mut rendezvous).await;
        let _ = fs::remove_dir_all(&client_dir);
        let _ = fs::remove_dir_all(&server_data_dir);

        result
    }

    #[tokio::test]
    async fn berrykeep_client_staged_writer_download_roundtrip() -> Result<()> {
        let bind = "127.0.0.1:19240";
        let (mut server, enrolled) = start_authenticated_test_client(
            bind,
            "staged-writer-download-server",
            "staged-writer-download-client",
        )
        .await?;
        let working_dir = fresh_data_dir("staged-writer-download-work");
        fs::create_dir_all(&working_dir)?;

        let sdk = enrolled.build_client_async().await?;
        let payload = vec![b'S'; (CHUNK_UPLOAD_THRESHOLD_BYTES * 2) + 211];
        sdk.put_large_aware("staged-writer/file.bin", Bytes::from(payload.clone()))
            .await?;

        let staged_client = sdk.clone();
        let working_dir_clone = working_dir.clone();
        let downloaded = tokio::task::spawn_blocking(move || {
            let mut buffer = Vec::new();
            staged_client.download_to_writer_resumable_staged(
                "staged-writer/file.bin",
                None,
                None,
                &mut buffer,
                &working_dir_clone,
            )?;
            Ok::<Vec<u8>, anyhow::Error>(buffer)
        })
        .await
        .context("staged writer download task join failed")??;

        assert_eq!(downloaded, payload);

        stop_server(&mut server).await;
        Ok(())
    }

    #[tokio::test]
    async fn berrykeep_client_keeps_small_requests_responsive_during_large_download_end_to_end()
    -> Result<()> {
        let bind = "127.0.0.1:19241";
        let (mut server, enrolled) = start_authenticated_test_client(
            bind,
            "mixed-download-request-server",
            "mixed-download-request-client",
        )
        .await?;

        let sdk = enrolled.build_client_async().await?;
        let payload = vec![b'M'; CHUNK_UPLOAD_THRESHOLD_BYTES * 16];
        sdk.put_large_aware("mixed/large.bin", Bytes::from(payload.clone()))
            .await?;

        let download_sdk = sdk.clone();
        let download_handle = tokio::task::spawn_blocking(move || -> Result<Vec<u8>> {
            let mut writer = Vec::new();
            download_sdk.get_with_selector_writer("mixed/large.bin", None, None, &mut writer)?;
            Ok(writer)
        });

        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(
            !download_handle.is_finished(),
            "expected large streamed download to still be active"
        );

        let status = sdk.get_json_path("/cluster/status").await?;
        assert!(
            status
                .get("online_nodes")
                .and_then(|value| value.as_u64())
                .unwrap_or(0)
                >= 1,
            "expected cluster/status to report at least one online node: {status}"
        );

        let downloaded = download_handle
            .await
            .context("mixed download task join failed")??;
        assert_eq!(downloaded, payload);

        stop_server(&mut server).await;
        Ok(())
    }

    #[tokio::test]
    async fn berrykeep_client_latency_probe_reports_cold_connect_and_session_reuse_end_to_end()
    -> Result<()> {
        let bind = "127.0.0.1:19242";
        let (mut server, enrolled) =
            start_authenticated_test_client(bind, "latency-probe-server", "latency-probe-client")
                .await?;

        let sdk = enrolled.build_client_async().await?;
        let result = sdk
            .run_latency_probe(LatencyProbeConfig {
                sample_count: 4,
                warmup_count: 1,
                response_bytes: 512,
                server_delay_ms: 0,
                pause_between_samples_ms: 5,
            })
            .await?;

        assert_eq!(result.summary.success_count, 4);
        assert_eq!(result.summary.failure_count, 0);
        assert!(
            result.cold_connect_duration_ms.is_some(),
            "expected a cold-connect measurement on the first probe sample"
        );
        assert_eq!(result.transport_session_pool.connect_count, 1);
        assert!(
            result.transport_session_pool.reuse_count >= 1,
            "expected warm session reuse across probe samples"
        );

        stop_server(&mut server).await;
        Ok(())
    }

    #[tokio::test]
    async fn build_client_with_identity_renewing_migrates_legacy_rendezvous_cert_via_direct()
    -> Result<()> {
        let bind = "127.0.0.1:19252";
        let cluster_id = "11111111-1111-7111-8111-111111111152";
        let node_id = "00000000-0000-0000-0000-000000000952";
        let server_data_dir = fresh_data_dir("renew-rendezvous-identity-server");
        let client_dir = fresh_data_dir("renew-rendezvous-identity-client");
        fs::create_dir_all(&client_dir)?;

        let base_url = format!("http://{bind}");

        let node_env = [
            ("BERRYKEEP_CLUSTER_ID", cluster_id),
            ("BERRYKEEP_ADMIN_TOKEN", TEST_ADMIN_TOKEN),
            ("BERRYKEEP_REQUIRE_CLIENT_AUTH", "true"),
            ("BERRYKEEP_RENDEZVOUS_MTLS_REQUIRED", "true"),
        ];

        let mut server =
            start_open_server_with_env(bind, &server_data_dir, node_id, 1, &node_env).await?;
        let http = reqwest::Client::new();

        let result = async {
            let enrolled = issue_bootstrap_bundle_and_enroll_client(
                &http,
                &base_url,
                TEST_ADMIN_TOKEN,
                &client_dir,
                "renew-rendezvous.bootstrap.json",
                Some("renew-rendezvous"),
                Some(3600),
            )
            .await?;

            assert!(
                enrolled.identity.rendezvous_client_identity_pem.is_some(),
                "enrollment should issue a rendezvous client identity when BERRYKEEP_RENDEZVOUS_MTLS_REQUIRED=true"
            );

            let mut identity = enrolled.identity.clone();
            // This fixture predates cluster-scoped rendezvous authentication: it has the device
            // URI SAN but no cluster URI SAN. Current rendezvous servers reject it, so the
            // client must renew through the available direct target before relay/discovery use.
            let legacy_identity_pem = legacy_rendezvous_identity_without_cluster_san();
            identity.rendezvous_client_identity_pem = Some(legacy_identity_pem.clone());
            let cluster_id = cluster_id
                .parse()
                .expect("test cluster ID should parse");
            assert!(
                !rendezvous_client_identity_has_expected_cluster_uri_san(
                    legacy_identity_pem.as_bytes(),
                    cluster_id,
                )
                .expect("legacy rendezvous identity should parse"),
                "fixture must exercise the legacy missing-cluster-SAN migration"
            );
            assert!(
                !rendezvous_client_identity_needs_renewal_at(
                    legacy_identity_pem.as_bytes(),
                    OffsetDateTime::now_utc().unix_timestamp() as u64,
                ),
                "legacy fixture must be outside the time-based renewal window"
            );

            let bootstrap = enrolled.bootstrap.clone();
            let (result, renewed_identity) = tokio::task::spawn_blocking(move || {
                let result = bootstrap.build_client_with_identity_renewing(&mut identity);
                (result, identity)
            })
            .await
            .context("renewing client construction task panicked")?;

            result.context("build_client_with_identity_renewing should succeed")?;

            let new_pem = renewed_identity
                .rendezvous_client_identity_pem
                .as_deref()
                .context("rendezvous_client_identity_pem should be set after renewal")?;

            assert_ne!(
                new_pem,
                legacy_identity_pem,
                "identity should have been updated with a fresh certificate"
            );

            let now_unix = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0);

            assert!(
                !rendezvous_client_identity_is_expired_at(new_pem.as_bytes(), now_unix),
                "renewed cert should not be expired"
            );
            assert!(
                !rendezvous_client_identity_needs_renewal_at(new_pem.as_bytes(), now_unix),
                "renewed cert should not need immediate renewal"
            );
            assert!(
                rendezvous_client_identity_has_expected_cluster_uri_san(
                    new_pem.as_bytes(),
                    cluster_id,
                )
                .expect("renewed rendezvous identity should parse"),
                "renewed certificate must carry the bootstrap cluster URI SAN"
            );

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut server).await;
        let _ = fs::remove_dir_all(&client_dir);
        let _ = fs::remove_dir_all(&server_data_dir);

        result
    }

    #[tokio::test]
    async fn refresh_dynamic_targets_blocking_discovers_mesh_peers_and_reflexive_candidate()
    -> Result<()> {
        let rendezvous_bind_a = "127.0.0.1:19263";
        let rendezvous_bind_b = "127.0.0.1:19264";
        let bind = "127.0.0.1:19265";
        let node_id = "00000000-0000-0000-0000-000000000965";
        let rendezvous_url_a = format!("http://{rendezvous_bind_a}");
        let rendezvous_url_b = format!("http://{rendezvous_bind_b}");
        let base_url = format!("http://{bind}");
        let data_dir = fresh_data_dir("dynamic-refresh-discovery-node");
        let client_dir = fresh_data_dir("dynamic-refresh-discovery-client");
        fs::create_dir_all(&client_dir)?;

        let localhost_internal_url = localhost_internal_base_url_from_public_bind(bind)?;
        let expected_reflexive_endpoint =
            crate::framework::internal_base_url_from_public_bind(bind)?;
        let expected_reflexive_target = format!("{expected_reflexive_endpoint}/");
        let expected_localhost_target = format!("{localhost_internal_url}/");

        let rendezvous_a_env = [("BERRYKEEP_RENDEZVOUS_PEER_URLS", rendezvous_url_b.as_str())];
        let rendezvous_b_env = [("BERRYKEEP_RENDEZVOUS_PEER_URLS", rendezvous_url_a.as_str())];
        let node_env = [
            ("BERRYKEEP_RENDEZVOUS_URLS", rendezvous_url_a.as_str()),
            ("BERRYKEEP_RELAY_MODE", "fallback"),
            ("BERRYKEEP_INTERNAL_URL", localhost_internal_url.as_str()),
        ];

        let mut rendezvous_a =
            start_rendezvous_service_with_env(rendezvous_bind_a, &rendezvous_a_env).await?;
        let mut rendezvous_b =
            start_rendezvous_service_with_env(rendezvous_bind_b, &rendezvous_b_env).await?;
        let mut server =
            start_open_server_with_env(bind, &data_dir, node_id, 1, &node_env).await?;
        let http = reqwest::Client::new();

        let result = async {
            wait_for_rendezvous_registered_endpoints(&rendezvous_url_a, 1, 120).await?;
            wait_for_rendezvous_mesh_peer_connected(&rendezvous_url_a, &rendezvous_url_b, 120)
                .await?;
            wait_for_rendezvous_candidate_endpoint(
                &rendezvous_url_a,
                &expected_reflexive_endpoint,
                120,
            )
            .await?;

            let enrolled = issue_bootstrap_bundle_and_enroll_client(
                &http,
                &base_url,
                TEST_ADMIN_TOKEN,
                &client_dir,
                "dynamic-refresh.bootstrap.json",
                Some("dynamic-refresh"),
                Some(3600),
            )
            .await?;

            let bootstrap = enrolled.bootstrap.clone();
            let identity = enrolled.identity.clone();
            let targets = tokio::task::spawn_blocking(move || {
                bootstrap.refresh_dynamic_targets_blocking(Some(&identity))
            })
            .await
            .context("dynamic refresh task panicked")??;

            assert!(
                targets.iter().any(|target| {
                    target.server_base_url.as_deref() == Some(expected_localhost_target.as_str())
                }),
                "expected refreshed targets to include discovered localhost peer candidate: {targets:#?}"
            );
            assert!(
                targets.iter().any(|target| {
                    target.server_base_url.as_deref() == Some(expected_reflexive_target.as_str())
                }),
                "expected refreshed targets to include reflexive candidate: {targets:#?}"
            );

            let relay_targets = targets
                .iter()
                .filter(|target| target.path_kind == transport_sdk::TransportPathKind::RelayTunnel)
                .collect::<Vec<_>>();
            assert_eq!(relay_targets.len(), 2, "expected one relay target per rendezvous URL");
            let mut relay_rendezvous_urls = relay_targets
                .iter()
                .map(|target| target.rendezvous_urls.clone())
                .collect::<Vec<_>>();
            relay_rendezvous_urls.sort();
            assert_eq!(
                relay_rendezvous_urls,
                vec![
                    vec![format!("{rendezvous_url_a}/")],
                    vec![format!("{rendezvous_url_b}/")],
                ]
            );

            let refreshed_client =
                build_http_client_with_identity_from_planned_targets(&targets, &enrolled.identity)?;
            refreshed_client.store_index(None, 1, None).await?;

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut rendezvous_a).await;
        stop_server(&mut rendezvous_b).await;
        stop_server(&mut server).await;
        let _ = fs::remove_dir_all(&data_dir);
        let _ = fs::remove_dir_all(&client_dir);

        result
    }

    #[tokio::test]
    async fn client_bounds_direct_outage_attempts_and_reprobes_after_server_recovery() -> Result<()> {
        let primary_bind = "127.0.0.1:19270";
        let fallback_bind = "127.0.0.1:19271";
        let primary_url = format!("http://{primary_bind}");
        let fallback_url = format!("http://{fallback_bind}");
        let primary_data_dir = fresh_data_dir("bounded-direct-outage-primary");
        let fallback_data_dir = fresh_data_dir("bounded-direct-outage-fallback");
        let primary_node_id = "00000000-0000-0000-0000-000000000970";
        let fallback_node_id = "00000000-0000-0000-0000-000000000971";
        let cluster_id = Uuid::new_v4();

        let mut primary = start_open_server_with_config(
            primary_bind,
            &primary_data_dir,
            primary_node_id,
            1,
        )
        .await?;
        let direct_target = |server_base_url: String| PlannedConnectionBootstrapTarget {
            cluster_id,
            rendezvous_urls: Vec::new(),
            rendezvous_mtls_required: false,
            relay_mode: transport_sdk::RelayMode::Disabled,
            path_kind: transport_sdk::TransportPathKind::DirectHttps,
            direct_candidate: None,
            server_base_url: Some(server_base_url),
            target_node_id: None,
            target_node_hostname: None,
            node_connection_priority: 0,
            server_ca_pem: None,
            cluster_ca_pem: None,
            rendezvous_ca_pem: None,
            pairing_token: None,
            device_label: None,
            device_id: None,
        };
        // Keep the fallback cold until the foreground request actually needs it. Without this,
        // the supervisor can race the outage setup by validating the just-started fallback after
        // the first primary request; a faster fallback would then be selected before the stopped
        // primary is attempted. That makes the outage phase depend on local scheduling rather
        // than exercising its circuit breaker.
        let client = build_http_client_from_planned_targets(&[
            direct_target(primary_url.clone()),
            direct_target(fallback_url.clone()),
        ])?
        .with_route_maintenance_policy(ClientRouteMaintenancePolicy {
            desired_validated_backups: 0,
            ..ClientRouteMaintenancePolicy::default()
        });
        // Start the fallback only after the builder's startup measurement. This keeps the primary
        // deterministically first for the initial foreground request, independent of localhost
        // scheduling jitter.
        let mut fallback = start_open_server_with_config(
            fallback_bind,
            &fallback_data_dir,
            fallback_node_id,
            1,
        )
        .await?;

        let result = async {
            client.get_json_path("/cluster/status").await?;
            stop_server(&mut primary).await;

            let fallback_status = client.get_json_path("/cluster/status").await?;
            assert!(
                fallback_status
                    .get("online_nodes")
                    .and_then(|value| value.as_u64())
                    .unwrap_or(0)
                    >= 1,
                "fallback route did not return cluster status: {fallback_status}"
            );

            // Wait out the first circuit window, then invoke the same due-maintenance entry point
            // the app scheduler uses. This produces exactly one background probe while the primary
            // remains unavailable, without relying on foreground traffic timing.
            tokio::time::sleep(Duration::from_secs(2)).await;
            client.refresh_due_connection_route_snapshot().await;

            let outage_diagnostics = client.connection_diagnostics();
            let primary_before_recovery = outage_diagnostics
                .endpoints
                .iter()
                .find(|endpoint| endpoint.request_base_url == primary_url)
                .context("primary route diagnostics are missing")?
                .clone();
            assert_eq!(
                primary_before_recovery.total_failures, 2,
                "expected exactly one foreground failure and one maintenance probe while the primary is down: {outage_diagnostics:#?}"
            );
            assert!(
                primary_before_recovery
                    .recent_attempts
                    .iter()
                    .any(|attempt| {
                        attempt.impact == ClientConnectionDiagnosticImpact::BackgroundMaintenance
                            && attempt.outcome == "failure"
                    }),
                "the unavailable primary route was not reprobed through bounded background maintenance"
            );

            let circuit_deadline = client
                .connection_route_snapshot()
                .endpoints
                .iter()
                .find(|endpoint| endpoint.locator.trim_end_matches('/') == primary_url)
                .and_then(|endpoint| endpoint.circuit_open_until_unix_ms)
                .context("failed maintenance probe should open the primary circuit")?;
            for _ in 0..10 {
                client.get_json_path("/cluster/status").await?;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }

            let outage_after_traffic = client.connection_diagnostics();
            let primary_after_traffic = outage_after_traffic
                .endpoints
                .iter()
                .find(|endpoint| endpoint.request_base_url == primary_url)
                .context("primary route diagnostics are missing after fallback traffic")?;
            // On a loaded runner, ten requests can outlast the circuit window.
            // A retry after that deadline is valid; only attempts admitted while
            // the observed circuit is still open violate the breaker contract.
            for attempt in primary_after_traffic
                .recent_attempts
                .iter()
                .skip(primary_before_recovery.recent_attempts.len())
            {
                assert!(
                    attempt.started_unix_ms >= circuit_deadline,
                    "fallback traffic retried the primary before its circuit deadline {circuit_deadline}: {attempt:#?}"
                );
            }

            primary = start_open_server_with_config(
                primary_bind,
                &primary_data_dir,
                primary_node_id,
                1,
            )
            .await?;

            // The default maintenance policy waits five seconds between probes. Waiting just past
            // that boundary proves recovery without turning this test into a long CI sleep.
            tokio::time::sleep(Duration::from_secs(6)).await;
            client.refresh_due_connection_route_snapshot().await;
            let recovered_diagnostics = client.connection_diagnostics();
            let recovered_primary = recovered_diagnostics
                .endpoints
                .iter()
                .find(|endpoint| endpoint.request_base_url == primary_url)
                .context("primary route is missing from the recovered diagnostics")?;
            assert_eq!(recovered_primary.consecutive_failures, 0);
            assert!(
                recovered_primary.total_successes > primary_before_recovery.total_successes,
                "primary route was not reprobed after its server recovered: {recovered_primary:#?}"
            );
            assert!(recovered_primary.last_error.is_none());

            client.get_json_path("/cluster/status").await?;
            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut primary).await;
        stop_server(&mut fallback).await;
        let _ = fs::remove_dir_all(&primary_data_dir);
        let _ = fs::remove_dir_all(&fallback_data_dir);

        result
    }

    #[tokio::test]
    async fn relay_only_client_bounds_maintenance_during_rendezvous_outage_and_recovers(
    ) -> Result<()> {
        let rendezvous_bind_a = "127.0.0.1:19272";
        let rendezvous_bind_b = "127.0.0.1:19274";
        let server_bind = "127.0.0.1:19273";
        let cluster_id = "11111111-1111-7111-8111-111111111172";
        let node_id = "00000000-0000-0000-0000-000000000972";
        let rendezvous_url_a = format!("http://{rendezvous_bind_a}");
        let rendezvous_url_b = format!("http://{rendezvous_bind_b}");
        let rendezvous_urls = format!("{rendezvous_url_a},{rendezvous_url_b}");
        let server_url = format!("http://{server_bind}");
        let client_dir = fresh_data_dir("bounded-relay-outage-client");
        let server_data_dir = fresh_data_dir("bounded-relay-outage-server");
        fs::create_dir_all(&client_dir)?;

        let node_env = [
            ("BERRYKEEP_CLUSTER_ID", cluster_id),
            ("BERRYKEEP_RENDEZVOUS_URLS", rendezvous_urls.as_str()),
            ("BERRYKEEP_RELAY_MODE", "fallback"),
            ("BERRYKEEP_PUBLIC_PEER_API_ENABLED", "true"),
            ("BERRYKEEP_ADMIN_TOKEN", TEST_ADMIN_TOKEN),
            ("BERRYKEEP_REQUIRE_CLIENT_AUTH", "true"),
        ];

        let mut rendezvous_a = start_rendezvous_service(rendezvous_bind_a).await?;
        let mut rendezvous_b = start_rendezvous_service(rendezvous_bind_b).await?;
        let mut server = start_open_server_with_env(
            server_bind,
            &server_data_dir,
            node_id,
            1,
            &node_env,
        )
        .await?;
        let http = reqwest::Client::new();

        let result = async {
            wait_for_rendezvous_registered_endpoints(&rendezvous_url_a, 1, 120).await?;
            wait_for_rendezvous_registered_endpoints(&rendezvous_url_b, 1, 120).await?;
            let enrolled = issue_bootstrap_bundle_and_enroll_client(
                &http,
                &server_url,
                TEST_ADMIN_TOKEN,
                &client_dir,
                "bounded-relay-outage.bootstrap.json",
                Some("bounded-relay-outage"),
                Some(3600),
            )
            .await?;

            let mut relay_only_bootstrap = enrolled.bootstrap.clone();
            relay_only_bootstrap.relay_mode = transport_sdk::RelayMode::Required;
            let relay_client = {
                let bootstrap = relay_only_bootstrap;
                let identity = enrolled.identity.clone();
                tokio::task::spawn_blocking(move || bootstrap.build_client_with_identity(&identity))
                    .await
                    .context("relay-only client construction task panicked")??
            }
            .with_route_maintenance_policy(ClientRouteMaintenancePolicy::mobile_background());
            assert!(relay_client.uses_relay_transport());
            relay_client.get_json_path("/cluster/status").await?;
            let relay_successes_before_outage = relay_client
                .connection_diagnostics()
                .endpoints
                .iter()
                .filter(|endpoint| endpoint.path_kind == "relay")
                .map(|endpoint| endpoint.total_successes)
                .sum::<u64>();
            assert_eq!(
                relay_client
                    .connection_diagnostics()
                    .endpoints
                    .iter()
                    .filter(|endpoint| endpoint.path_kind == "relay")
                    .count(),
                2,
                "expected one relay route per configured rendezvous service"
            );

            stop_server(&mut rendezvous_a).await;
            stop_server(&mut rendezvous_b).await;
            assert!(
                relay_client.get_json_path("/cluster/status").await.is_err(),
                "relay-only request unexpectedly succeeded while both rendezvous services were stopped"
            );

            let outage_failures = relay_client
                .connection_diagnostics()
                .endpoints
                .iter()
                .filter(|endpoint| endpoint.path_kind == "relay")
                .map(|endpoint| endpoint.total_failures)
                .sum::<u64>();
            assert!(
                outage_failures >= 1,
                "relay-only client did not record the rendezvous outage"
            );

            // Drive the same status-maintenance entry point used by an app scheduler. The mobile
            // policy permits one candidate per 15-minute batch, so an outage cannot fan out into
            // an unbounded sequence of rendezvous attempts.
            tokio::time::sleep(Duration::from_secs(2)).await;
            relay_client.refresh_due_connection_route_snapshot().await;
            let failures_after_maintenance = relay_client
                .connection_diagnostics()
                .endpoints
                .iter()
                .filter(|endpoint| endpoint.path_kind == "relay")
                .map(|endpoint| endpoint.total_failures)
                .sum::<u64>();
            assert!(
                failures_after_maintenance <= outage_failures + 1,
                "mobile maintenance probed more than one unavailable rendezvous relay: {failures_after_maintenance} failures after {outage_failures} outage failures"
            );
            relay_client.refresh_due_connection_route_snapshot().await;
            let failures_after_immediate_retry = relay_client
                .connection_diagnostics()
                .endpoints
                .iter()
                .filter(|endpoint| endpoint.path_kind == "relay")
                .map(|endpoint| endpoint.total_failures)
                .sum::<u64>();
            assert_eq!(
                failures_after_immediate_retry, failures_after_maintenance,
                "mobile maintenance retried unavailable rendezvous relays before its probe interval elapsed"
            );

            rendezvous_a = start_rendezvous_service(rendezvous_bind_a).await?;
            rendezvous_b = start_rendezvous_service(rendezvous_bind_b).await?;
            wait_for_rendezvous_registered_endpoints(&rendezvous_url_a, 1, 120).await?;
            wait_for_rendezvous_registered_endpoints(&rendezvous_url_b, 1, 120).await?;
            tokio::time::sleep(Duration::from_secs(2)).await;

            relay_client.get_json_path("/cluster/status").await?;
            let recovered_diagnostics = relay_client.connection_diagnostics();
            let recovered_relay_successes = recovered_diagnostics
                .endpoints
                .iter()
                .filter(|endpoint| endpoint.path_kind == "relay")
                .map(|endpoint| endpoint.total_successes)
                .sum::<u64>();
            assert!(
                recovered_relay_successes > relay_successes_before_outage,
                "the relay routes did not record a successful recovery: {recovered_diagnostics:#?}"
            );
            assert!(
                recovered_diagnostics.endpoints.iter().any(|endpoint| {
                    endpoint.path_kind == "relay"
                        && endpoint.consecutive_failures == 0
                        && endpoint.last_error.is_none()
                }),
                "no relay route cleared its failure state after rendezvous recovery: {recovered_diagnostics:#?}"
            );

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut rendezvous_a).await;
        stop_server(&mut rendezvous_b).await;
        stop_server(&mut server).await;
        let _ = fs::remove_dir_all(&client_dir);
        let _ = fs::remove_dir_all(&server_data_dir);

        result
    }
}
