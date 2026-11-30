#[cfg(test)]
mod tests {
    const CHUNK_UPLOAD_THRESHOLD_BYTES: usize = 1024 * 1024;
    const CHUNK_UPLOAD_SIZE_BYTES: usize = 1024 * 1024;

    use std::collections::HashSet;
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicU16, Ordering};
    use std::time::Duration;
    use std::time::Instant;
    use std::time::{SystemTime, UNIX_EPOCH};

    use crate::framework::*;
    use anyhow::{Context, Result, bail};
    use bytes::Bytes;
    use client_sdk::{ClientIdentityMaterial, BerryKeepClient, build_signed_request_headers};
    use rcgen::{
        CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer,
        KeyPair, SanType,
    };
    use reqwest::{Method, RequestBuilder, StatusCode, Url};
    use time::OffsetDateTime;
    use tokio::time::sleep;
    use transport_sdk::{BootstrapTlsMaterialMetadata, NodeEnrollmentPackage};
    use uuid::Uuid;

    #[derive(Clone)]
    struct AuthenticatedTestHttp {
        base_url: String,
        http: reqwest::Client,
        identity: ClientIdentityMaterial,
    }

    impl AuthenticatedTestHttp {
        fn new(base_url: String, identity: ClientIdentityMaterial) -> Self {
            Self {
                base_url,
                http: reqwest::Client::new(),
                identity,
            }
        }

        fn request(&self, method: Method, path_and_query: &str) -> Result<RequestBuilder> {
            let normalized = if path_and_query.starts_with('/') {
                path_and_query.to_string()
            } else {
                format!("/{path_and_query}")
            };
            let headers = build_signed_request_headers(
                &self.identity,
                method.as_str(),
                &normalized,
                unix_ts(),
                None,
            )?;
            let url = format!("{}{}", self.base_url.trim_end_matches('/'), normalized);
            Ok(headers.apply_to_reqwest(self.http.request(method, url)))
        }
    }

    async fn wait_for_authenticated_cluster_status(
        client: &AuthenticatedTestHttp,
        expected: StatusCode,
        label: &str,
        retries: usize,
    ) -> Result<()> {
        let mut last_status = None;
        let mut last_error = None;

        for _ in 0..retries {
            match client.request(Method::GET, "/cluster/status") {
                Ok(request) => match request.send().await {
                    Ok(response) => {
                        let status = response.status();
                        if status == expected {
                            return Ok(());
                        }
                        last_status = Some(status);
                        last_error = None;
                    }
                    Err(err) => {
                        last_error = Some(err.to_string());
                    }
                },
                Err(err) => {
                    last_error = Some(err.to_string());
                }
            }

            sleep(Duration::from_millis(100)).await;
        }

        bail!(
            "authenticated cluster status for {label} did not become {expected}; last_status={last_status:?}; last_error={last_error:?}"
        )
    }

    struct AuthenticatedClusterFixture {
        server: ChildGuard,
        data_dir: PathBuf,
        client_dir: PathBuf,
        sdk: BerryKeepClient,
        http: AuthenticatedTestHttp,
    }

    struct EnrolledHttpClient {
        client_dir: PathBuf,
        http: AuthenticatedTestHttp,
    }

    async fn start_authenticated_cluster_test_client(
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
            "cluster.bootstrap.json",
            Some(client_name),
            Some(3600),
        )
        .await?;
        Ok((server, enrolled))
    }

    async fn start_authenticated_cluster_fixture(
        bind: &str,
        server_name: &str,
        client_name: &str,
    ) -> Result<AuthenticatedClusterFixture> {
        start_authenticated_cluster_fixture_with_options(
            bind,
            server_name,
            client_name,
            Uuid::new_v4().to_string(),
            1,
            None,
            None,
            &[],
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn start_authenticated_cluster_fixture_with_options(
        bind: &str,
        server_name: &str,
        client_name: &str,
        node_id: String,
        replication_factor: usize,
        metadata_commit_mode: Option<&str>,
        heartbeat_timeout_secs: Option<u64>,
        extra_env: &[(&str, &str)],
    ) -> Result<AuthenticatedClusterFixture> {
        let data_dir = fresh_data_dir(server_name);
        let client_dir = fresh_data_dir(client_name);
        let server = start_authenticated_server_with_env_options(
            bind,
            &data_dir,
            &node_id,
            replication_factor,
            metadata_commit_mode,
            heartbeat_timeout_secs,
            extra_env,
        )
        .await?;
        let base_url = format!("http://{bind}");
        let http = reqwest::Client::new();
        let enrolled = issue_bootstrap_bundle_and_enroll_client(
            &http,
            &base_url,
            TEST_ADMIN_TOKEN,
            &client_dir,
            "cluster-http.bootstrap.json",
            Some(client_name),
            Some(3600),
        )
        .await?;
        let sdk = enrolled.build_client_async().await?;
        let http = AuthenticatedTestHttp::new(base_url, enrolled.identity.clone());
        Ok(AuthenticatedClusterFixture {
            server,
            data_dir,
            client_dir,
            sdk,
            http,
        })
    }

    fn unix_ts() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs()
    }

    static NEXT_CLUSTER_TEST_BIND_PORT: AtomicU16 = AtomicU16::new(20_000);

    fn find_available_bind_addr() -> Result<String> {
        const PUBLIC_PORT_START: u16 = 20_000;
        const PUBLIC_PORT_END_EXCLUSIVE: u16 = 45_000;
        const INTERNAL_PORT_OFFSET: u16 = 10_000;

        let candidate_count = usize::from(PUBLIC_PORT_END_EXCLUSIVE - PUBLIC_PORT_START);
        let start_port = NEXT_CLUSTER_TEST_BIND_PORT.fetch_add(1, Ordering::Relaxed);

        for offset in 0..candidate_count {
            let public_port = PUBLIC_PORT_START
                + ((start_port.wrapping_sub(PUBLIC_PORT_START) as usize + offset) % candidate_count)
                    as u16;
            let internal_port = public_port + INTERNAL_PORT_OFFSET;
            let public_addr = format!("127.0.0.1:{public_port}");
            let internal_addr = format!("127.0.0.1:{internal_port}");

            let Ok(public_listener) = std::net::TcpListener::bind(&public_addr) else {
                continue;
            };
            let Ok(internal_listener) = std::net::TcpListener::bind(&internal_addr) else {
                drop(public_listener);
                continue;
            };

            drop(internal_listener);
            drop(public_listener);
            return Ok(public_addr);
        }

        bail!("failed to allocate an available bind address")
    }

    fn sample_media_jpeg_bytes() -> Vec<u8> {
        let mut image = image::RgbImage::new(8, 6);
        for y in 0..6 {
            for x in 0..8 {
                let pixel = if x < 4 {
                    image::Rgb([24, 122, 205])
                } else {
                    image::Rgb([242, 173, 41])
                };
                image.put_pixel(x, y, pixel);
            }
        }

        let mut jpeg = Vec::new();
        let mut encoder = image::codecs::jpeg::JpegEncoder::new_with_quality(&mut jpeg, 92);
        encoder
            .encode_image(&image::DynamicImage::ImageRgb8(image))
            .expect("failed to encode sample jpeg");
        jpeg
    }

    fn sample_media_jpeg_with_gps_bytes() -> Vec<u8> {
        jpeg_with_exif_gps(
            sample_media_jpeg_bytes(),
            b'N',
            [(37, 1), (48, 1), (30, 1)],
            b'W',
            [(122, 1), (24, 1), (15, 1)],
        )
    }

    fn jpeg_with_exif_gps(
        jpeg: Vec<u8>,
        latitude_ref: u8,
        latitude: [(u32, u32); 3],
        longitude_ref: u8,
        longitude: [(u32, u32); 3],
    ) -> Vec<u8> {
        assert!(jpeg.starts_with(&[0xff, 0xd8]));

        let mut encoded = Vec::with_capacity(jpeg.len() + 160);
        encoded.extend_from_slice(&jpeg[..2]);
        encoded.extend_from_slice(&exif_gps_app1_segment(
            latitude_ref,
            latitude,
            longitude_ref,
            longitude,
        ));
        encoded.extend_from_slice(&jpeg[2..]);
        encoded
    }

    fn exif_gps_app1_segment(
        latitude_ref: u8,
        latitude: [(u32, u32); 3],
        longitude_ref: u8,
        longitude: [(u32, u32); 3],
    ) -> Vec<u8> {
        let gps_ifd_entry_count = 5u16;
        let gps_ifd_offset = 8u32 + 2 + 12 + 4;
        let gps_ifd_size = 2u32 + (u32::from(gps_ifd_entry_count) * 12) + 4;
        let latitude_offset = gps_ifd_offset + gps_ifd_size;
        let longitude_offset = latitude_offset + (3 * 8);

        let mut tiff = Vec::with_capacity(longitude_offset as usize + (3 * 8));
        tiff.extend_from_slice(b"MM");
        tiff.extend_from_slice(&42u16.to_be_bytes());
        tiff.extend_from_slice(&8u32.to_be_bytes());

        tiff.extend_from_slice(&1u16.to_be_bytes());
        append_ifd_entry(&mut tiff, 0x8825, 4, 1, gps_ifd_offset);
        tiff.extend_from_slice(&0u32.to_be_bytes());

        tiff.extend_from_slice(&gps_ifd_entry_count.to_be_bytes());
        append_ifd_inline_entry(&mut tiff, 0x0000, 1, 4, [2, 3, 0, 0]);
        append_ifd_inline_entry(&mut tiff, 0x0001, 2, 2, [latitude_ref, 0, 0, 0]);
        append_ifd_entry(&mut tiff, 0x0002, 5, 3, latitude_offset);
        append_ifd_inline_entry(&mut tiff, 0x0003, 2, 2, [longitude_ref, 0, 0, 0]);
        append_ifd_entry(&mut tiff, 0x0004, 5, 3, longitude_offset);
        tiff.extend_from_slice(&0u32.to_be_bytes());

        for (numerator, denominator) in latitude {
            tiff.extend_from_slice(&numerator.to_be_bytes());
            tiff.extend_from_slice(&denominator.to_be_bytes());
        }
        for (numerator, denominator) in longitude {
            tiff.extend_from_slice(&numerator.to_be_bytes());
            tiff.extend_from_slice(&denominator.to_be_bytes());
        }

        let mut payload = Vec::with_capacity(6 + tiff.len());
        payload.extend_from_slice(b"Exif\0\0");
        payload.extend_from_slice(&tiff);

        let mut segment = Vec::with_capacity(4 + payload.len());
        segment.extend_from_slice(&[0xff, 0xe1]);
        segment.extend_from_slice(&((payload.len() + 2) as u16).to_be_bytes());
        segment.extend_from_slice(&payload);
        segment
    }

    fn append_ifd_entry(
        buffer: &mut Vec<u8>,
        tag: u16,
        field_type: u16,
        count: u32,
        value_or_offset: u32,
    ) {
        buffer.extend_from_slice(&tag.to_be_bytes());
        buffer.extend_from_slice(&field_type.to_be_bytes());
        buffer.extend_from_slice(&count.to_be_bytes());
        buffer.extend_from_slice(&value_or_offset.to_be_bytes());
    }

    fn append_ifd_inline_entry(
        buffer: &mut Vec<u8>,
        tag: u16,
        field_type: u16,
        count: u32,
        inline_value: [u8; 4],
    ) {
        buffer.extend_from_slice(&tag.to_be_bytes());
        buffer.extend_from_slice(&field_type.to_be_bytes());
        buffer.extend_from_slice(&count.to_be_bytes());
        buffer.extend_from_slice(&inline_value);
    }

    async fn wait_for_store_index_entry<F>(
        client: &AuthenticatedTestHttp,
        prefix: &str,
        depth: usize,
        key: &str,
        attempts: usize,
        predicate: F,
    ) -> Result<serde_json::Value>
    where
        F: Fn(&serde_json::Value) -> bool,
    {
        let query_path = format!("/store/index?prefix={prefix}&depth={depth}");
        for _ in 0..attempts {
            let request = client
                .request(Method::GET, &query_path)
                .context("failed to build signed store index request")?;
            if let Ok(response) = request.send().await
                && let Ok(response) = response.error_for_status()
                && let Ok(index) = response.json::<serde_json::Value>().await
                && let Some(entries) = index.get("entries").and_then(|value| value.as_array())
                && let Some(entry) = entries
                    .iter()
                    .find(|entry| entry.get("path").and_then(|value| value.as_str()) == Some(key))
                && predicate(entry)
            {
                return Ok(entry.clone());
            }

            sleep(Duration::from_millis(100)).await;
        }

        bail!(
            "store index did not expose expected media metadata state for key={key} prefix={prefix}"
        )
    }

    async fn wait_for_public_store_index_entry<F>(
        client: &reqwest::Client,
        base_url: &str,
        key: &str,
        attempts: usize,
        predicate: F,
    ) -> Result<serde_json::Value>
    where
        F: Fn(&serde_json::Value) -> bool,
    {
        for _ in 0..attempts {
            if let Ok(response) = client
                .get(format!("{base_url}/store/index?prefix=&depth=4"))
                .send()
                .await
                && let Ok(response) = response.error_for_status()
                && let Ok(index) = response.json::<serde_json::Value>().await
                && let Some(entries) = index.get("entries").and_then(|value| value.as_array())
                && let Some(entry) = entries
                    .iter()
                    .find(|entry| entry.get("path").and_then(|value| value.as_str()) == Some(key))
                && predicate(entry)
            {
                return Ok(entry.clone());
            }

            sleep(Duration::from_millis(100)).await;
        }

        bail!("store index did not expose expected state for key={key} at {base_url}")
    }

    fn media_thumbnail_url(base_url: &str, key: &str) -> Result<Url> {
        let mut url =
            Url::parse(base_url).context("failed to parse base url for media thumbnail")?;
        url.set_path("/media/thumbnail");
        url.query_pairs_mut().append_pair("key", key);
        Ok(url)
    }

    async fn media_thumbnail_status(
        client: &reqwest::Client,
        base_url: &str,
        key: &str,
    ) -> Result<StatusCode> {
        let url = media_thumbnail_url(base_url, key)?;
        let response = client
            .get(url)
            .send()
            .await
            .context("failed requesting media thumbnail")?;
        Ok(response.status())
    }

    async fn wait_for_media_thumbnail_bytes(
        client: &reqwest::Client,
        base_url: &str,
        key: &str,
        attempts: usize,
    ) -> Result<Bytes> {
        let url = media_thumbnail_url(base_url, key)?;
        for _ in 0..attempts {
            if let Ok(response) = client.get(url.clone()).send().await
                && response.status() == StatusCode::OK
            {
                let body = response
                    .bytes()
                    .await
                    .context("failed reading media thumbnail response bytes")?;
                if !body.is_empty() {
                    return Ok(body);
                }
            }

            sleep(Duration::from_millis(100)).await;
        }

        bail!("media thumbnail did not become available for key={key} at {base_url}")
    }

    async fn enroll_authenticated_http_client(
        base_url: &str,
        client_name: &str,
    ) -> Result<EnrolledHttpClient> {
        let client_dir = fresh_data_dir(client_name);
        let http = reqwest::Client::new();
        let enrolled = issue_bootstrap_bundle_and_enroll_client(
            &http,
            base_url,
            TEST_ADMIN_TOKEN,
            &client_dir,
            "cluster-http.bootstrap.json",
            Some(client_name),
            Some(3600),
        )
        .await?;
        Ok(EnrolledHttpClient {
            client_dir,
            http: AuthenticatedTestHttp::new(base_url.to_string(), enrolled.identity),
        })
    }

    async fn wait_for_object_payload_authenticated(
        client: &AuthenticatedTestHttp,
        key: &str,
        expected: &str,
        attempts: usize,
    ) -> Result<()> {
        for _ in 0..attempts {
            let response = client
                .request(Method::GET, &format!("/store/{key}"))?
                .send()
                .await?;
            if response.status() == StatusCode::OK {
                let body = response.text().await?;
                if body == expected {
                    return Ok(());
                }
            }
            sleep(Duration::from_millis(100)).await;
        }

        bail!("timed out waiting for object '{key}' to match expected payload")
    }

    #[tokio::test]
    async fn cli_put_then_get_against_live_server() -> Result<()> {
        let bind = "127.0.0.1:19081";
        let (mut server, enrolled) = start_authenticated_cluster_test_client(
            bind,
            "cluster-cli-roundtrip-server",
            "cluster-cli-roundtrip-client",
        )
        .await?;
        let bootstrap_path = enrolled.bootstrap_path.to_string_lossy().to_string();

        run_cli(&[
            "--bootstrap-file",
            &bootstrap_path,
            "put",
            "cli-roundtrip",
            "hello-from-cli",
        ])
        .await?;

        let output =
            run_cli(&["--bootstrap-file", &bootstrap_path, "get", "cli-roundtrip"]).await?;
        assert!(output.contains("hello-from-cli"));

        stop_server(&mut server).await;
        Ok(())
    }

    async fn run_server_store_put_get_payload_case(
        bind: &str,
        data_dir_suffix: &str,
        payload_len: usize,
    ) -> Result<()> {
        let mut fixture = start_authenticated_cluster_fixture(
            bind,
            data_dir_suffix,
            &format!("{data_dir_suffix}-client"),
        )
        .await?;

        let result = async {
            let key = "large-payload.bin";

            let mut payload = vec![b'X'; payload_len];
            payload[0..6].copy_from_slice(b"BEGIN:");
            payload[payload_len - 4..payload_len].copy_from_slice(b":END");
            let payload = Bytes::from(payload);

            if payload_len > CHUNK_UPLOAD_THRESHOLD_BYTES {
                put_store_chunked(&fixture.http, key, &payload).await?;
            } else {
                fixture
                    .http
                    .request(Method::PUT, &format!("/store/{key}"))?
                    .body(payload.clone())
                    .send()
                    .await?
                    .error_for_status()?;
            }

            let fetched = fixture
                .http
                .request(Method::GET, &format!("/store/{key}"))?
                .send()
                .await?
                .error_for_status()?
                .bytes()
                .await?;

            assert_eq!(fetched.len(), payload.len());
            assert_eq!(fetched, payload);

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut fixture.server).await;
        let _ = fs::remove_dir_all(&fixture.data_dir);
        let _ = fs::remove_dir_all(&fixture.client_dir);
        result
    }

    async fn put_store_chunked(
        client: &AuthenticatedTestHttp,
        key: &str,
        payload: &[u8],
    ) -> Result<()> {
        let start_response: serde_json::Value = client
            .request(Method::POST, "/store/uploads/start")?
            .json(&serde_json::json!({
                "key": key,
                "total_size_bytes": payload.len(),
            }))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let upload_id = start_response
            .get("upload_id")
            .and_then(|value| value.as_str())
            .context("upload session start response missing upload_id")?;

        for (index, chunk) in payload.chunks(CHUNK_UPLOAD_SIZE_BYTES).enumerate() {
            client
                .request(
                    Method::PUT,
                    &format!("/store/uploads/{upload_id}/chunk/{index}"),
                )?
                .body(chunk.to_vec())
                .send()
                .await?
                .error_for_status()?;
        }

        client
            .request(
                Method::POST,
                &format!("/store/uploads/{upload_id}/complete"),
            )?
            .send()
            .await?
            .error_for_status()?;

        Ok(())
    }

    fn parse_session_cookie(response: &reqwest::Response) -> Result<String> {
        let raw = response
            .headers()
            .get(reqwest::header::SET_COOKIE)
            .and_then(|value| value.to_str().ok())
            .context("admin login response missing Set-Cookie header")?;
        raw.split(';')
            .next()
            .map(ToString::to_string)
            .context("failed to parse admin session cookie")
    }

    async fn setup_start_cluster(
        http: &reqwest::Client,
        bind: &str,
        admin_password: &str,
    ) -> Result<serde_json::Value> {
        http.post(format!("https://{bind}/setup/start-cluster"))
            .json(&serde_json::json!({
                "admin_password": admin_password,
                "public_origin": format!("https://{bind}"),
            }))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await
            .context("failed decoding setup start-cluster response")
    }

    async fn setup_generate_join_request(
        http: &reqwest::Client,
        bind: &str,
    ) -> Result<serde_json::Value> {
        http.post(format!("https://{bind}/setup/join/request"))
            .json(&serde_json::json!({
                "public_origin": format!("https://{bind}"),
            }))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await
            .context("failed decoding setup join request response")
    }

    async fn setup_import_node_enrollment(
        http: &reqwest::Client,
        bind: &str,
        admin_password: &str,
        package: &serde_json::Value,
    ) -> Result<serde_json::Value> {
        http.post(format!("https://{bind}/setup/join/import"))
            .json(&serde_json::json!({
                "admin_password": admin_password,
                "package_json": serde_json::to_string(package)?,
            }))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await
            .context("failed decoding setup join import response")
    }

    async fn wait_for_runtime_admin_surface(http: &reqwest::Client, bind: &str) -> Result<()> {
        for _ in 0..120 {
            if let Ok(response) = http
                .get(format!("https://{bind}/auth/admin/session"))
                .header(reqwest::header::CONNECTION, "close")
                .timeout(Duration::from_secs(2))
                .send()
                .await
                && response.status() == StatusCode::OK
            {
                return Ok(());
            }
            sleep(Duration::from_millis(250)).await;
        }
        bail!("runtime admin surface did not become ready on https://{bind}");
    }

    async fn admin_login_cookie(
        http: &reqwest::Client,
        bind: &str,
        admin_password: &str,
    ) -> Result<String> {
        let response = http
            .post(format!("https://{bind}/auth/admin/login"))
            .json(&serde_json::json!({
                "password": admin_password,
            }))
            .send()
            .await?
            .error_for_status()?;
        parse_session_cookie(&response)
    }

    async fn issue_node_enrollment_from_join_request_with_cookie(
        http: &reqwest::Client,
        bind: &str,
        session_cookie: &str,
        join_request: &serde_json::Value,
    ) -> Result<serde_json::Value> {
        issue_node_enrollment_from_join_request_with_cookie_and_tls_policy(
            http,
            bind,
            session_cookie,
            join_request,
            None,
            None,
        )
        .await
    }

    async fn issue_node_enrollment_from_join_request_with_cookie_and_tls_policy(
        http: &reqwest::Client,
        bind: &str,
        session_cookie: &str,
        join_request: &serde_json::Value,
        tls_validity_secs: Option<u64>,
        tls_renewal_window_secs: Option<u64>,
    ) -> Result<serde_json::Value> {
        http.post(format!(
            "https://{bind}/auth/node-join-requests/issue-enrollment"
        ))
        .header(reqwest::header::COOKIE, session_cookie)
        .json(&serde_json::json!({
            "join_request": join_request,
            "tls_validity_secs": tls_validity_secs,
            "tls_renewal_window_secs": tls_renewal_window_secs,
        }))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await
        .context("failed decoding node enrollment from join request response")
    }

    fn replace_runtime_internal_certificate_with_expired_one(
        enrollment_path: &Path,
        ca_cert_path: &Path,
        ca_key_path: &Path,
    ) -> Result<()> {
        let mut package = NodeEnrollmentPackage::from_path(enrollment_path)
            .context("failed loading runtime node enrollment package")?;
        let internal_material = package
            .internal_tls_material
            .as_mut()
            .context("runtime node enrollment package is missing internal TLS material")?;

        let ca_cert_pem = fs::read_to_string(ca_cert_path)
            .with_context(|| format!("failed reading {}", ca_cert_path.display()))?;
        let ca_key_pem = fs::read_to_string(ca_key_path)
            .with_context(|| format!("failed reading {}", ca_key_path.display()))?;

        let issuer_key = KeyPair::from_pem(&ca_key_pem).context("failed parsing cluster CA key")?;
        let issuer = Issuer::from_ca_cert_pem(&ca_cert_pem, issuer_key)
            .context("failed creating cluster CA issuer")?;

        let now = unix_ts();
        let not_before_unix = now.saturating_sub(7200);
        let not_after_unix = now.saturating_sub(3600);
        let issued_at_unix = now.saturating_sub(7100);
        let renew_after_unix = now.saturating_sub(3900);

        let mut params = CertificateParams::new(Vec::new())
            .context("failed creating expired internal TLS certificate params")?;
        params.distinguished_name = DistinguishedName::new();
        params.distinguished_name.push(
            DnType::CommonName,
            format!("berrykeep-node-{}", package.bootstrap.node_id),
        );
        params.is_ca = IsCa::NoCa;
        params.not_before = OffsetDateTime::from_unix_timestamp(not_before_unix as i64)
            .context("failed setting expired internal TLS not_before")?;
        params.not_after = OffsetDateTime::from_unix_timestamp(not_after_unix as i64)
            .context("failed setting expired internal TLS not_after")?;
        params.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ClientAuth,
            ExtendedKeyUsagePurpose::ServerAuth,
        ];
        params.subject_alt_names = vec![
            SanType::URI(
                format!("urn:berrykeep:node:{}", package.bootstrap.node_id)
                    .try_into()
                    .context("invalid expired internal TLS node URI SAN")?,
            ),
            SanType::URI(
                format!("urn:berrykeep:cluster:{}", package.bootstrap.cluster_id)
                    .try_into()
                    .context("invalid expired internal TLS cluster URI SAN")?,
            ),
        ];

        let key_pair = KeyPair::generate().context("failed generating expired internal TLS key")?;
        let cert = params
            .signed_by(&key_pair, &issuer)
            .context("failed signing expired internal TLS certificate")?;

        internal_material.ca_cert_pem = ca_cert_pem;
        internal_material.cert_pem = cert.pem();
        internal_material.key_pem = key_pair.serialize_pem();
        internal_material.metadata = BootstrapTlsMaterialMetadata {
            issued_at_unix,
            not_before_unix,
            not_after_unix,
            renew_after_unix,
            certificate_fingerprint: format!(
                "expired-internal-{}-{}",
                package.bootstrap.node_id, not_after_unix
            ),
        };

        package
            .write_to_path(enrollment_path)
            .context("failed writing expired runtime node enrollment package")
    }

    async fn issue_bootstrap_bundle_with_cookie(
        http: &reqwest::Client,
        bind: &str,
        session_cookie: &str,
        label: Option<&str>,
        expires_in_secs: Option<u64>,
    ) -> Result<client_sdk::ConnectionBootstrap> {
        http.post(format!("https://{bind}/auth/bootstrap-bundles/issue"))
            .header(reqwest::header::COOKIE, session_cookie)
            .json(&serde_json::json!({
                "label": label,
                "expires_in_secs": expires_in_secs,
            }))
            .send()
            .await?
            .error_for_status()?
            .json::<client_sdk::ConnectionBootstrap>()
            .await
            .context("failed decoding bootstrap bundle response")
    }

    async fn issue_bootstrap_claim_with_cookie(
        http: &reqwest::Client,
        bind: &str,
        session_cookie: &str,
        label: Option<&str>,
        expires_in_secs: Option<u64>,
        preferred_rendezvous_url: Option<&str>,
    ) -> Result<client_sdk::ClientBootstrapClaimIssueResponse> {
        http.post(format!("https://{bind}/auth/bootstrap-claims/issue"))
            .header(reqwest::header::COOKIE, session_cookie)
            .json(&serde_json::json!({
                "label": label,
                "expires_in_secs": expires_in_secs,
                "preferred_rendezvous_url": preferred_rendezvous_url,
            }))
            .send()
            .await?
            .error_for_status()?
            .json::<client_sdk::ClientBootstrapClaimIssueResponse>()
            .await
            .context("failed decoding bootstrap claim response")
    }

    async fn update_rendezvous_config_with_cookie(
        http: &reqwest::Client,
        bind: &str,
        session_cookie: &str,
        editable_urls: &[&str],
    ) -> Result<serde_json::Value> {
        http.put(format!("https://{bind}/auth/rendezvous-config"))
            .header(reqwest::header::COOKIE, session_cookie)
            .json(&serde_json::json!({
                "editable_urls": editable_urls,
            }))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await
            .context("failed decoding rendezvous config response")
    }

    async fn export_managed_control_plane_promotion_with_cookie(
        http: &reqwest::Client,
        bind: &str,
        session_cookie: &str,
        passphrase: &str,
        target_node_id: &str,
        public_url: &str,
    ) -> Result<serde_json::Value> {
        http.post(format!(
            "https://{bind}/auth/managed-control-plane/promotion/export"
        ))
        .header(reqwest::header::COOKIE, session_cookie)
        .json(&serde_json::json!({
            "passphrase": passphrase,
            "target_node_id": target_node_id,
            "public_url": public_url,
        }))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await
        .context("failed decoding managed control-plane promotion export response")
    }

    async fn import_managed_control_plane_promotion_with_cookie(
        http: &reqwest::Client,
        bind: &str,
        session_cookie: &str,
        passphrase: &str,
        package: &serde_json::Value,
        bind_addr: &str,
    ) -> Result<serde_json::Value> {
        http.post(format!(
            "https://{bind}/auth/managed-control-plane/promotion/import"
        ))
        .header(reqwest::header::COOKIE, session_cookie)
        .json(&serde_json::json!({
            "passphrase": passphrase,
            "package": package,
            "bind_addr": bind_addr,
        }))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await
        .context("failed decoding managed control-plane promotion import response")
    }

    #[tokio::test]
    async fn server_store_put_get_payload_small() -> Result<()> {
        run_server_store_put_get_payload_case("127.0.0.1:19123", "server-small-payload", 1024).await
    }

    #[tokio::test]
    async fn server_store_put_get_payload_large_over_5mb() -> Result<()> {
        run_server_store_put_get_payload_case(
            "127.0.0.1:19124",
            "server-large-payload",
            5 * 1024 * 1024 + 1024,
        )
        .await
    }

    #[tokio::test]
    async fn cli_web_interface_ping() -> Result<()> {
        let bind = "127.0.0.1:19082";
        let mut cli_web = start_cli_web(bind).await?;

        let ping_url = format!("http://{bind}/api/ping");
        let body = reqwest::get(&ping_url)
            .await
            .context("failed to call cli web ping endpoint")?
            .error_for_status()
            .context("cli web ping endpoint returned non-success status")?
            .text()
            .await
            .context("failed to read ping response body")?;

        assert!(body.contains("\"ok\":true"));
        assert!(body.contains("cli-client-web"));

        stop_server(&mut cli_web).await;
        Ok(())
    }

    #[tokio::test]
    async fn snapshot_time_travel_read_via_http() -> Result<()> {
        let bind = "127.0.0.1:19083";
        let mut fixture = start_authenticated_cluster_fixture(
            bind,
            "snapshot-time-travel",
            "snapshot-time-travel-client",
        )
        .await?;

        let result = async {
            fixture
                .http
                .request(Method::PUT, "/store/history-key")?
                .body("v1")
                .send()
                .await?
                .error_for_status()?;

            let first_snapshot_id = latest_snapshot_id_for_client(&fixture.sdk).await?;

            fixture
                .http
                .request(Method::PUT, "/store/history-key")?
                .body("v2")
                .send()
                .await?
                .error_for_status()?;

            let latest = fixture
                .http
                .request(Method::GET, "/store/history-key")?
                .send()
                .await?
                .error_for_status()?
                .text()
                .await?;
            assert_eq!(latest, "v2");

            let historical = fixture
                .http
                .request(
                    Method::GET,
                    &format!("/store/history-key?snapshot={first_snapshot_id}"),
                )?
                .send()
                .await?
                .error_for_status()?
                .text()
                .await?;
            assert_eq!(historical, "v1");

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut fixture.server).await;
        let _ = fs::remove_dir_all(&fixture.data_dir);
        let _ = fs::remove_dir_all(&fixture.client_dir);
        result
    }

    #[tokio::test]
    async fn store_index_lists_keys_by_prefix_and_depth() -> Result<()> {
        let bind = "127.0.0.1:19122";
        let mut fixture =
            start_authenticated_cluster_fixture(bind, "store-index", "store-index-client").await?;

        let result = async {
            for (key, payload) in [
                ("docs/guide/intro.md", "intro"),
                ("docs/guide/setup.md", "setup"),
                ("docs/api/v1.json", "api"),
            ] {
                let encoded = key.replace('/', "%2F");
                fixture
                    .http
                    .request(Method::PUT, &format!("/store/{encoded}"))?
                    .body(payload)
                    .send()
                    .await?
                    .error_for_status()?;
            }

            let index: serde_json::Value = fixture
                .http
                .request(Method::GET, "/store/index?prefix=docs&depth=1")?
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;

            let paths = index
                .get("entries")
                .and_then(|v| v.as_array())
                .map(|entries| {
                    entries
                        .iter()
                        .filter_map(|entry| entry.get("path").and_then(|v| v.as_str()))
                        .map(ToString::to_string)
                        .collect::<Vec<_>>()
                })
                .context("missing entries in store index response")?;

            assert!(paths.contains(&"docs/api/".to_string()));
            assert!(paths.contains(&"docs/guide/".to_string()));

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut fixture.server).await;
        let _ = fs::remove_dir_all(&fixture.data_dir);
        let _ = fs::remove_dir_all(&fixture.client_dir);
        result
    }

    #[tokio::test]
    async fn store_index_refreshes_media_gps_after_overwrite() -> Result<()> {
        let bind = "127.0.0.1:19154";
        let mut fixture = start_authenticated_cluster_fixture(
            bind,
            "store-index-media-gps-overwrite",
            "store-index-media-gps-overwrite-client",
        )
        .await?;

        let result = async {
            let key = "photos/gps-overwrite.jpg";
            let encoded = key.replace('/', "%2F");
            let initial_payload = sample_media_jpeg_bytes();
            let updated_payload = sample_media_jpeg_with_gps_bytes();

            assert_ne!(initial_payload, updated_payload);

            fixture
                .http
                .request(Method::PUT, &format!("/store/{encoded}"))?
                .header("content-type", "image/jpeg")
                .body(initial_payload.clone())
                .send()
                .await?
                .error_for_status()?;

            let initial_entry = wait_for_store_index_entry(
                &fixture.http,
                "photos",
                2,
                key,
                120,
                |entry| {
                    entry
                        .get("media")
                        .and_then(|media| media.get("status"))
                        .and_then(|status| status.as_str())
                        == Some("ready")
                },
            )
            .await?;
            let initial_content_hash = initial_entry
                .get("content_hash")
                .and_then(|value| value.as_str())
                .map(ToString::to_string)
                .context("initial store index entry missing content_hash")?;
            assert!(
                initial_entry["media"]["gps"].is_null(),
                "initial upload should not expose GPS metadata: {initial_entry:#}"
            );

            fixture
                .http
                .request(Method::PUT, &format!("/store/{encoded}"))?
                .header("content-type", "image/jpeg")
                .body(updated_payload.clone())
                .send()
                .await?
                .error_for_status()?;

            let overwritten_bytes = fixture
                .http
                .request(Method::GET, &format!("/store/{encoded}"))?
                .send()
                .await?
                .error_for_status()?
                .bytes()
                .await?;
            assert_eq!(overwritten_bytes.as_ref(), updated_payload.as_slice());

            let updated_entry = wait_for_store_index_entry(
                &fixture.http,
                "photos",
                2,
                key,
                120,
                |entry| {
                    let content_hash = entry.get("content_hash").and_then(|value| value.as_str());
                    let media_status = entry
                        .get("media")
                        .and_then(|media| media.get("status"))
                        .and_then(|status| status.as_str());
                    content_hash.is_some_and(|value| value != initial_content_hash)
                        && media_status == Some("ready")
                },
            )
            .await?;

            let gps = updated_entry
                .get("media")
                .and_then(|media| media.get("gps"))
                .and_then(|gps| gps.as_object())
                .context(format!(
                    "updated store index entry should expose GPS metadata after overwrite: {updated_entry:#}"
                ))?;
            let latitude = gps
                .get("latitude")
                .and_then(|value| value.as_f64())
                .context("updated GPS payload missing latitude")?;
            let longitude = gps
                .get("longitude")
                .and_then(|value| value.as_f64())
                .context("updated GPS payload missing longitude")?;

            assert!(
                (latitude - 37.808_333_333_333_33).abs() < 0.000_001,
                "unexpected latitude after overwrite: {latitude}"
            );
            assert!(
                (longitude - (-122.404_166_666_666_67)).abs() < 0.000_001,
                "unexpected longitude after overwrite: {longitude}"
            );

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut fixture.server).await;
        let _ = fs::remove_dir_all(&fixture.data_dir);
        let _ = fs::remove_dir_all(&fixture.client_dir);
        result
    }

    #[tokio::test]
    async fn corrupted_chunk_returns_conflict() -> Result<()> {
        let bind = "127.0.0.1:19084";
        let mut fixture = start_authenticated_cluster_fixture(
            bind,
            "corrupt-detection",
            "corrupt-detection-client",
        )
        .await?;

        let result = async {
            fixture
                .http
                .request(Method::PUT, "/store/corrupt-me")?
                .body("payload-for-corruption-check")
                .send()
                .await?
                .error_for_status()?;

            let chunk_file = first_chunk_file(fixture.data_dir.join("chunks"))?;
            let mut bytes = fs::read(&chunk_file)?;
            if bytes.is_empty() {
                bail!("chunk file unexpectedly empty: {}", chunk_file.display());
            }
            bytes[0] ^= 0xFF;
            fs::write(&chunk_file, bytes)?;

            let response = fixture
                .http
                .request(Method::GET, "/store/corrupt-me")?
                .send()
                .await?;
            assert_eq!(response.status(), StatusCode::CONFLICT);

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut fixture.server).await;
        let _ = fs::remove_dir_all(&fixture.data_dir);
        let _ = fs::remove_dir_all(&fixture.client_dir);
        result
    }

    #[tokio::test]
    async fn version_graph_and_confirm_flow() -> Result<()> {
        let bind = "127.0.0.1:19085";
        let mut fixture =
            start_authenticated_cluster_fixture(bind, "version-graph", "version-graph-client")
                .await?;

        let result = async {
            fixture
                .http
                .request(Method::PUT, "/store/versioned-key")?
                .body("v1")
                .send()
                .await?
                .error_for_status()?;

            let first_versions_payload = fixture
                .http
                .request(Method::GET, "/versions/versioned-key")?
                .send()
                .await?
                .error_for_status()?
                .text()
                .await?;
            let first_versions: serde_json::Value = serde_json::from_str(&first_versions_payload)?;

            let first_version_id = first_versions
                .get("versions")
                .and_then(|v| v.as_array())
                .and_then(|arr| arr.first())
                .and_then(|entry| entry.get("version_id"))
                .and_then(|v| v.as_str())
                .context("missing first version id")?
                .to_string();

            fixture
                .http
                .request(Method::PUT, "/store/versioned-key?state=provisional")?
                .body("v2")
                .send()
                .await?
                .error_for_status()?;

            let second_versions_payload = fixture
                .http
                .request(Method::GET, "/versions/versioned-key")?
                .send()
                .await?
                .error_for_status()?
                .text()
                .await?;
            let second_versions: serde_json::Value =
                serde_json::from_str(&second_versions_payload)?;

            let provisional_entry = second_versions
                .get("versions")
                .and_then(|v| v.as_array())
                .and_then(|arr| {
                    arr.iter().find(|entry| {
                        entry
                            .get("state")
                            .and_then(|s| s.as_str())
                            .map(|state| state == "provisional")
                            .unwrap_or(false)
                    })
                })
                .context("missing provisional version entry")?;

            let provisional_version_id = provisional_entry
                .get("version_id")
                .and_then(|v| v.as_str())
                .context("missing provisional version id")?
                .to_string();

            let v1_payload = fixture
                .http
                .request(
                    Method::GET,
                    &format!("/store/versioned-key?version={first_version_id}"),
                )?
                .send()
                .await?
                .error_for_status()?
                .text()
                .await?;
            assert_eq!(v1_payload, "v1");

            let confirm_response = fixture
                .http
                .request(
                    Method::POST,
                    &format!("/versions/versioned-key/confirm/{provisional_version_id}"),
                )?
                .send()
                .await?;
            assert_eq!(confirm_response.status(), StatusCode::NO_CONTENT);

            let third_versions_payload = fixture
                .http
                .request(Method::GET, "/versions/versioned-key")?
                .send()
                .await?
                .error_for_status()?
                .text()
                .await?;
            let third_versions: serde_json::Value = serde_json::from_str(&third_versions_payload)?;

            let confirmed_again = third_versions
                .get("versions")
                .and_then(|v| v.as_array())
                .and_then(|arr| {
                    arr.iter().find(|entry| {
                        entry
                            .get("version_id")
                            .and_then(|s| s.as_str())
                            .map(|id| id == provisional_version_id)
                            .unwrap_or(false)
                    })
                })
                .and_then(|entry| entry.get("state"))
                .and_then(|s| s.as_str())
                .context("missing confirmed state after confirm")?;
            assert_eq!(confirmed_again, "confirmed");

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut fixture.server).await;
        let _ = fs::remove_dir_all(&fixture.data_dir);
        let _ = fs::remove_dir_all(&fixture.client_dir);
        result
    }

    #[tokio::test]
    async fn read_modes_respect_preferred_and_confirmed_visibility() -> Result<()> {
        let bind = "127.0.0.1:19087";
        let mut fixture =
            start_authenticated_cluster_fixture(bind, "read-modes", "read-modes-client").await?;

        let result = async {
            fixture
                .http
                .request(Method::PUT, "/store/read-mode-key")?
                .body("confirmed-v1")
                .send()
                .await?
                .error_for_status()?;

            fixture
                .http
                .request(Method::PUT, "/store/read-mode-key?state=provisional")?
                .body("provisional-v2")
                .send()
                .await?
                .error_for_status()?;

            let versions_payload = fixture
                .http
                .request(Method::GET, "/versions/read-mode-key")?
                .send()
                .await?
                .error_for_status()?
                .text()
                .await?;
            let versions: serde_json::Value = serde_json::from_str(&versions_payload)?;

            let reason = versions
                .get("preferred_head_reason")
                .and_then(|v| v.as_str())
                .context("missing preferred_head_reason")?;
            assert_eq!(reason, "provisional_fallback_no_confirmed");

            let preferred_default = fixture
                .http
                .request(Method::GET, "/store/read-mode-key")?
                .send()
                .await?
                .error_for_status()?
                .text()
                .await?;
            assert_eq!(preferred_default, "provisional-v2");

            let preferred_explicit = fixture
                .http
                .request(Method::GET, "/store/read-mode-key?read_mode=preferred")?
                .send()
                .await?
                .error_for_status()?
                .text()
                .await?;
            assert_eq!(preferred_explicit, "provisional-v2");

            let provisional_allowed = fixture
                .http
                .request(
                    Method::GET,
                    "/store/read-mode-key?read_mode=provisional_allowed",
                )?
                .send()
                .await?
                .error_for_status()?
                .text()
                .await?;
            assert_eq!(provisional_allowed, "provisional-v2");

            let confirmed_only = fixture
                .http
                .request(Method::GET, "/store/read-mode-key?read_mode=confirmed_only")?
                .send()
                .await?;
            assert_eq!(confirmed_only.status(), StatusCode::NOT_FOUND);

            fixture
                .http
                .request(Method::PUT, "/store/confirmed-head-key?state=confirmed")?
                .body("confirmed-head")
                .send()
                .await?
                .error_for_status()?;

            let confirmed_head = fixture
                .http
                .request(
                    Method::GET,
                    "/store/confirmed-head-key?read_mode=confirmed_only",
                )?
                .send()
                .await?
                .error_for_status()?
                .text()
                .await?;
            assert_eq!(confirmed_head, "confirmed-head");

            fixture
                .http
                .request(Method::PUT, "/store/provisional-only-key?state=provisional")?
                .body("only-provisional")
                .send()
                .await?
                .error_for_status()?;

            let provisional_only_confirmed = fixture
                .http
                .request(
                    Method::GET,
                    "/store/provisional-only-key?read_mode=confirmed_only",
                )?
                .send()
                .await?;
            assert_eq!(provisional_only_confirmed.status(), StatusCode::NOT_FOUND);

            let bad_mode = fixture
                .http
                .request(Method::GET, "/store/read-mode-key?read_mode=unknown")?
                .send()
                .await?;
            assert_eq!(bad_mode.status(), StatusCode::BAD_REQUEST);

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut fixture.server).await;
        let _ = fs::remove_dir_all(&fixture.data_dir);
        let _ = fs::remove_dir_all(&fixture.client_dir);
        result
    }

    #[tokio::test]
    async fn commit_endpoint_enforces_quorum_mode() -> Result<()> {
        let bind = "127.0.0.1:19086";
        let mut fixture = start_authenticated_cluster_fixture_with_options(
            bind,
            "version-commit-quorum",
            "version-commit-quorum-client",
            "00000000-0000-0000-0000-0000000000a1".to_string(),
            3,
            Some("quorum"),
            Some(5),
            &[],
        )
        .await?;

        let internal_base_url = internal_base_url_from_public_bind(bind)?;
        let client = reqwest::Client::new();

        let result = async {
            register_node(
                &client,
                &fixture.http.base_url,
                "00000000-0000-0000-0000-0000000000b2",
                "http://127.0.0.1:29091",
                "dc-b",
                "rack-2",
            )
            .await?;
            register_node(
                &client,
                &fixture.http.base_url,
                "00000000-0000-0000-0000-0000000000c3",
                "http://127.0.0.1:29092",
                "dc-c",
                "rack-3",
            )
            .await?;

            fixture
                .http
                .request(Method::PUT, "/store/quorum-key?state=provisional")?
                .body("v1")
                .send()
                .await?
                .error_for_status()?;

            let versions_payload = fixture
                .http
                .request(Method::GET, "/versions/quorum-key")?
                .send()
                .await?
                .error_for_status()?
                .text()
                .await?;
            let versions: serde_json::Value = serde_json::from_str(&versions_payload)?;

            let provisional_version_id = versions
                .get("versions")
                .and_then(|v| v.as_array())
                .and_then(|arr| {
                    arr.iter().find(|entry| {
                        entry
                            .get("state")
                            .and_then(|s| s.as_str())
                            .map(|state| state == "provisional")
                            .unwrap_or(false)
                    })
                })
                .and_then(|entry| entry.get("version_id"))
                .and_then(|v| v.as_str())
                .context("missing provisional version id")?
                .to_string();

            // Observe quorum loss rather than assuming both synthetic peers expired
            // during a fixed sleep. Leave enough time for the authenticated commit
            // after the recovery heartbeat, including on instrumented CI runners.
            wait_for_online_nodes(&client, &fixture.http.base_url, 1, 160).await?;

            let rejected = fixture
                .http
                .request(
                    Method::POST,
                    &format!("/versions/quorum-key/commit/{provisional_version_id}"),
                )?
                .send()
                .await?;
            assert_eq!(rejected.status(), StatusCode::CONFLICT);

            let heartbeat_payload = serde_json::json!({
                "free_bytes": 700_000,
                "capacity_bytes": 1_000_000,
                "labels": {
                    "region": "local",
                    "dc": "dc-b",
                    "rack": "rack-2"
                }
            });

            let mtls_b = mtls_client_for_node_id("00000000-0000-0000-0000-0000000000b2")?;
            mtls_b
                .post(format!(
                    "{internal_base_url}/cluster/nodes/00000000-0000-0000-0000-0000000000b2/heartbeat"
                ))
                .json(&heartbeat_payload)
                .send()
                .await?
                .error_for_status()?;

            let accepted = fixture
                .http
                .request(
                    Method::POST,
                    &format!("/versions/quorum-key/commit/{provisional_version_id}"),
                )?
                .send()
                .await?;
            assert_eq!(accepted.status(), StatusCode::NO_CONTENT);

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut fixture.server).await;
        let _ = fs::remove_dir_all(&fixture.data_dir);
        let _ = fs::remove_dir_all(&fixture.client_dir);
        result
    }

    #[tokio::test]
    async fn autonomous_peer_heartbeat_keeps_peers_online() -> Result<()> {
        let bind_a = "127.0.0.1:19144";
        let bind_b = "127.0.0.1:19145";
        let node_id_a = "00000000-0000-0000-0000-0000000007c1";
        let node_id_b = "00000000-0000-0000-0000-0000000007d2";

        let data_a = fresh_data_dir("autonomous-heartbeat-a");
        let data_b = fresh_data_dir("autonomous-heartbeat-b");

        let heartbeat_env = [
            ("BERRYKEEP_AUTONOMOUS_HEARTBEAT_ENABLED", "true"),
            ("BERRYKEEP_AUTONOMOUS_HEARTBEAT_INTERVAL_SECS", "1"),
        ];

        let mut node_a = start_open_server_with_env_options(
            bind_a,
            &data_a,
            node_id_a,
            2,
            None,
            Some(2),
            &heartbeat_env,
        )
        .await?;

        let mut node_b = start_open_server_with_env_options(
            bind_b,
            &data_b,
            node_id_b,
            2,
            None,
            Some(2),
            &heartbeat_env,
        )
        .await?;

        let base_a = format!("http://{bind_a}");
        let base_b = format!("http://{bind_b}");
        let client = reqwest::Client::new();

        let result = async {
            register_node(&client, &base_a, node_id_b, &base_b, "dc-b", "rack-b").await?;
            register_node(&client, &base_b, node_id_a, &base_a, "dc-a", "rack-a").await?;

            wait_for_online_nodes(&client, &base_a, 2, 120).await?;
            wait_for_online_nodes(&client, &base_b, 2, 80).await?;

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut node_a).await;
        stop_server(&mut node_b).await;
        let _ = fs::remove_dir_all(&data_a);
        let _ = fs::remove_dir_all(&data_b);

        result
    }

    async fn wait_for_live_storage_stats(
        client: &reqwest::Client,
        base_a: &str,
        base_b: &str,
        node_id_a: &str,
        node_id_b: &str,
        retries: usize,
    ) -> Result<()> {
        for _ in 0..retries {
            let nodes_a = match client
                .get(format!("{base_a}/cluster/nodes"))
                .header("x-berrykeep-admin-token", TEST_ADMIN_TOKEN)
                .send()
                .await
            {
                Ok(response) => match response.error_for_status() {
                    Ok(ok) => match ok.json::<serde_json::Value>().await {
                        Ok(payload) => payload,
                        Err(_) => {
                            sleep(Duration::from_millis(100)).await;
                            continue;
                        }
                    },
                    Err(_) => {
                        sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                },
                Err(_) => {
                    sleep(Duration::from_millis(100)).await;
                    continue;
                }
            };

            let nodes_b = match client
                .get(format!("{base_b}/cluster/nodes"))
                .header("x-berrykeep-admin-token", TEST_ADMIN_TOKEN)
                .send()
                .await
            {
                Ok(response) => match response.error_for_status() {
                    Ok(ok) => match ok.json::<serde_json::Value>().await {
                        Ok(payload) => payload,
                        Err(_) => {
                            sleep(Duration::from_millis(100)).await;
                            continue;
                        }
                    },
                    Err(_) => {
                        sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                },
                Err(_) => {
                    sleep(Duration::from_millis(100)).await;
                    continue;
                }
            };

            let Some((a_local_capacity, a_local_free)) = node_storage_tuple(&nodes_a, node_id_a)
            else {
                sleep(Duration::from_millis(100)).await;
                continue;
            };
            let Some((a_remote_capacity, a_remote_free)) = node_storage_tuple(&nodes_a, node_id_b)
            else {
                sleep(Duration::from_millis(100)).await;
                continue;
            };
            let Some((b_local_capacity, b_local_free)) = node_storage_tuple(&nodes_b, node_id_b)
            else {
                sleep(Duration::from_millis(100)).await;
                continue;
            };
            let Some((b_remote_capacity, b_remote_free)) = node_storage_tuple(&nodes_b, node_id_a)
            else {
                sleep(Duration::from_millis(100)).await;
                continue;
            };

            let placeholder_capacity = 1_000_000;
            let placeholder_free = 800_000;
            let local_ready = a_local_capacity > 0
                && a_local_free > 0
                && b_local_capacity > 0
                && b_local_free > 0;
            let peer_ready = a_remote_capacity > 0
                && a_remote_free > 0
                && b_remote_capacity > 0
                && b_remote_free > 0
                && (a_remote_capacity != placeholder_capacity || a_remote_free != placeholder_free)
                && (b_remote_capacity != placeholder_capacity || b_remote_free != placeholder_free);

            if local_ready && peer_ready {
                return Ok(());
            }

            sleep(Duration::from_millis(100)).await;
        }

        bail!(
            "cluster nodes did not report live storage stats at {base_a}/cluster/nodes and {base_b}/cluster/nodes"
        );
    }

    fn node_storage_tuple(nodes: &serde_json::Value, node_id: &str) -> Option<(u64, u64)> {
        nodes.as_array().and_then(|entries| {
            entries.iter().find_map(|entry| {
                (entry.get("node_id").and_then(|value| value.as_str()) == Some(node_id)).then(
                    || {
                        (
                            entry
                                .get("capacity_bytes")
                                .and_then(|value| value.as_u64())
                                .unwrap_or(0),
                            entry
                                .get("free_bytes")
                                .and_then(|value| value.as_u64())
                                .unwrap_or(0),
                        )
                    },
                )
            })
        })
    }

    async fn wait_for_known_nodes(
        client: &reqwest::Client,
        base_url: &str,
        expected_nodes: usize,
        retries: usize,
    ) -> Result<()> {
        for _ in 0..retries {
            if let Ok(response) = client
                .get(format!("{base_url}/cluster/nodes"))
                .header("x-berrykeep-admin-token", TEST_ADMIN_TOKEN)
                .send()
                .await
                && let Ok(response) = response.error_for_status()
                && let Ok(nodes) = response.json::<serde_json::Value>().await
                && let Some(entries) = nodes.as_array()
                && entries.len() == expected_nodes
            {
                return Ok(());
            }
            sleep(Duration::from_millis(100)).await;
        }

        bail!("cluster did not converge to {expected_nodes} known nodes at {base_url}");
    }

    async fn wait_for_store_index_path_visible(
        client: &reqwest::Client,
        base_url: &str,
        key: &str,
        retries: usize,
    ) -> Result<()> {
        for _ in 0..retries {
            if let Ok(response) = client
                .get(format!("{base_url}/store/index?prefix=&depth=4"))
                .send()
                .await
                && let Ok(response) = response.error_for_status()
                && let Ok(index) = response.json::<serde_json::Value>().await
                && index
                    .get("entries")
                    .and_then(|entries| entries.as_array())
                    .is_some_and(|entries| {
                        entries.iter().any(|entry| {
                            entry.get("path").and_then(|value| value.as_str()) == Some(key)
                        })
                    })
            {
                return Ok(());
            }

            sleep(Duration::from_millis(100)).await;
        }

        bail!("store index did not expose key={key} at {base_url}");
    }

    async fn local_available_subjects(
        client: &reqwest::Client,
        base_url: &str,
    ) -> Result<HashSet<String>> {
        let payload = client
            .get(format!("{base_url}/cluster/availability/subjects/local"))
            .send()
            .await?
            .error_for_status()?
            .json::<serde_json::Value>()
            .await?;
        Ok(payload
            .get("subjects")
            .and_then(|subjects| subjects.as_array())
            .into_iter()
            .flatten()
            .filter_map(|value| value.as_str().map(ToString::to_string))
            .collect())
    }

    async fn wait_for_store_object_bytes(
        client: &reqwest::Client,
        base_url: &str,
        key: &str,
        expected: &[u8],
        retries: usize,
    ) -> Result<()> {
        for _ in 0..retries {
            if let Ok(response) = client.get(format!("{base_url}/store/{key}")).send().await
                && response.status() == StatusCode::OK
                && let Ok(body) = response.bytes().await
                && body.as_ref() == expected
            {
                return Ok(());
            }

            sleep(Duration::from_millis(100)).await;
        }

        bail!("store object {key} did not converge to expected payload at {base_url}");
    }

    async fn wait_for_local_available_subject(
        client: &reqwest::Client,
        base_url: &str,
        subject: &str,
        present: bool,
        retries: usize,
    ) -> Result<()> {
        for _ in 0..retries {
            let subjects = local_available_subjects(client, base_url).await?;
            if subjects.contains(subject) == present {
                return Ok(());
            }
            sleep(Duration::from_millis(100)).await;
        }

        let expected = if present { "present" } else { "absent" };
        bail!(
            "subject={subject} did not become {expected} in local availability view at {base_url}"
        );
    }

    #[tokio::test]
    async fn autonomous_peer_heartbeat_updates_live_storage_stats_for_all_listed_nodes()
    -> Result<()> {
        let bind_a = "127.0.0.1:19146";
        let bind_b = "127.0.0.1:19147";
        let node_id_a = "00000000-0000-0000-0000-0000000007e3";
        let node_id_b = "00000000-0000-0000-0000-0000000007f4";

        let data_a = fresh_data_dir("autonomous-storage-a");
        let data_b = fresh_data_dir("autonomous-storage-b");

        let heartbeat_env = [
            ("BERRYKEEP_AUTONOMOUS_HEARTBEAT_ENABLED", "true"),
            ("BERRYKEEP_AUTONOMOUS_HEARTBEAT_INTERVAL_SECS", "1"),
        ];

        let mut node_a = start_open_server_with_env_options(
            bind_a,
            &data_a,
            node_id_a,
            2,
            None,
            Some(2),
            &heartbeat_env,
        )
        .await?;

        let mut node_b = start_open_server_with_env_options(
            bind_b,
            &data_b,
            node_id_b,
            2,
            None,
            Some(2),
            &heartbeat_env,
        )
        .await?;

        let base_a = format!("http://{bind_a}");
        let base_b = format!("http://{bind_b}");
        let client = reqwest::Client::new();

        let result = async {
            register_node(&client, &base_a, node_id_b, &base_b, "dc-b", "rack-b").await?;
            register_node(&client, &base_b, node_id_a, &base_a, "dc-a", "rack-a").await?;

            wait_for_online_nodes(&client, &base_a, 2, 120).await?;
            wait_for_online_nodes(&client, &base_b, 2, 120).await?;
            wait_for_live_storage_stats(&client, &base_a, &base_b, node_id_a, node_id_b, 160)
                .await?;

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut node_a).await;
        stop_server(&mut node_b).await;
        let _ = fs::remove_dir_all(&data_a);
        let _ = fs::remove_dir_all(&data_b);

        result
    }

    #[tokio::test]
    async fn read_through_metadata_replication_allows_reads_from_all_five_nodes() -> Result<()> {
        let bind_a = "127.0.0.1:19211";
        let bind_b = "127.0.0.1:19212";
        let bind_c = "127.0.0.1:19213";
        let bind_d = "127.0.0.1:19214";
        let bind_e = "127.0.0.1:19215";

        let node_id_a = "00000000-0000-0000-0000-0000000011a1";
        let node_id_b = "00000000-0000-0000-0000-0000000011b2";
        let node_id_c = "00000000-0000-0000-0000-0000000011c3";
        let node_id_d = "00000000-0000-0000-0000-0000000011d4";
        let node_id_e = "00000000-0000-0000-0000-0000000011e5";

        let data_a = fresh_data_dir("read-through-five-node-a");
        let data_b = fresh_data_dir("read-through-five-node-b");
        let data_c = fresh_data_dir("read-through-five-node-c");
        let data_d = fresh_data_dir("read-through-five-node-d");
        let data_e = fresh_data_dir("read-through-five-node-e");

        let node_env = [
            ("BERRYKEEP_AUTONOMOUS_HEARTBEAT_ENABLED", "true"),
            ("BERRYKEEP_AUTONOMOUS_HEARTBEAT_INTERVAL_SECS", "1"),
            ("BERRYKEEP_AUTONOMOUS_REPLICATION_ON_PUT_ENABLED", "true"),
            ("BERRYKEEP_REPLICATION_AUDIT_INTERVAL_SECS", "2"),
            ("BERRYKEEP_REPLICA_VIEW_SYNC_INTERVAL_SECS", "1"),
            ("BERRYKEEP_PUBLIC_PEER_API_ENABLED", "true"),
        ];

        let mut node_a =
            start_open_server_with_env(bind_a, &data_a, node_id_a, 3, &node_env).await?;
        let mut node_b =
            start_open_server_with_env(bind_b, &data_b, node_id_b, 3, &node_env).await?;
        let mut node_c =
            start_open_server_with_env(bind_c, &data_c, node_id_c, 3, &node_env).await?;
        let mut node_d =
            start_open_server_with_env(bind_d, &data_d, node_id_d, 3, &node_env).await?;
        let mut node_e =
            start_open_server_with_env(bind_e, &data_e, node_id_e, 3, &node_env).await?;

        let base_a = format!("http://{bind_a}");
        let base_b = format!("http://{bind_b}");
        let base_c = format!("http://{bind_c}");
        let base_d = format!("http://{bind_d}");
        let base_e = format!("http://{bind_e}");
        let internal_nodes = [
            (
                internal_base_url_from_public_bind(bind_a)?,
                mtls_client_from_data_dir(&data_a)?,
            ),
            (
                internal_base_url_from_public_bind(bind_b)?,
                mtls_client_from_data_dir(&data_b)?,
            ),
            (
                internal_base_url_from_public_bind(bind_c)?,
                mtls_client_from_data_dir(&data_c)?,
            ),
            (
                internal_base_url_from_public_bind(bind_d)?,
                mtls_client_from_data_dir(&data_d)?,
            ),
            (
                internal_base_url_from_public_bind(bind_e)?,
                mtls_client_from_data_dir(&data_e)?,
            ),
        ];
        let client = reqwest::Client::new();

        let result = async {
            let nodes = [
                (&base_a, node_id_a, "dc-a", "rack-1"),
                (&base_b, node_id_b, "dc-b", "rack-2"),
                (&base_c, node_id_c, "dc-c", "rack-3"),
                (&base_d, node_id_d, "dc-d", "rack-4"),
                (&base_e, node_id_e, "dc-e", "rack-5"),
            ];

            for (controller_base, _, _, _) in &nodes {
                for (peer_base, peer_node_id, dc, rack) in &nodes {
                    if controller_base == peer_base {
                        continue;
                    }
                    register_node(&client, controller_base, peer_node_id, peer_base, dc, rack)
                        .await?;
                }
            }

            for (base_url, _, _, _) in &nodes {
                wait_for_known_nodes(&client, base_url, 5, 160).await?;
                wait_for_online_nodes(&client, base_url, 5, 160).await?;
            }

            let key = "read-through-five-node.bin";
            let payload = vec![b'R'; 256 * 1024 + 333];
            client
                .put(format!("{base_a}/store/{key}"))
                .body(payload.clone())
                .send()
                .await?
                .error_for_status()?;

            for (base_url, _, _, _) in &nodes {
                wait_for_store_index_path_visible(&client, base_url, key, 240).await?;
            }

            // A temporarily missing assigned replica can be repaired concurrently.
            // Select genuinely unassigned nodes, excluding the original writer,
            // rather than treating every not-yet-advertised copy as cache-only.
            let mut cache_only_nodes = Vec::new();
            for (index, (base_url, node_id, _, _)) in nodes.iter().enumerate().skip(1) {
                let placement = client
                    .get(format!("{base_url}/cluster/placement/{key}"))
                    .header("x-ironmesh-admin-token", TEST_ADMIN_TOKEN)
                    .send()
                    .await?
                    .error_for_status()?
                    .json::<serde_json::Value>()
                    .await?;
                let selected_nodes = placement["selected_nodes"]
                    .as_array()
                    .context("placement selected_nodes absent")?;
                assert_eq!(selected_nodes.len(), 3);
                if !selected_nodes.iter().any(|selected| selected.as_str() == Some(*node_id)) {
                    let (internal_base_url, internal_client) = &internal_nodes[index];
                    assert!(
                        !local_available_subjects(internal_client, internal_base_url)
                            .await?
                            .contains(key),
                        "unassigned node {node_id} must not advertise a replica before read-through"
                    );
                    cache_only_nodes.push(index);
                }
            }

            assert!(
                !cache_only_nodes.is_empty(),
                "expected at least one unassigned non-writer in the five-node cluster"
            );

            for (base_url, _, _, _) in &nodes {
                wait_for_store_object_bytes(&client, base_url, key, &payload, 160).await?;
            }

            for index in cache_only_nodes {
                let (base_url, node_id, _, _) = nodes[index];
                let (internal_base_url, internal_client) = &internal_nodes[index];
                // Wait for a demonstrably fresh availability scan after the read.
                // An immediate negative assertion could pass against a stale view.
                let marker_key = format!("read-through-availability-barrier-{index}");
                client
                    .put(format!("{base_url}/store/{marker_key}"))
                    .body("availability refresh barrier")
                    .send()
                    .await?
                    .error_for_status()?;
                // PUT announces its own replica immediately; rename only queues
                // an availability scan, so the new name is the refresh barrier.
                let refreshed_marker_key = format!("{marker_key}-renamed");
                client
                    .post(format!("{base_url}/store/rename"))
                    .json(&serde_json::json!({
                        "from_path": marker_key,
                        "to_path": refreshed_marker_key,
                        "overwrite": false,
                    }))
                    .send()
                    .await?
                    .error_for_status()?;
                wait_for_local_available_subject(
                    internal_client,
                    internal_base_url,
                    &refreshed_marker_key,
                    true,
                    160,
                )
                .await?;
                let subjects = local_available_subjects(internal_client, internal_base_url).await?;
                assert!(
                    !subjects.iter().any(|subject| subject == key || subject.starts_with(&format!("{key}@"))),
                    "read-through cache on unassigned node {node_id} must not become a durable replica"
                );
            }

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut node_a).await;
        stop_server(&mut node_b).await;
        stop_server(&mut node_c).await;
        stop_server(&mut node_d).await;
        stop_server(&mut node_e).await;
        let _ = fs::remove_dir_all(&data_a);
        let _ = fs::remove_dir_all(&data_b);
        let _ = fs::remove_dir_all(&data_c);
        let _ = fs::remove_dir_all(&data_d);
        let _ = fs::remove_dir_all(&data_e);

        result
    }

    #[tokio::test]
    async fn remote_media_artifacts_recover_after_source_restart_without_chunk_replication()
    -> Result<()> {
        let bind_a = find_available_bind_addr()?;
        let bind_b = find_available_bind_addr()?;
        let node_id_a = "00000000-0000-0000-0000-0000000013a1";
        let node_id_b = "00000000-0000-0000-0000-0000000013b2";

        let data_a = fresh_data_dir("media-artifact-restart-a");
        let data_b = fresh_data_dir("media-artifact-restart-b");

        let node_env = [
            ("BERRYKEEP_AUTONOMOUS_HEARTBEAT_ENABLED", "true"),
            ("BERRYKEEP_AUTONOMOUS_HEARTBEAT_INTERVAL_SECS", "1"),
            ("BERRYKEEP_AUTONOMOUS_REPLICATION_ON_PUT_ENABLED", "true"),
            ("BERRYKEEP_REPLICA_VIEW_SYNC_INTERVAL_SECS", "1"),
            ("BERRYKEEP_STARTUP_REPAIR_ENABLED", "false"),
            ("BERRYKEEP_REPLICATION_REPAIR_ENABLED", "false"),
            ("BERRYKEEP_MEDIA_CACHE_INCOMPLETE_RETRY_SECS", "20"),
        ];

        let mut node_a = start_open_server_with_env_options(
            &bind_a,
            &data_a,
            node_id_a,
            1,
            None,
            Some(2),
            &node_env,
        )
        .await?;
        let mut node_b = start_open_server_with_env_options(
            &bind_b,
            &data_b,
            node_id_b,
            1,
            None,
            Some(2),
            &node_env,
        )
        .await?;

        let base_a = format!("http://{bind_a}");
        let base_b = format!("http://{bind_b}");
        let internal_base_a = internal_base_url_from_public_bind(&bind_a)?;
        let internal_base_b = internal_base_url_from_public_bind(&bind_b)?;
        let internal_client_a = mtls_client_from_data_dir(&data_a)?;
        let internal_client_b = mtls_client_from_data_dir(&data_b)?;
        let client = reqwest::Client::new();

        let image_a_key = "photos/node-a.jpg";
        let image_b_key = "photos/node-b.jpg";
        let image_a_payload = sample_media_jpeg_with_gps_bytes();
        let image_b_payload = sample_media_jpeg_bytes();

        let result = async {
            register_node(&client, &base_a, node_id_b, &base_b, "dc-b", "rack-b").await?;
            register_node(&client, &base_b, node_id_a, &base_a, "dc-a", "rack-a").await?;

            wait_for_online_nodes(&client, &base_a, 2, 120).await?;
            wait_for_online_nodes(&client, &base_b, 2, 120).await?;

            client
                .put(format!(
                    "{base_a}/store/{}",
                    image_a_key.replace('/', "%2F")
                ))
                .header("content-type", "image/jpeg")
                .body(image_a_payload.clone())
                .send()
                .await?
                .error_for_status()?;

            client
                .put(format!(
                    "{base_b}/store/{}",
                    image_b_key.replace('/', "%2F")
                ))
                .header("content-type", "image/jpeg")
                .body(image_b_payload.clone())
                .send()
                .await?
                .error_for_status()?;

            for (base_url, key) in [
                (&base_a, image_a_key),
                (&base_a, image_b_key),
                (&base_b, image_a_key),
                (&base_b, image_b_key),
            ] {
                wait_for_store_index_path_visible(&client, base_url, key, 240).await?;
            }

            wait_for_local_available_subject(
                &internal_client_a,
                &internal_base_a,
                image_a_key,
                true,
                160,
            )
            .await?;
            wait_for_local_available_subject(
                &internal_client_a,
                &internal_base_a,
                image_b_key,
                false,
                160,
            )
            .await?;
            wait_for_local_available_subject(
                &internal_client_b,
                &internal_base_b,
                image_a_key,
                false,
                160,
            )
            .await?;
            wait_for_local_available_subject(
                &internal_client_b,
                &internal_base_b,
                image_b_key,
                true,
                160,
            )
            .await?;

            let image_a_thumbnail_on_a =
                wait_for_media_thumbnail_bytes(&client, &base_a, image_a_key, 160).await?;
            let image_b_thumbnail_on_a =
                wait_for_media_thumbnail_bytes(&client, &base_a, image_b_key, 160).await?;
            assert!(
                !image_a_thumbnail_on_a.is_empty() && !image_b_thumbnail_on_a.is_empty(),
                "node A should fetch thumbnails for both local and remote media"
            );

            for key in [image_a_key, image_b_key] {
                let entry =
                    wait_for_public_store_index_entry(&client, &base_a, key, 160, |entry| {
                        entry
                            .get("media")
                            .and_then(|media| media.get("status"))
                            .and_then(|status| status.as_str())
                            == Some("ready")
                            && entry
                                .get("media")
                                .and_then(|media| media.get("width"))
                                .and_then(|value| value.as_u64())
                                .is_some()
                            && entry
                                .get("media")
                                .and_then(|media| media.get("height"))
                                .and_then(|value| value.as_u64())
                                .is_some()
                            && entry
                                .get("media")
                                .and_then(|media| media.get("thumbnail"))
                                .and_then(|thumbnail| thumbnail.get("url"))
                                .and_then(|value| value.as_str())
                                .is_some()
                    })
                    .await?;

                assert_eq!(
                    entry.get("path").and_then(|value| value.as_str()),
                    Some(key),
                    "ready media entry should remain keyed correctly"
                );
            }

            stop_server(&mut node_a).await;
            wait_for_online_nodes(&client, &base_b, 1, 120).await?;

            assert_eq!(
                media_thumbnail_status(&client, &base_b, image_a_key).await?,
                StatusCode::NOT_FOUND,
                "node B should not serve node A's thumbnail while node A is offline"
            );

            let incomplete_entry =
                wait_for_public_store_index_entry(&client, &base_b, image_a_key, 160, |entry| {
                    entry
                        .get("media")
                        .and_then(|media| media.get("status"))
                        .and_then(|status| status.as_str())
                        == Some("incomplete")
                })
                .await?;
            assert_eq!(
                incomplete_entry
                    .get("media")
                    .and_then(|media| media.get("status"))
                    .and_then(|status| status.as_str()),
                Some("incomplete")
            );

            wait_for_public_store_index_entry(&client, &base_b, image_b_key, 120, |entry| {
                entry
                    .get("media")
                    .and_then(|media| media.get("status"))
                    .and_then(|status| status.as_str())
                    == Some("ready")
            })
            .await?;

            node_a = start_open_server_with_env_options(
                &bind_a,
                &data_a,
                node_id_a,
                1,
                None,
                Some(2),
                &node_env,
            )
            .await?;

            register_node(&client, &base_a, node_id_b, &base_b, "dc-b", "rack-b").await?;
            register_node(&client, &base_b, node_id_a, &base_a, "dc-a", "rack-a").await?;

            wait_for_online_nodes(&client, &base_a, 2, 120).await?;
            wait_for_online_nodes(&client, &base_b, 2, 120).await?;

            assert_eq!(
                media_thumbnail_status(&client, &base_b, image_a_key).await?,
                StatusCode::NOT_FOUND,
                "node B should keep the incomplete backoff until the retry window elapses"
            );

            sleep(Duration::from_secs(22)).await;

            let recovered_thumbnail_on_b =
                wait_for_media_thumbnail_bytes(&client, &base_b, image_a_key, 160).await?;
            assert_eq!(recovered_thumbnail_on_b, image_a_thumbnail_on_a);

            let recovered_entry =
                wait_for_public_store_index_entry(&client, &base_b, image_a_key, 160, |entry| {
                    entry
                        .get("media")
                        .and_then(|media| media.get("status"))
                        .and_then(|status| status.as_str())
                        == Some("ready")
                        && entry
                            .get("media")
                            .and_then(|media| media.get("width"))
                            .and_then(|value| value.as_u64())
                            .is_some()
                        && entry
                            .get("media")
                            .and_then(|media| media.get("height"))
                            .and_then(|value| value.as_u64())
                            .is_some()
                        && entry
                            .get("media")
                            .and_then(|media| media.get("thumbnail"))
                            .and_then(|thumbnail| thumbnail.get("url"))
                            .and_then(|value| value.as_str())
                            .is_some()
                })
                .await?;
            assert_eq!(
                recovered_entry
                    .get("media")
                    .and_then(|media| media.get("status"))
                    .and_then(|status| status.as_str()),
                Some("ready")
            );

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut node_a).await;
        stop_server(&mut node_b).await;
        let _ = fs::remove_dir_all(&data_a);
        let _ = fs::remove_dir_all(&data_b);

        result
    }

    #[tokio::test]
    async fn autonomous_peer_heartbeat_recovers_after_peer_restart() -> Result<()> {
        let bind_a = "127.0.0.1:19125";
        let bind_b = "127.0.0.1:19126";
        let node_id_a = "00000000-0000-0000-0000-0000000007e3";
        let node_id_b = "00000000-0000-0000-0000-0000000007f4";

        let data_a = fresh_data_dir("autonomous-heartbeat-recovery-a");
        let data_b = fresh_data_dir("autonomous-heartbeat-recovery-b");

        let heartbeat_env = [
            ("BERRYKEEP_AUTONOMOUS_HEARTBEAT_ENABLED", "true"),
            ("BERRYKEEP_AUTONOMOUS_HEARTBEAT_INTERVAL_SECS", "1"),
        ];

        let mut node_a = start_open_server_with_env_options(
            bind_a,
            &data_a,
            node_id_a,
            2,
            None,
            Some(2),
            &heartbeat_env,
        )
        .await?;

        let mut node_b = start_open_server_with_env_options(
            bind_b,
            &data_b,
            node_id_b,
            2,
            None,
            Some(2),
            &heartbeat_env,
        )
        .await?;

        let base_a = format!("http://{bind_a}");
        let base_b = format!("http://{bind_b}");
        let client = reqwest::Client::new();

        let result = async {
            register_node(&client, &base_a, node_id_b, &base_b, "dc-b", "rack-b").await?;
            register_node(&client, &base_b, node_id_a, &base_a, "dc-a", "rack-a").await?;

            wait_for_online_nodes(&client, &base_a, 2, 80).await?;

            stop_server(&mut node_b).await;
            wait_for_online_nodes(&client, &base_a, 1, 80).await?;

            node_b = start_open_server_with_env_options(
                bind_b,
                &data_b,
                node_id_b,
                2,
                None,
                Some(2),
                &heartbeat_env,
            )
            .await?;

            register_node(&client, &base_a, node_id_b, &base_b, "dc-b", "rack-b").await?;
            register_node(&client, &base_b, node_id_a, &base_a, "dc-a", "rack-a").await?;

            wait_for_online_nodes(&client, &base_a, 2, 80).await?;
            wait_for_online_nodes(&client, &base_b, 2, 80).await?;

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut node_a).await;
        stop_server(&mut node_b).await;
        let _ = fs::remove_dir_all(&data_a);
        let _ = fs::remove_dir_all(&data_b);

        result
    }

    #[tokio::test]
    async fn client_credential_fanout_and_tombstone_reach_online_and_offline_nodes() -> Result<()> {
        let bind_a = find_available_bind_addr()?;
        let bind_b = find_available_bind_addr()?;
        let bind_c = find_available_bind_addr()?;
        let node_id_a = "00000000-0000-0000-0000-0000000012a1";
        let node_id_b = "00000000-0000-0000-0000-0000000012b2";
        let node_id_c = "00000000-0000-0000-0000-0000000012c3";

        let data_a = fresh_data_dir("client-credential-fanout-a");
        let data_b = fresh_data_dir("client-credential-fanout-b");
        let data_c = fresh_data_dir("client-credential-fanout-c");
        let client_dir = fresh_data_dir("client-credential-fanout-client");

        let node_env = [
            ("BERRYKEEP_AUTONOMOUS_HEARTBEAT_ENABLED", "true"),
            ("BERRYKEEP_AUTONOMOUS_HEARTBEAT_INTERVAL_SECS", "1"),
            ("BERRYKEEP_REPLICA_VIEW_SYNC_INTERVAL_SECS", "1"),
        ];

        let mut node_a = start_authenticated_server_with_env_options(
            &bind_a,
            &data_a,
            node_id_a,
            3,
            None,
            Some(5),
            &node_env,
        )
        .await?;
        let mut node_b = start_authenticated_server_with_env_options(
            &bind_b,
            &data_b,
            node_id_b,
            3,
            None,
            Some(5),
            &node_env,
        )
        .await?;

        let base_a = format!("http://{bind_a}");
        let base_b = format!("http://{bind_b}");
        let base_c = format!("http://{bind_c}");
        let http = reqwest::Client::new();

        let mut node_c = start_authenticated_server_with_env_options(
            &bind_c,
            &data_c,
            node_id_c,
            3,
            None,
            Some(5),
            &node_env,
        )
        .await?;
        stop_server(&mut node_c).await;

        let result = async {
            register_node(&http, &base_a, node_id_b, &base_b, "dc-b", "rack-b").await?;
            register_node(&http, &base_b, node_id_a, &base_a, "dc-a", "rack-a").await?;
            wait_for_online_nodes(&http, &base_a, 2, 120).await?;
            wait_for_online_nodes(&http, &base_b, 2, 120).await?;

            let enrolled = issue_bootstrap_bundle_and_enroll_client(
                &http,
                &base_a,
                TEST_ADMIN_TOKEN,
                &client_dir,
                "client-credential-fanout.bootstrap.json",
                Some("client-credential-fanout"),
                Some(3600),
            )
            .await?;

            let client_on_b = AuthenticatedTestHttp::new(base_b.clone(), enrolled.identity.clone());
            wait_for_authenticated_cluster_status(
                &client_on_b,
                StatusCode::OK,
                "online peer enrollment fan-out",
                160,
            )
            .await?;

            node_c = start_authenticated_server_with_env_options(
                &bind_c,
                &data_c,
                node_id_c,
                3,
                None,
                Some(5),
                &node_env,
            )
            .await?;
            let nodes = [
                (&base_a, node_id_a, "dc-a", "rack-a"),
                (&base_b, node_id_b, "dc-b", "rack-b"),
                (&base_c, node_id_c, "dc-c", "rack-c"),
            ];
            for (controller_base, controller_node_id, _, _) in nodes {
                for (peer_base, peer_node_id, peer_dc, peer_rack) in nodes {
                    if controller_node_id == peer_node_id {
                        continue;
                    }
                    register_node(
                        &http,
                        controller_base,
                        peer_node_id,
                        peer_base,
                        peer_dc,
                        peer_rack,
                    )
                    .await?;
                }
            }
            wait_for_online_nodes(&http, &base_a, 3, 120).await?;
            wait_for_online_nodes(&http, &base_b, 3, 120).await?;
            wait_for_online_nodes(&http, &base_c, 3, 120).await?;

            let client_on_c = AuthenticatedTestHttp::new(base_c.clone(), enrolled.identity.clone());
            wait_for_authenticated_cluster_status(
                &client_on_c,
                StatusCode::OK,
                "offline peer enrollment catch-up",
                180,
            )
            .await?;

            stop_server(&mut node_c).await;

            http.delete(format!(
                "{base_a}/auth/client-credentials/{}?reason=system-test-tombstone",
                enrolled.identity.device_id
            ))
            .header("x-berrykeep-admin-token", TEST_ADMIN_TOKEN)
            .send()
            .await?
            .error_for_status()?;

            wait_for_authenticated_cluster_status(
                &client_on_b,
                StatusCode::UNAUTHORIZED,
                "online peer revocation tombstone fan-out",
                160,
            )
            .await?;

            node_c = start_authenticated_server_with_env_options(
                &bind_c,
                &data_c,
                node_id_c,
                3,
                None,
                Some(5),
                &node_env,
            )
            .await?;
            register_node(&http, &base_a, node_id_c, &base_c, "dc-c", "rack-c").await?;
            register_node(&http, &base_b, node_id_c, &base_c, "dc-c", "rack-c").await?;
            register_node(&http, &base_c, node_id_a, &base_a, "dc-a", "rack-a").await?;
            register_node(&http, &base_c, node_id_b, &base_b, "dc-b", "rack-b").await?;
            wait_for_online_nodes(&http, &base_c, 3, 120).await?;
            wait_for_authenticated_cluster_status(
                &client_on_c,
                StatusCode::UNAUTHORIZED,
                "offline peer revocation tombstone catch-up",
                180,
            )
            .await?;

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut node_a).await;
        stop_server(&mut node_b).await;
        stop_server(&mut node_c).await;
        let _ = fs::remove_dir_all(&data_a);
        let _ = fs::remove_dir_all(&data_b);
        let _ = fs::remove_dir_all(&data_c);
        let _ = fs::remove_dir_all(&client_dir);

        result
    }

    #[tokio::test]
    async fn autonomous_peer_heartbeat_recovers_after_repeated_peer_flaps() -> Result<()> {
        let bind_a = "127.0.0.1:19127";
        let bind_b = "127.0.0.1:19128";
        let node_id_a = "00000000-0000-0000-0000-000000000801";
        let node_id_b = "00000000-0000-0000-0000-000000000802";

        let data_a = fresh_data_dir("autonomous-heartbeat-flap-a");
        let data_b = fresh_data_dir("autonomous-heartbeat-flap-b");

        let heartbeat_env = [
            ("BERRYKEEP_AUTONOMOUS_HEARTBEAT_ENABLED", "true"),
            ("BERRYKEEP_AUTONOMOUS_HEARTBEAT_INTERVAL_SECS", "1"),
        ];

        let mut node_a = start_open_server_with_env_options(
            bind_a,
            &data_a,
            node_id_a,
            2,
            None,
            Some(2),
            &heartbeat_env,
        )
        .await?;

        let mut node_b = start_open_server_with_env_options(
            bind_b,
            &data_b,
            node_id_b,
            2,
            None,
            Some(2),
            &heartbeat_env,
        )
        .await?;

        let base_a = format!("http://{bind_a}");
        let base_b = format!("http://{bind_b}");
        let client = reqwest::Client::new();

        let result = async {
            register_node(&client, &base_a, node_id_b, &base_b, "dc-b", "rack-b").await?;
            register_node(&client, &base_b, node_id_a, &base_a, "dc-a", "rack-a").await?;

            wait_for_online_nodes(&client, &base_a, 2, 80).await?;

            for _ in 0..2 {
                stop_server(&mut node_b).await;
                wait_for_online_nodes(&client, &base_a, 1, 120).await?;

                node_b = start_open_server_with_env_options(
                    bind_b,
                    &data_b,
                    node_id_b,
                    2,
                    None,
                    Some(2),
                    &heartbeat_env,
                )
                .await?;

                register_node(&client, &base_a, node_id_b, &base_b, "dc-b", "rack-b").await?;
                register_node(&client, &base_b, node_id_a, &base_a, "dc-a", "rack-a").await?;

                wait_for_online_nodes(&client, &base_a, 2, 120).await?;
                wait_for_online_nodes(&client, &base_b, 2, 120).await?;
            }

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut node_a).await;
        stop_server(&mut node_b).await;
        let _ = fs::remove_dir_all(&data_a);
        let _ = fs::remove_dir_all(&data_b);

        result
    }

    #[tokio::test]
    async fn multi_node_replication_plan_detects_missing_replicas() -> Result<()> {
        let bind_a = "127.0.0.1:19090";
        let bind_b = "127.0.0.1:19091";
        let bind_c = "127.0.0.1:19092";

        let node_id_a = "00000000-0000-0000-0000-0000000000a1";
        let node_id_b = "00000000-0000-0000-0000-0000000000b2";
        let node_id_c = "00000000-0000-0000-0000-0000000000c3";

        let data_a = fresh_data_dir("multi-node-a");
        let data_b = fresh_data_dir("multi-node-b");
        let data_c = fresh_data_dir("multi-node-c");

        let mut node_a = start_authenticated_server(bind_a, &data_a, node_id_a, 2).await?;
        let mut node_b = start_authenticated_server(bind_b, &data_b, node_id_b, 2).await?;
        let mut node_c = start_authenticated_server(bind_c, &data_c, node_id_c, 2).await?;

        let base_a = format!("http://{bind_a}");
        let base_b = format!("http://{bind_b}");
        let base_c = format!("http://{bind_c}");
        let http = reqwest::Client::new();
        let client_a = enroll_authenticated_http_client(&base_a, "multi-node-a-client").await?;

        let result = async {
            register_node(&http, &base_a, node_id_b, &base_b, "dc-b", "rack-2").await?;
            register_node(&http, &base_a, node_id_c, &base_c, "dc-c", "rack-3").await?;

            client_a
                .http
                .request(Method::PUT, "/store/multi-key")?
                .body("multi-node-payload")
                .send()
                .await?
                .error_for_status()?;

            let plan_body = client_a
                .http
                .request(Method::GET, "/cluster/replication/plan")?
                .send()
                .await?
                .error_for_status()?
                .text()
                .await?;

            let plan: serde_json::Value = serde_json::from_str(&plan_body)?;
            let items = plan
                .get("items")
                .and_then(|v| v.as_array())
                .context("missing replication plan items")?;

            let item = items
                .iter()
                .find(|entry| {
                    entry
                        .get("key")
                        .and_then(|v| v.as_str())
                        .map(|k| k == "multi-key")
                        .unwrap_or(false)
                })
                .context("replication plan did not include multi-key")?;

            let missing = item
                .get("missing_nodes")
                .and_then(|v| v.as_array())
                .context("missing_nodes absent in plan item")?;
            assert!(
                !missing.is_empty(),
                "expected missing replicas in multi-node plan"
            );

            let has_version_subject = items.iter().any(|entry| {
                entry
                    .get("key")
                    .and_then(|v| v.as_str())
                    .map(|k| k.starts_with("multi-key@"))
                    .unwrap_or(false)
            });
            assert!(
                has_version_subject,
                "expected branch-aware replication subject key (multi-key@<version>)"
            );

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut node_a).await;
        stop_server(&mut node_b).await;
        stop_server(&mut node_c).await;
        let _ = fs::remove_dir_all(&data_a);
        let _ = fs::remove_dir_all(&data_b);
        let _ = fs::remove_dir_all(&data_c);
        let _ = fs::remove_dir_all(&client_a.client_dir);

        result
    }

    #[tokio::test]
    async fn cluster_node_decommission_removes_member_and_validates_errors() -> Result<()> {
        let bind = "127.0.0.1:19093";
        let local_node_id = "00000000-0000-0000-0000-0000000000d1";
        let remove_node_id = "00000000-0000-0000-0000-0000000000e2";

        let data_dir = fresh_data_dir("node-decommission");
        let mut server = start_open_server_with_env(
            bind,
            &data_dir,
            local_node_id,
            2,
            &[("BERRYKEEP_ADMIN_TOKEN", TEST_ADMIN_TOKEN)],
        )
        .await?;

        let base_url = format!("http://{bind}");
        let http = reqwest::Client::new();

        let result = async {
            register_node(
                &http,
                &base_url,
                remove_node_id,
                "http://127.0.0.1:29093",
                "dc-x",
                "rack-x",
            )
            .await?;

            let before_nodes: serde_json::Value = http
                .get(format!("{base_url}/cluster/nodes"))
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;

            let before_len = before_nodes
                .as_array()
                .map(Vec::len)
                .context("cluster nodes response is not an array")?;
            assert!(before_len >= 2);

            let remove_response = http
                .delete(format!("{base_url}/cluster/nodes/{remove_node_id}"))
                .header("x-berrykeep-admin-token", TEST_ADMIN_TOKEN)
                .send()
                .await?;
            assert_eq!(remove_response.status(), StatusCode::NO_CONTENT);

            let after_nodes: serde_json::Value = http
                .get(format!("{base_url}/cluster/nodes"))
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;

            let after_array = after_nodes
                .as_array()
                .context("cluster nodes response is not an array")?;
            assert_eq!(after_array.len() + 1, before_len);

            let removed_absent = after_array.iter().all(|entry| {
                entry
                    .get("node_id")
                    .and_then(|v| v.as_str())
                    .map(|id| id != remove_node_id)
                    .unwrap_or(true)
            });
            assert!(removed_absent, "decommissioned node should be absent");

            let not_found = http
                .delete(format!("{base_url}/cluster/nodes/{remove_node_id}"))
                .header("x-berrykeep-admin-token", TEST_ADMIN_TOKEN)
                .send()
                .await?;
            assert_eq!(not_found.status(), StatusCode::NOT_FOUND);

            let local_conflict = http
                .delete(format!("{base_url}/cluster/nodes/{local_node_id}"))
                .header("x-berrykeep-admin-token", TEST_ADMIN_TOKEN)
                .send()
                .await?;
            assert_eq!(local_conflict.status(), StatusCode::CONFLICT);

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut server).await;
        let _ = fs::remove_dir_all(&data_dir);
        result
    }

    #[tokio::test]
    async fn manual_replication_repair_reduces_missing_plan_items() -> Result<()> {
        let bind_a = "127.0.0.1:19105";
        let bind_b = "127.0.0.1:19106";
        let bind_c = "127.0.0.1:19107";

        let node_id_a = "00000000-0000-0000-0000-0000000003a1";
        let node_id_b = "00000000-0000-0000-0000-0000000003b2";
        let node_id_c = "00000000-0000-0000-0000-0000000003c3";

        let data_a = fresh_data_dir("repair-a");
        let data_b = fresh_data_dir("repair-b");
        let data_c = fresh_data_dir("repair-c");

        let mut node_a = start_authenticated_server(bind_a, &data_a, node_id_a, 2).await?;
        let mut node_b = start_authenticated_server(bind_b, &data_b, node_id_b, 2).await?;
        let mut node_c = start_authenticated_server(bind_c, &data_c, node_id_c, 2).await?;

        let base_a = format!("http://{bind_a}");
        let base_b = format!("http://{bind_b}");
        let base_c = format!("http://{bind_c}");
        let http = reqwest::Client::new();
        let client_a = enroll_authenticated_http_client(&base_a, "repair-a-client").await?;
        let client_b = enroll_authenticated_http_client(&base_b, "repair-b-client").await?;
        let client_c = enroll_authenticated_http_client(&base_c, "repair-c-client").await?;

        let result = async {
            register_node(&http, &base_a, node_id_b, &base_b, "dc-b", "rack-2").await?;
            register_node(&http, &base_a, node_id_c, &base_c, "dc-c", "rack-3").await?;

            client_a
                .http
                .request(Method::PUT, "/store/repair-key")?
                .body("repair-payload")
                .send()
                .await?
                .error_for_status()?;

            let before_plan: serde_json::Value = client_a
                .http
                .request(Method::GET, "/cluster/replication/plan")?
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            let before_under = before_plan
                .get("under_replicated")
                .and_then(|v| v.as_u64())
                .context("missing under_replicated before repair")?;
            assert!(before_under >= 1, "expected missing replicas before repair");

            let repair_report: serde_json::Value = http
                .post(format!("{base_a}/cluster/replication/repair"))
                .header("x-berrykeep-admin-token", TEST_ADMIN_TOKEN)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;

            let successful = repair_report
                .get("successful_transfers")
                .and_then(|v| v.as_u64())
                .context("missing successful_transfers")?;
            assert!(
                successful >= 1,
                "expected at least one successful transfer, report={repair_report:?}"
            );

            let after_plan: serde_json::Value = client_a
                .http
                .request(Method::GET, "/cluster/replication/plan")?
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            let after_under = after_plan
                .get("under_replicated")
                .and_then(|v| v.as_u64())
                .context("missing under_replicated after repair")?;

            assert!(
                after_under <= before_under,
                "repair should not increase under-replication"
            );

            let b_read = client_b
                .http
                .request(Method::GET, "/store/repair-key")?
                .send()
                .await?;
            let c_read = client_c
                .http
                .request(Method::GET, "/store/repair-key")?
                .send()
                .await?;
            assert!(
                b_read.status() == StatusCode::OK || c_read.status() == StatusCode::OK,
                "expected at least one remote node to have replicated payload"
            );

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut node_a).await;
        stop_server(&mut node_b).await;
        stop_server(&mut node_c).await;
        let _ = fs::remove_dir_all(&data_a);
        let _ = fs::remove_dir_all(&data_b);
        let _ = fs::remove_dir_all(&data_c);
        let _ = fs::remove_dir_all(&client_a.client_dir);
        let _ = fs::remove_dir_all(&client_b.client_dir);
        let _ = fs::remove_dir_all(&client_c.client_dir);

        result
    }

    #[tokio::test]
    async fn cluster_scoped_manual_replication_repair_runs_on_relevant_peers() -> Result<()> {
        let bind_a = "127.0.0.1:19165";
        let bind_b = "127.0.0.1:19166";
        let bind_c = "127.0.0.1:19167";

        let node_id_a = "00000000-0000-0000-0000-0000000006a1";
        let node_id_b = "00000000-0000-0000-0000-0000000006b2";
        let node_id_c = "00000000-0000-0000-0000-0000000006c3";

        let data_a = fresh_data_dir("repair-cluster-a");
        let data_b = fresh_data_dir("repair-cluster-b");
        let data_c = fresh_data_dir("repair-cluster-c");

        let mut node_a = start_authenticated_server(bind_a, &data_a, node_id_a, 2).await?;
        let mut node_b = start_authenticated_server(bind_b, &data_b, node_id_b, 2).await?;
        let mut node_c = start_authenticated_server(bind_c, &data_c, node_id_c, 2).await?;

        let base_a = format!("http://{bind_a}");
        let base_b = format!("http://{bind_b}");
        let base_c = format!("http://{bind_c}");
        let http = reqwest::Client::new();
        let client_a = enroll_authenticated_http_client(&base_a, "repair-cluster-a-client").await?;
        let client_b = enroll_authenticated_http_client(&base_b, "repair-cluster-b-client").await?;
        let client_c = enroll_authenticated_http_client(&base_c, "repair-cluster-c-client").await?;

        let result = async {
            register_node(&http, &base_a, node_id_b, &base_b, "dc-b", "rack-2").await?;
            register_node(&http, &base_a, node_id_c, &base_c, "dc-c", "rack-3").await?;
            register_node(&http, &base_c, node_id_a, &base_a, "dc-a", "rack-1").await?;
            register_node(&http, &base_c, node_id_b, &base_b, "dc-b", "rack-2").await?;

            client_a
                .http
                .request(Method::PUT, "/store/repair-cluster-key")?
                .body("repair-cluster-payload")
                .send()
                .await?
                .error_for_status()?;

            let repair_report: serde_json::Value = http
                .post(format!("{base_c}/cluster/replication/repair?scope=cluster"))
                .header("x-berrykeep-admin-token", TEST_ADMIN_TOKEN)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;

            let successful = repair_report
                .get("successful_transfers")
                .and_then(|v| v.as_u64())
                .context("missing successful_transfers for cluster-scoped repair")?;
            assert!(
                successful >= 1,
                "expected at least one successful transfer from cluster-scoped repair, report={repair_report:?}"
            );
            assert_eq!(
                repair_report.get("scope").and_then(|v| v.as_str()),
                Some("cluster")
            );
            assert!(
                repair_report
                    .get("node_reports")
                    .and_then(|v| v.as_array())
                    .map(|reports| reports.len() >= 2)
                    .unwrap_or(false),
                "expected per-node repair reports in cluster-scoped response: {repair_report:?}"
            );

            let b_read = client_b
                .http
                .request(Method::GET, "/store/repair-cluster-key")?
                .send()
                .await?;
            let c_read = client_c
                .http
                .request(Method::GET, "/store/repair-cluster-key")?
                .send()
                .await?;
            assert!(
                b_read.status() == StatusCode::OK || c_read.status() == StatusCode::OK,
                "expected cluster-scoped repair to land on a missing peer"
            );

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut node_a).await;
        stop_server(&mut node_b).await;
        stop_server(&mut node_c).await;
        let _ = fs::remove_dir_all(&data_a);
        let _ = fs::remove_dir_all(&data_b);
        let _ = fs::remove_dir_all(&data_c);
        let _ = fs::remove_dir_all(&client_a.client_dir);
        let _ = fs::remove_dir_all(&client_b.client_dir);
        let _ = fs::remove_dir_all(&client_c.client_dir);

        result
    }

    #[tokio::test]
    async fn autonomous_replication_after_put_populates_peer_without_manual_repair() -> Result<()> {
        let bind_a = "127.0.0.1:19131";
        let bind_b = "127.0.0.1:19132";

        let node_id_a = "00000000-0000-0000-0000-0000000007a1";
        let node_id_b = "00000000-0000-0000-0000-0000000007b2";

        let data_a = fresh_data_dir("auto-repair-a");
        let data_b = fresh_data_dir("auto-repair-b");

        let mut node_a = start_authenticated_server_with_env_options(
            bind_a,
            &data_a,
            node_id_a,
            2,
            None,
            None,
            &[("BERRYKEEP_AUTONOMOUS_REPLICATION_ON_PUT_ENABLED", "true")],
        )
        .await?;
        let mut node_b = start_authenticated_server_with_env_options(
            bind_b,
            &data_b,
            node_id_b,
            2,
            None,
            None,
            &[("BERRYKEEP_AUTONOMOUS_REPLICATION_ON_PUT_ENABLED", "true")],
        )
        .await?;

        let base_a = format!("http://{bind_a}");
        let base_b = format!("http://{bind_b}");
        let http = reqwest::Client::new();
        let client_a = enroll_authenticated_http_client(&base_a, "auto-repair-a-client").await?;
        let client_b = enroll_authenticated_http_client(&base_b, "auto-repair-b-client").await?;

        let result = async {
            register_node(&http, &base_a, node_id_b, &base_b, "dc-b", "rack-2").await?;

            let payload = "autonomous-replication-payload";
            client_a
                .http
                .request(Method::PUT, "/store/autonomous-repair-key")?
                .body(payload)
                .send()
                .await?
                .error_for_status()?;

            wait_for_object_payload_authenticated(
                &client_b.http,
                "autonomous-repair-key",
                payload,
                120,
            )
            .await?;

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut node_a).await;
        stop_server(&mut node_b).await;
        let _ = fs::remove_dir_all(&data_a);
        let _ = fs::remove_dir_all(&data_b);
        let _ = fs::remove_dir_all(&client_a.client_dir);
        let _ = fs::remove_dir_all(&client_b.client_dir);

        result
    }

    #[tokio::test]
    async fn manual_replication_repair_respects_batch_size_limit() -> Result<()> {
        let bind_a = "127.0.0.1:19108";
        let bind_b = "127.0.0.1:19109";
        let bind_c = "127.0.0.1:19110";

        let node_id_a = "00000000-0000-0000-0000-0000000004a1";
        let node_id_b = "00000000-0000-0000-0000-0000000004b2";
        let node_id_c = "00000000-0000-0000-0000-0000000004c3";

        let data_a = fresh_data_dir("repair-batch-a");
        let data_b = fresh_data_dir("repair-batch-b");
        let data_c = fresh_data_dir("repair-batch-c");

        let mut node_a = start_authenticated_server(bind_a, &data_a, node_id_a, 2).await?;
        let mut node_b = start_authenticated_server(bind_b, &data_b, node_id_b, 2).await?;
        let mut node_c = start_authenticated_server(bind_c, &data_c, node_id_c, 2).await?;

        let base_a = format!("http://{bind_a}");
        let base_b = format!("http://{bind_b}");
        let base_c = format!("http://{bind_c}");
        let http = reqwest::Client::new();
        let client_a = enroll_authenticated_http_client(&base_a, "repair-batch-a-client").await?;

        let result = async {
            register_node(&http, &base_a, node_id_b, &base_b, "dc-b", "rack-2").await?;
            register_node(&http, &base_a, node_id_c, &base_c, "dc-c", "rack-3").await?;

            client_a
                .http
                .request(Method::PUT, "/store/repair-batch-key-a")?
                .body("payload-a")
                .send()
                .await?
                .error_for_status()?;

            client_a
                .http
                .request(Method::PUT, "/store/repair-batch-key-b")?
                .body("payload-b")
                .send()
                .await?
                .error_for_status()?;

            let report: serde_json::Value = http
                .post(format!("{base_a}/cluster/replication/repair?batch_size=1"))
                .header("x-berrykeep-admin-token", TEST_ADMIN_TOKEN)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;

            let attempted = report
                .get("attempted_transfers")
                .and_then(|v| v.as_u64())
                .context("missing attempted_transfers")?;
            assert_eq!(attempted, 1, "expected one transfer due to batch_size=1");

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut node_a).await;
        stop_server(&mut node_b).await;
        stop_server(&mut node_c).await;
        let _ = fs::remove_dir_all(&data_a);
        let _ = fs::remove_dir_all(&data_b);
        let _ = fs::remove_dir_all(&data_c);
        let _ = fs::remove_dir_all(&client_a.client_dir);

        result
    }

    #[tokio::test]
    async fn manual_replication_repair_preserves_version_id_on_target() -> Result<()> {
        let bind_a = "127.0.0.1:19111";
        let bind_b = "127.0.0.1:19112";

        let node_id_a = "00000000-0000-0000-0000-0000000005a1";
        let node_id_b = "00000000-0000-0000-0000-0000000005b2";

        let data_a = fresh_data_dir("repair-version-a");
        let data_b = fresh_data_dir("repair-version-b");

        let mut node_a = start_authenticated_server(bind_a, &data_a, node_id_a, 2).await?;
        let mut node_b = start_authenticated_server(bind_b, &data_b, node_id_b, 2).await?;

        let base_a = format!("http://{bind_a}");
        let base_b = format!("http://{bind_b}");
        let http = reqwest::Client::new();
        let client_a = enroll_authenticated_http_client(&base_a, "repair-version-a-client").await?;
        let client_b = enroll_authenticated_http_client(&base_b, "repair-version-b-client").await?;

        let result = async {
            register_node(&http, &base_a, node_id_b, &base_b, "dc-b", "rack-2").await?;

            client_a
                .http
                .request(Method::PUT, "/store/repair-version-key")?
                .body("repair-version-payload")
                .send()
                .await?
                .error_for_status()?;

            let versions_a: serde_json::Value = client_a
                .http
                .request(Method::GET, "/versions/repair-version-key")?
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;

            let source_version_id = versions_a
                .get("preferred_head_version_id")
                .and_then(|v| v.as_str())
                .context("missing preferred_head_version_id on source")?
                .to_string();
            let source_object_id = versions_a
                .get("object_id")
                .and_then(|v| v.as_str())
                .context("missing object_id on source")?
                .to_string();

            let repair_report: serde_json::Value = http
                .post(format!("{base_a}/cluster/replication/repair"))
                .header("x-berrykeep-admin-token", TEST_ADMIN_TOKEN)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;

            let successful = repair_report
                .get("successful_transfers")
                .and_then(|v| v.as_u64())
                .context("missing successful_transfers")?;
            assert!(
                successful >= 1,
                "expected at least one successful transfer, report={repair_report:?}"
            );

            let versions_b: serde_json::Value = client_b
                .http
                .request(Method::GET, "/versions/repair-version-key")?
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;

            let contains_source_version = versions_b
                .get("versions")
                .and_then(|v| v.as_array())
                .map(|entries| {
                    entries.iter().any(|entry| {
                        entry
                            .get("version_id")
                            .and_then(|v| v.as_str())
                            .map(|id| id == source_version_id)
                            .unwrap_or(false)
                    })
                })
                .unwrap_or(false);

            assert!(
                contains_source_version,
                "expected target node to contain replicated source version id"
            );
            let target_object_id = versions_b
                .get("object_id")
                .and_then(|v| v.as_str())
                .context("missing object_id on target")?;
            assert_eq!(
                target_object_id, source_object_id,
                "expected repair to preserve source object id on target"
            );

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut node_a).await;
        stop_server(&mut node_b).await;
        let _ = fs::remove_dir_all(&data_a);
        let _ = fs::remove_dir_all(&data_b);
        let _ = fs::remove_dir_all(&client_a.client_dir);
        let _ = fs::remove_dir_all(&client_b.client_dir);

        result
    }

    #[tokio::test]
    async fn manual_replication_repair_propagates_remote_rename_as_old_path_removal() -> Result<()>
    {
        let bind_a = "127.0.0.1:19144";
        let bind_b = "127.0.0.1:19145";

        let node_id_a = "00000000-0000-0000-0000-0000000009a1";
        let node_id_b = "00000000-0000-0000-0000-0000000009b2";

        let data_a = fresh_data_dir("repair-rename-a");
        let data_b = fresh_data_dir("repair-rename-b");

        let mut node_a = start_authenticated_server(bind_a, &data_a, node_id_a, 2).await?;
        let mut node_b = start_authenticated_server(bind_b, &data_b, node_id_b, 2).await?;

        let base_a = format!("http://{bind_a}");
        let base_b = format!("http://{bind_b}");
        let http = reqwest::Client::new();
        let client_a = enroll_authenticated_http_client(&base_a, "repair-rename-a-client").await?;
        let client_b = enroll_authenticated_http_client(&base_b, "repair-rename-b-client").await?;

        let result = async {
            register_node(&http, &base_a, node_id_b, &base_b, "dc-b", "rack-2").await?;
            register_node(&http, &base_b, node_id_a, &base_a, "dc-a", "rack-1").await?;
            wait_for_online_nodes(&http, &base_a, 2, 120).await?;
            wait_for_online_nodes(&http, &base_b, 2, 120).await?;

            let from_path = "rename-gap-from.txt";
            let to_path = "rename-gap-to.txt";
            let payload = "rename-gap-payload";

            client_a
                .http
                .request(Method::PUT, &format!("/store/{from_path}"))?
                .body(payload)
                .send()
                .await?
                .error_for_status()?;

            http.post(format!("{base_a}/cluster/replication/repair"))
                .header("x-berrykeep-admin-token", TEST_ADMIN_TOKEN)
                .send()
                .await?
                .error_for_status()?;

            wait_for_object_payload_authenticated(&client_b.http, from_path, payload, 120).await?;

            client_a
                .http
                .request(Method::POST, "/store/rename")?
                .json(&serde_json::json!({
                    "from_path": from_path,
                    "to_path": to_path,
                    "overwrite": false,
                }))
                .send()
                .await?
                .error_for_status()?;

            http.post(format!("{base_a}/cluster/replication/repair"))
                .header("x-berrykeep-admin-token", TEST_ADMIN_TOKEN)
                .send()
                .await?
                .error_for_status()?;

            let start = Instant::now();
            while start.elapsed() < Duration::from_secs(5) {
                let new_resp = client_b
                    .http
                    .request(Method::GET, &format!("/store/{to_path}"))?
                    .send()
                    .await?;
                let old_resp = client_b
                    .http
                    .request(Method::GET, &format!("/store/{from_path}"))?
                    .send()
                    .await?;

                if new_resp.status() == StatusCode::OK && old_resp.status() == StatusCode::NOT_FOUND
                {
                    let new_body = new_resp.text().await?;
                    assert_eq!(new_body, payload);
                    return Ok::<(), anyhow::Error>(());
                }

                sleep(Duration::from_millis(100)).await;
            }

            bail!(
                "peer did not converge rename semantics: expected {} to disappear and {} to appear",
                from_path,
                to_path
            )
        }
        .await;

        stop_server(&mut node_a).await;
        stop_server(&mut node_b).await;
        let _ = fs::remove_dir_all(&data_a);
        let _ = fs::remove_dir_all(&data_b);
        let _ = fs::remove_dir_all(&client_a.client_dir);
        let _ = fs::remove_dir_all(&client_b.client_dir);

        result
    }

    #[tokio::test]
    async fn manual_replication_repair_propagates_delete_tombstone_to_target() -> Result<()> {
        let bind_a = "127.0.0.1:19178";
        let bind_b = "127.0.0.1:19179";

        let node_id_a = "00000000-0000-0000-0000-000000000aa1";
        let node_id_b = "00000000-0000-0000-0000-000000000ab2";

        let data_a = fresh_data_dir("repair-delete-a");
        let data_b = fresh_data_dir("repair-delete-b");

        let extra_env = [
            ("BERRYKEEP_AUTONOMOUS_REPLICATION_ON_PUT_ENABLED", "true"),
            ("BERRYKEEP_STARTUP_REPAIR_ENABLED", "false"),
            ("BERRYKEEP_REPLICATION_REPAIR_ENABLED", "false"),
        ];

        let mut node_a =
            start_open_server_with_env(bind_a, &data_a, node_id_a, 2, &extra_env).await?;
        let mut node_b =
            start_open_server_with_env(bind_b, &data_b, node_id_b, 2, &extra_env).await?;

        let base_a = format!("http://{bind_a}");
        let base_b = format!("http://{bind_b}");
        let sdk_a = BerryKeepClient::from_direct_base_url(&base_a);
        let sdk_b = BerryKeepClient::from_direct_base_url(&base_b);
        let http = reqwest::Client::new();

        let result = async {
            register_node(&http, &base_a, node_id_b, &base_b, "dc-b", "rack-2").await?;
            register_node(&http, &base_b, node_id_a, &base_a, "dc-a", "rack-1").await?;
            wait_for_online_nodes(&http, &base_a, 2, 120).await?;
            wait_for_online_nodes(&http, &base_b, 2, 120).await?;

            let dir_key = "repair-delete-dir/";
            let key = "repair-delete-dir/target.txt";
            let payload = b"repair-delete-payload".to_vec();

            sdk_a.put(dir_key, Bytes::new()).await?;
            sdk_a.put_large_aware(key, Bytes::from(payload.clone())).await?;

            let initial_report: serde_json::Value = http
                .post(format!("{base_a}/cluster/replication/repair"))
                .header("x-berrykeep-admin-token", TEST_ADMIN_TOKEN)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            let start = Instant::now();
            let mut replicated = false;
            while start.elapsed() < Duration::from_secs(30) {
                match sdk_b.get(key).await {
                    Ok(body) if body.as_ref() == payload.as_slice() => {
                        replicated = true;
                        break;
                    }
                    Ok(_) | Err(_) => {}
                }
                sleep(Duration::from_millis(100)).await;
            }
            if !replicated {
                let response = http.get(format!("{base_b}/store/{key}")).send().await?;
                let response_status = response.status();
                let response_body = response.text().await?;
                let versions_b: serde_json::Value = http
                    .get(format!("{base_b}/versions/{key}"))
                    .send()
                    .await?
                    .json()
                    .await
                    .unwrap_or(serde_json::Value::Null);
                let index_b = sdk_b.store_index(None, 64, None).await.ok();
                bail!(
                    "initial repair did not replicate nested file; status={response_status} body={response_body:?} versions_b={versions_b:?} index_b={index_b:?} initial_report={initial_report:?}"
                );
            }

            sdk_a.delete_path(key).await?;
            sdk_a.delete_path(dir_key).await?;

            let delete_report: serde_json::Value = http
                .post(format!("{base_a}/cluster/replication/repair"))
                .header("x-berrykeep-admin-token", TEST_ADMIN_TOKEN)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;

            let start = Instant::now();
            while start.elapsed() < Duration::from_secs(5) {
                let response = sdk_b.get(key).await;
                if response.is_err() {
                    return Ok::<(), anyhow::Error>(());
                }
                sleep(Duration::from_millis(100)).await;
            }

            bail!(
                "remote target still readable after delete repair; initial_report={initial_report:?} delete_report={delete_report:?}"
            );
        }
        .await;

        stop_server(&mut node_a).await;
        stop_server(&mut node_b).await;
        let _ = fs::remove_dir_all(&data_a);
        let _ = fs::remove_dir_all(&data_b);

        result
    }

    #[tokio::test]
    async fn recursive_directory_delete_query_removes_remote_subtree() -> Result<()> {
        let bind = "127.0.0.1:19146";
        let (mut server, enrolled) = start_authenticated_cluster_test_client(
            bind,
            "cluster-recursive-delete-server",
            "cluster-recursive-delete-client",
        )
        .await?;
        let sdk = enrolled.build_client_async().await?;

        let result = async {
            for (key, payload) in [
                ("docs/", Bytes::new()),
                ("docs/a.txt", Bytes::from_static(b"a")),
                ("docs/nested/", Bytes::new()),
                ("docs/nested/b.txt", Bytes::from_static(b"b")),
                ("keep.txt", Bytes::from_static(b"keep")),
            ] {
                sdk.put_large_aware(key, payload).await?;
            }

            sdk.delete_path("docs/").await?;

            let start = Instant::now();
            while start.elapsed() < Duration::from_secs(5) {
                let index = sdk.store_index(None, 64, None).await?;
                let docs_present = index.entries.iter().any(|entry| {
                    entry.path == "docs" || entry.path == "docs/" || entry.path.starts_with("docs/")
                });
                let keep_present = index.entries.iter().any(|entry| entry.path == "keep.txt");
                let docs_file_missing = sdk.get("docs/a.txt").await.is_err();
                let nested_file_missing = sdk.get("docs/nested/b.txt").await.is_err();

                if !docs_present && keep_present && docs_file_missing && nested_file_missing {
                    let keep_bytes = sdk.get("keep.txt").await?;
                    assert_eq!(keep_bytes.as_ref(), b"keep");
                    return Ok::<(), anyhow::Error>(());
                }

                sleep(Duration::from_millis(100)).await;
            }

            bail!("recursive directory delete did not remove remote subtree")
        }
        .await;

        stop_server(&mut server).await;
        result
    }

    #[tokio::test]
    #[ignore = "performance measurement test; run manually"]
    async fn manual_replication_repair_reports_small_payload_throughput() -> Result<()> {
        let bind_a = "127.0.0.1:19141";
        let bind_b = "127.0.0.1:19142";
        let bind_c = "127.0.0.1:19143";

        let node_id_a = "00000000-0000-0000-0000-0000000008a1";
        let node_id_b = "00000000-0000-0000-0000-0000000008b2";
        let node_id_c = "00000000-0000-0000-0000-0000000008c3";

        let data_a = fresh_data_dir("repair-perf-a");
        let data_b = fresh_data_dir("repair-perf-b");
        let data_c = fresh_data_dir("repair-perf-c");

        let env = [
            ("BERRYKEEP_AUTONOMOUS_REPLICATION_ON_PUT_ENABLED", "false"),
            ("BERRYKEEP_STARTUP_REPAIR_ENABLED", "false"),
            ("BERRYKEEP_REPLICATION_REPAIR_ENABLED", "false"),
        ];

        let mut node_a = start_authenticated_server_with_env_options(
            bind_a, &data_a, node_id_a, 3, None, None, &env,
        )
        .await?;
        let mut node_b = start_authenticated_server_with_env_options(
            bind_b, &data_b, node_id_b, 3, None, None, &env,
        )
        .await?;
        let mut node_c = start_authenticated_server_with_env_options(
            bind_c, &data_c, node_id_c, 3, None, None, &env,
        )
        .await?;

        let base_a = format!("http://{bind_a}");
        let base_b = format!("http://{bind_b}");
        let base_c = format!("http://{bind_c}");
        let http = reqwest::Client::new();
        let client_a = enroll_authenticated_http_client(&base_a, "repair-perf-a-client").await?;

        let result = async {
            register_node(&http, &base_a, node_id_b, &base_b, "dc-b", "rack-2").await?;
            register_node(&http, &base_a, node_id_c, &base_c, "dc-c", "rack-3").await?;

            let object_count = 12u64;
            for idx in 0..object_count {
                client_a
                    .http
                    .request(Method::PUT, &format!("/store/repair-perf-key-{idx}"))?
                    .body("x")
                    .send()
                    .await?
                    .error_for_status()?;
            }

            let before_plan: serde_json::Value = client_a
                .http
                .request(Method::GET, "/cluster/replication/plan")?
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            let before_under = before_plan
                .get("under_replicated")
                .and_then(|v| v.as_u64())
                .context("missing under_replicated before perf repair")?;
            assert!(before_under > 0, "expected under-replicated items before repair");

            let start = Instant::now();
            let repair_report: serde_json::Value = http
                .post(format!("{base_a}/cluster/replication/repair"))
                .header("x-berrykeep-admin-token", TEST_ADMIN_TOKEN)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            let elapsed = start.elapsed();

            let attempted = repair_report
                .get("attempted_transfers")
                .and_then(|v| v.as_u64())
                .context("missing attempted_transfers in perf repair report")?;
            let successful = repair_report
                .get("successful_transfers")
                .and_then(|v| v.as_u64())
                .context("missing successful_transfers in perf repair report")?;

            assert!(attempted > 0, "expected attempted transfers in perf test");
            assert!(
                successful > 0,
                "expected successful transfers in perf test, report={repair_report:?}"
            );

            let elapsed_secs = elapsed.as_secs_f64().max(0.001);
            let transfers_per_sec = attempted as f64 / elapsed_secs;

            eprintln!(
                "repair perf: attempted={attempted} successful={successful} elapsed_ms={} throughput={:.2} transfers/s",
                elapsed.as_millis(),
                transfers_per_sec
            );

            let after_plan: serde_json::Value = client_a
                .http
                .request(Method::GET, "/cluster/replication/plan")?
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            let after_under = after_plan
                .get("under_replicated")
                .and_then(|v| v.as_u64())
                .context("missing under_replicated after perf repair")?;
            assert!(
                after_under <= before_under,
                "repair should not increase under-replication in perf test"
            );

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut node_a).await;
        stop_server(&mut node_b).await;
        stop_server(&mut node_c).await;
        let _ = fs::remove_dir_all(&data_a);
        let _ = fs::remove_dir_all(&data_b);
        let _ = fs::remove_dir_all(&data_c);
        let _ = fs::remove_dir_all(&client_a.client_dir);

        result
    }

    #[tokio::test]
    async fn internal_listener_requires_client_certificate() -> Result<()> {
        let bind = "127.0.0.1:19113";
        let node_id = "00000000-0000-0000-0000-0000000006a1";
        let data_dir = fresh_data_dir("internal-mtls-requires-client-cert");

        let mut server = start_open_server_with_config(bind, &data_dir, node_id, 1).await?;
        let internal_base = internal_base_url_from_public_bind(bind)?;

        let https_only = https_client_with_root_from_data_dir(&data_dir)?;
        assert!(
            https_only
                .get(format!("{internal_base}/health"))
                .send()
                .await
                .is_err(),
            "expected internal listener to reject missing client certificate"
        );

        let mtls = mtls_client_from_data_dir(&data_dir)?;
        let ok = mtls
            .get(format!("{internal_base}/health"))
            .send()
            .await?
            .error_for_status()?;
        assert_eq!(ok.status(), StatusCode::OK);

        stop_server(&mut server).await;
        let _ = fs::remove_dir_all(&data_dir);
        Ok(())
    }

    #[tokio::test]
    async fn internal_listener_enforces_self_only_heartbeat() -> Result<()> {
        let bind_a = "127.0.0.1:19114";
        let bind_b = "127.0.0.1:19115";

        let node_id_a = "00000000-0000-0000-0000-0000000006b2";
        let node_id_b = "00000000-0000-0000-0000-0000000006c3";

        let data_a = fresh_data_dir("internal-mtls-heartbeat-a");
        let data_b = fresh_data_dir("internal-mtls-heartbeat-b");

        let admin_env = [("BERRYKEEP_ADMIN_TOKEN", TEST_ADMIN_TOKEN)];
        let mut node_a =
            start_open_server_with_env(bind_a, &data_a, node_id_a, 2, &admin_env).await?;
        let mut node_b =
            start_open_server_with_env(bind_b, &data_b, node_id_b, 2, &admin_env).await?;

        let base_a = format!("http://{bind_a}");
        let base_b = format!("http://{bind_b}");
        let internal_b = internal_base_url_from_public_bind(bind_b)?;

        let http = reqwest::Client::new();

        // Register membership in both directions so B recognizes A's identity.
        register_node(&http, &base_a, node_id_b, &base_b, "dc-b", "rack-b").await?;
        register_node(&http, &base_b, node_id_a, &base_a, "dc-a", "rack-a").await?;

        let mtls_a = mtls_client_from_data_dir(&data_a)?;
        let payload = serde_json::json!({
            "free_bytes": 800_000,
            "capacity_bytes": 1_000_000,
            "labels": { "region": "local", "dc": "dc-a", "rack": "rack-a" }
        });

        let ok = mtls_a
            .post(format!("{internal_b}/cluster/nodes/{node_id_a}/heartbeat"))
            .json(&payload)
            .send()
            .await?;
        assert_eq!(ok.status(), StatusCode::NO_CONTENT);

        let forbidden = mtls_a
            .post(format!("{internal_b}/cluster/nodes/{node_id_b}/heartbeat"))
            .json(&payload)
            .send()
            .await?;
        assert_eq!(forbidden.status(), StatusCode::FORBIDDEN);

        stop_server(&mut node_a).await;
        stop_server(&mut node_b).await;
        let _ = fs::remove_dir_all(&data_a);
        let _ = fs::remove_dir_all(&data_b);
        Ok(())
    }
    #[tokio::test]
    async fn rejoin_reconciliation_preserves_provisional_branches() -> Result<()> {
        let bind_a = "127.0.0.1:19100";
        let bind_b = "127.0.0.1:19101";

        let node_id_a = "00000000-0000-0000-0000-0000000001a1";
        let node_id_b = "00000000-0000-0000-0000-0000000001b2";

        let data_a = fresh_data_dir("rejoin-a");
        let data_b = fresh_data_dir("rejoin-b");

        let mut node_a = start_authenticated_server(bind_a, &data_a, node_id_a, 2).await?;
        let mut node_b = start_authenticated_server(bind_b, &data_b, node_id_b, 2).await?;

        let base_a = format!("http://{bind_a}");
        let base_b = format!("http://{bind_b}");
        let http = reqwest::Client::new();
        let client_a = enroll_authenticated_http_client(&base_a, "rejoin-a-client").await?;
        let client_b = enroll_authenticated_http_client(&base_b, "rejoin-b-client").await?;

        let result = async {
            client_a
                .http
                .request(Method::PUT, "/store/rejoin-key")?
                .body("a-confirmed")
                .send()
                .await?
                .error_for_status()?;

            client_a
                .http
                .request(Method::PUT, "/store/rejoin-key?state=provisional")?
                .body("a-branch")
                .send()
                .await?
                .error_for_status()?;

            client_b
                .http
                .request(Method::PUT, "/store/rejoin-key?state=provisional")?
                .body("b-branch")
                .send()
                .await?
                .error_for_status()?;

            register_node(&http, &base_a, node_id_b, &base_b, "dc-b", "rack-2").await?;

            let reconcile = http
                .post(format!("{base_a}/cluster/reconcile/{node_id_b}"))
                .header("x-berrykeep-admin-token", TEST_ADMIN_TOKEN)
                .send()
                .await?
                .error_for_status()?;
            let reconcile_body: serde_json::Value = reconcile.json().await?;
            let imported = reconcile_body
                .get("imported")
                .and_then(|v| v.as_u64())
                .context("missing imported count")?;
            assert!(
                imported >= 1,
                "expected at least one imported provisional commit"
            );

            let versions_payload = client_a
                .http
                .request(Method::GET, "/versions/rejoin-key")?
                .send()
                .await?
                .error_for_status()?
                .text()
                .await?;

            let versions: serde_json::Value = serde_json::from_str(&versions_payload)?;
            let entries = versions
                .get("versions")
                .and_then(|v| v.as_array())
                .context("missing versions array")?;

            let provisional_count = entries
                .iter()
                .filter(|entry| {
                    entry
                        .get("state")
                        .and_then(|v| v.as_str())
                        .map(|state| state == "provisional")
                        .unwrap_or(false)
                })
                .count();
            assert!(
                provisional_count >= 2,
                "expected at least two provisional branches after reconciliation"
            );

            let mut payloads = HashSet::new();
            for entry in entries {
                let version_id = entry
                    .get("version_id")
                    .and_then(|v| v.as_str())
                    .context("missing version_id")?;

                let payload = client_a
                    .http
                    .request(
                        Method::GET,
                        &format!("/store/rejoin-key?version={version_id}"),
                    )?
                    .send()
                    .await?
                    .error_for_status()?
                    .text()
                    .await?;
                payloads.insert(payload);
            }

            assert!(payloads.contains("a-confirmed"));
            assert!(payloads.contains("a-branch"));
            assert!(payloads.contains("b-branch"));

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut node_a).await;
        stop_server(&mut node_b).await;
        let _ = fs::remove_dir_all(&data_a);
        let _ = fs::remove_dir_all(&data_b);
        let _ = fs::remove_dir_all(&client_a.client_dir);
        let _ = fs::remove_dir_all(&client_b.client_dir);

        result
    }

    #[tokio::test]
    async fn reconcile_replay_is_idempotent() -> Result<()> {
        let bind_a = "127.0.0.1:19103";
        let bind_b = "127.0.0.1:19104";

        let node_id_a = "00000000-0000-0000-0000-0000000002a1";
        let node_id_b = "00000000-0000-0000-0000-0000000002b2";

        let data_a = fresh_data_dir("reconcile-idempotent-a");
        let data_b = fresh_data_dir("reconcile-idempotent-b");

        let mut node_a = start_authenticated_server(bind_a, &data_a, node_id_a, 2).await?;
        let mut node_b = start_authenticated_server(bind_b, &data_b, node_id_b, 2).await?;

        let base_a = format!("http://{bind_a}");
        let base_b = format!("http://{bind_b}");
        let http = reqwest::Client::new();
        let client_a =
            enroll_authenticated_http_client(&base_a, "reconcile-idempotent-a-client").await?;
        let client_b =
            enroll_authenticated_http_client(&base_b, "reconcile-idempotent-b-client").await?;

        let result = async {
            client_b
                .http
                .request(Method::PUT, "/store/replay-key?state=provisional")?
                .body("remote-branch")
                .send()
                .await?
                .error_for_status()?;

            register_node(&http, &base_a, node_id_b, &base_b, "dc-b", "rack-2").await?;

            let first_report: serde_json::Value = http
                .post(format!("{base_a}/cluster/reconcile/{node_id_b}"))
                .header("x-berrykeep-admin-token", TEST_ADMIN_TOKEN)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;

            let first_imported = first_report
                .get("imported")
                .and_then(|v| v.as_u64())
                .context("missing first imported count")?;
            assert!(first_imported >= 1, "expected first reconcile to import");

            let versions_after_first: serde_json::Value = client_a
                .http
                .request(Method::GET, "/versions/replay-key")?
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            let count_after_first = versions_after_first
                .get("versions")
                .and_then(|v| v.as_array())
                .map(|arr| arr.len())
                .context("missing versions after first reconcile")?;

            let second_report: serde_json::Value = http
                .post(format!("{base_a}/cluster/reconcile/{node_id_b}"))
                .header("x-berrykeep-admin-token", TEST_ADMIN_TOKEN)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;

            let second_imported = second_report
                .get("imported")
                .and_then(|v| v.as_u64())
                .context("missing second imported count")?;
            let second_skipped_replayed = second_report
                .get("skipped_replayed")
                .and_then(|v| v.as_u64())
                .context("missing second skipped_replayed count")?;

            assert_eq!(second_imported, 0);
            assert!(
                second_skipped_replayed >= 1,
                "expected replay skips on second reconcile"
            );

            let versions_after_second: serde_json::Value = client_a
                .http
                .request(Method::GET, "/versions/replay-key")?
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            let count_after_second = versions_after_second
                .get("versions")
                .and_then(|v| v.as_array())
                .map(|arr| arr.len())
                .context("missing versions after second reconcile")?;

            assert_eq!(count_after_first, count_after_second);

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut node_a).await;
        stop_server(&mut node_b).await;
        let _ = fs::remove_dir_all(&data_a);
        let _ = fs::remove_dir_all(&data_b);
        let _ = fs::remove_dir_all(&client_a.client_dir);
        let _ = fs::remove_dir_all(&client_b.client_dir);

        result
    }

    #[tokio::test]
    async fn relay_required_rendezvous_cluster_supports_bootstrap_enrollment_and_replication()
    -> Result<()> {
        let rendezvous_bind = "127.0.0.1:19147";
        let bind_a = "127.0.0.1:19148";
        let bind_b = "127.0.0.1:19149";
        let cluster_id = "11111111-1111-7111-8111-111111111111";
        let node_id_a = "00000000-0000-0000-0000-0000000007a1";
        let node_id_b = "00000000-0000-0000-0000-0000000007b2";
        let admin_token = "admin-secret";

        let rendezvous_url = format!("http://{rendezvous_bind}");
        let base_a = format!("http://{bind_a}");
        let base_b = format!("http://{bind_b}");

        let data_a = fresh_data_dir("relay-rendezvous-node-a");
        let data_b = fresh_data_dir("relay-rendezvous-node-b");
        let client_dir = fresh_data_dir("relay-rendezvous-client");

        let node_env = [
            ("BERRYKEEP_CLUSTER_ID", cluster_id),
            ("BERRYKEEP_RENDEZVOUS_URLS", rendezvous_url.as_str()),
            ("BERRYKEEP_RELAY_MODE", "required"),
            ("BERRYKEEP_PUBLIC_PEER_API_ENABLED", "true"),
            ("BERRYKEEP_REPLICATION_AUDIT_INTERVAL_SECS", "2"),
            ("BERRYKEEP_REPLICA_VIEW_SYNC_INTERVAL_SECS", "2"),
            ("BERRYKEEP_STARTUP_REPAIR_DELAY_SECS", "1"),
            ("BERRYKEEP_ADMIN_TOKEN", admin_token),
            ("BERRYKEEP_REQUIRE_CLIENT_AUTH", "true"),
        ];

        let mut rendezvous = start_rendezvous_service(rendezvous_bind).await?;
        let mut node_a =
            start_open_server_with_env(bind_a, &data_a, node_id_a, 2, &node_env).await?;
        let mut node_b =
            start_open_server_with_env(bind_b, &data_b, node_id_b, 2, &node_env).await?;
        let http = reqwest::Client::new();

        let result = async {
            let wait_for_known_nodes = |base_url: String, expected_nodes: usize| {
                let http = http.clone();
                async move {
                    for _ in 0..120 {
                        if let Ok(response) = http
                            .get(format!("{base_url}/cluster/nodes"))
                            .header("x-berrykeep-admin-token", admin_token)
                            .send()
                            .await
                            && let Ok(response) = response.error_for_status()
                            && let Ok(nodes) = response.json::<serde_json::Value>().await
                            && let Some(entries) = nodes.as_array()
                            && entries.len() == expected_nodes
                        {
                            return Ok::<(), anyhow::Error>(());
                        }
                        sleep(Duration::from_millis(250)).await;
                    }
                    bail!("cluster did not converge to {expected_nodes} known nodes at {base_url}");
                }
            };

            wait_for_rendezvous_registered_endpoints(&rendezvous_url, 2, 120).await?;
            wait_for_known_nodes(base_a.clone(), 2).await?;
            wait_for_known_nodes(base_b.clone(), 2).await?;

            let bootstrap_a =
                issue_bootstrap_bundle(&http, &base_a, admin_token, Some("relay-cli"), Some(3600))
                    .await?;
            let bootstrap_a_path = client_dir.join("node-a.bootstrap.json");
            bootstrap_a.write_to_path(&bootstrap_a_path)?;

            let client_identity_path = client_dir.join("client-identity.json");
            let bootstrap_a_arg = bootstrap_a_path.to_string_lossy().into_owned();
            let client_identity_arg = client_identity_path.to_string_lossy().into_owned();

            let enroll_output = run_cli(&[
                "--bootstrap-file",
                bootstrap_a_arg.as_str(),
                "--client-identity-file",
                client_identity_arg.as_str(),
                "enroll",
                "--label",
                "relay-cli",
            ])
            .await?;
            assert!(
                enroll_output.contains("enrolled device"),
                "unexpected enroll output: {enroll_output}"
            );
            assert!(
                client_identity_path.exists(),
                "expected client identity file to be written"
            );

            // Enrollment fan-out is asynchronous. The client may select either
            // relay target, so both nodes must recognize the identity before PUT.
            let identity = ClientIdentityMaterial::from_path(&client_identity_path)?;
            for base_url in [&base_a, &base_b] {
                let authenticated =
                    AuthenticatedTestHttp::new(base_url.clone(), identity.clone());
                wait_for_authenticated_cluster_status(
                    &authenticated,
                    StatusCode::OK,
                    "relay target enrollment fan-out",
                    160,
                )
                .await?;
            }

            let put_output = run_cli(&[
                "--bootstrap-file",
                bootstrap_a_arg.as_str(),
                "--client-identity-file",
                client_identity_arg.as_str(),
                "put",
                "relay-key",
                "payload-over-rendezvous-relay",
            ])
            .await?;
            assert!(
                put_output.contains("stored 'relay-key'"),
                "unexpected put output: {put_output}"
            );

            for _ in 0..120 {
                if let Ok(output) = run_cli(&[
                    "--bootstrap-file",
                    bootstrap_a_arg.as_str(),
                    "--client-identity-file",
                    client_identity_arg.as_str(),
                    "get",
                    "relay-key",
                ])
                .await
                    && output.contains("payload-over-rendezvous-relay")
                {
                    break;
                }

                sleep(Duration::from_millis(250)).await;
            }

            let bootstrap_b =
                issue_bootstrap_bundle(&http, &base_b, admin_token, Some("relay-cli"), Some(3600))
                    .await?;
            let bootstrap_b_path = client_dir.join("node-b.bootstrap.json");
            bootstrap_b.write_to_path(&bootstrap_b_path)?;
            let bootstrap_b_arg = bootstrap_b_path.to_string_lossy().into_owned();

            for _ in 0..120 {
                http.post(format!("{base_a}/cluster/replication/repair"))
                    .header("x-berrykeep-admin-token", admin_token)
                    .send()
                    .await?
                    .error_for_status()?;

                if let Ok(output) = run_cli(&[
                    "--bootstrap-file",
                    bootstrap_b_arg.as_str(),
                    "--client-identity-file",
                    client_identity_arg.as_str(),
                    "get",
                    "relay-key",
                ])
                .await
                    && output.contains("payload-over-rendezvous-relay")
                {
                    return Ok::<(), anyhow::Error>(());
                }

                sleep(Duration::from_millis(250)).await;
            }

            bail!("replicated payload was not readable through node B via bootstrap-aware client");
        }
        .await;

        stop_server(&mut rendezvous).await;
        stop_server(&mut node_a).await;
        stop_server(&mut node_b).await;
        let _ = fs::remove_dir_all(&data_a);
        let _ = fs::remove_dir_all(&data_b);
        let _ = fs::remove_dir_all(&client_dir);

        result
    }

    #[tokio::test]
    async fn bootstrap_claim_redeems_through_selected_rendezvous_when_multiple_are_configured()
    -> Result<()> {
        let dedicated_rendezvous_bind = "127.0.0.1:19165";
        let bind_a = "127.0.0.1:19166";
        let admin_password = "selected-rendezvous-password";
        let dedicated_rendezvous_url = format!("http://{dedicated_rendezvous_bind}");
        let data_a = fresh_data_dir("bootstrap-claim-selected-rendezvous-node-a");
        let client_dir = fresh_data_dir("bootstrap-claim-selected-rendezvous-client");

        let mut dedicated_rendezvous = start_rendezvous_service(dedicated_rendezvous_bind).await?;
        let mut node_a = start_zero_touch_server(bind_a, &data_a).await?;
        let insecure_http = insecure_https_client()?;

        let result = async {
            setup_start_cluster(&insecure_http, bind_a, admin_password).await?;
            wait_for_runtime_admin_surface(&insecure_http, bind_a).await?;
            let admin_cookie = admin_login_cookie(&insecure_http, bind_a, admin_password).await?;

            let rendezvous_config = update_rendezvous_config_with_cookie(
                &insecure_http,
                bind_a,
                &admin_cookie,
                &[dedicated_rendezvous_url.as_str()],
            )
            .await?;
            let effective_urls = rendezvous_config
                .get("effective_urls")
                .and_then(|value| value.as_array())
                .context("missing effective_urls in rendezvous config response")?;
            assert_eq!(effective_urls.len(), 2);
            assert!(
                effective_urls
                    .iter()
                    .filter_map(|value| value.as_str())
                    .any(|value| value == format!("{dedicated_rendezvous_url}/")),
                "expected dedicated rendezvous URL in effective config: {rendezvous_config}"
            );

            wait_for_rendezvous_registered_endpoints(&dedicated_rendezvous_url, 1, 120).await?;

            let issued = issue_bootstrap_claim_with_cookie(
                &insecure_http,
                bind_a,
                &admin_cookie,
                Some("selected-rendezvous-cli"),
                Some(3600),
                Some(dedicated_rendezvous_url.as_str()),
            )
            .await?;
            issued.validate()?;
            assert_eq!(
                issued.bootstrap_claim.rendezvous_urls,
                vec![format!("{dedicated_rendezvous_url}/")]
            );
            assert!(
                issued
                    .bootstrap_claim
                    .rendezvous_urls
                    .iter()
                    .any(|value| value == &format!("{dedicated_rendezvous_url}/")),
                "expected issued bootstrap claim to include the selected rendezvous URL in rendezvous_urls"
            );

            let claim_path = client_dir.join("selected-rendezvous.claim.json");
            fs::write(&claim_path, issued.bootstrap_claim.to_json_pretty()?)
                .context("failed writing bootstrap claim json")?;
            let claim_arg = claim_path.to_string_lossy().into_owned();

            let client_identity_path = client_dir.join("selected-rendezvous.identity.json");
            let client_identity_arg = client_identity_path.to_string_lossy().into_owned();

            let enroll_output = run_cli(&[
                "--bootstrap-file",
                claim_arg.as_str(),
                "--client-identity-file",
                client_identity_arg.as_str(),
                "enroll",
                "--label",
                "selected-rendezvous-cli",
            ])
            .await?;
            assert!(
                enroll_output.contains("enrolled device"),
                "unexpected enroll output: {enroll_output}"
            );
            assert!(
                client_identity_path.exists(),
                "expected client identity file to be written"
            );

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut node_a).await;
        stop_server(&mut dedicated_rendezvous).await;
        let _ = fs::remove_dir_all(&data_a);
        let _ = fs::remove_dir_all(&client_dir);

        result
    }

    #[tokio::test]
    async fn bootstrap_client_uses_relay_when_direct_endpoint_is_unreachable() -> Result<()> {
        let rendezvous_bind = "127.0.0.1:19135";
        let bind = "127.0.0.1:19136";
        let cluster_id = "11111111-1111-7111-8111-111111111112";
        let node_id = "00000000-0000-0000-0000-0000000008a1";
        let admin_token = "admin-secret";

        let rendezvous_url = format!("http://{rendezvous_bind}");
        let base_url = format!("http://{bind}");
        let data_dir = fresh_data_dir("relay-client-unreachable-direct-node");
        let client_dir = fresh_data_dir("relay-client-unreachable-direct-client");

        let node_env = [
            ("BERRYKEEP_CLUSTER_ID", cluster_id),
            ("BERRYKEEP_RENDEZVOUS_URLS", rendezvous_url.as_str()),
            ("BERRYKEEP_RELAY_MODE", "fallback"),
            ("BERRYKEEP_PUBLIC_PEER_API_ENABLED", "true"),
            ("BERRYKEEP_REPLICATION_AUDIT_INTERVAL_SECS", "2"),
            ("BERRYKEEP_REPLICA_VIEW_SYNC_INTERVAL_SECS", "2"),
            ("BERRYKEEP_STARTUP_REPAIR_DELAY_SECS", "1"),
            ("BERRYKEEP_ADMIN_TOKEN", admin_token),
            ("BERRYKEEP_REQUIRE_CLIENT_AUTH", "true"),
        ];

        let mut rendezvous = start_rendezvous_service(rendezvous_bind).await?;
        let mut node = start_open_server_with_env(bind, &data_dir, node_id, 1, &node_env).await?;
        let http = reqwest::Client::new();

        let result = async {
            wait_for_rendezvous_registered_endpoints(&rendezvous_url, 1, 120).await?;

            let bootstrap = issue_bootstrap_bundle(
                &http,
                &base_url,
                admin_token,
                Some("relay-cli"),
                Some(3600),
            )
            .await?;
            let bootstrap_path = client_dir.join("bootstrap.json");
            bootstrap.write_to_path(&bootstrap_path)?;

            let client_identity_path = client_dir.join("client-identity.json");
            let bootstrap_arg = bootstrap_path.to_string_lossy().into_owned();
            let client_identity_arg = client_identity_path.to_string_lossy().into_owned();

            run_cli(&[
                "--bootstrap-file",
                bootstrap_arg.as_str(),
                "--client-identity-file",
                client_identity_arg.as_str(),
                "enroll",
                "--label",
                "relay-cli",
            ])
            .await?;

            let mut relay_only_bootstrap = bootstrap.clone();
            for endpoint in &mut relay_only_bootstrap.direct_endpoints {
                if endpoint.usage == Some(client_sdk::BootstrapEndpointUse::PublicApi) {
                    endpoint.url = "http://127.0.0.1:9".to_string();
                }
            }
            let relay_only_bootstrap_path = client_dir.join("relay-only.bootstrap.json");
            relay_only_bootstrap.write_to_path(&relay_only_bootstrap_path)?;
            let relay_only_bootstrap_arg = relay_only_bootstrap_path.to_string_lossy().into_owned();

            let put_output = run_cli(&[
                "--bootstrap-file",
                relay_only_bootstrap_arg.as_str(),
                "--client-identity-file",
                client_identity_arg.as_str(),
                "put",
                "relay-only-key",
                "payload-via-relay-only-client",
            ])
            .await?;
            assert!(
                put_output.contains("stored 'relay-only-key'"),
                "unexpected put output: {put_output}"
            );

            let get_output = run_cli(&[
                "--bootstrap-file",
                relay_only_bootstrap_arg.as_str(),
                "--client-identity-file",
                client_identity_arg.as_str(),
                "get",
                "relay-only-key",
            ])
            .await?;
            assert_eq!(get_output.trim(), "payload-via-relay-only-client");

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut rendezvous).await;
        stop_server(&mut node).await;
        let _ = fs::remove_dir_all(&data_dir);
        let _ = fs::remove_dir_all(&client_dir);

        result
    }

    #[tokio::test]
    async fn relay_only_bootstrap_reuses_transport_session_across_multiple_requests() -> Result<()>
    {
        let rendezvous_bind = "127.0.0.1:19166";
        let bind = "127.0.0.1:19167";
        let cluster_id = "11111111-1111-7111-8111-111111111116";
        let node_id = "00000000-0000-0000-0000-0000000008d1";
        let admin_token = "admin-secret";

        let rendezvous_url = format!("http://{rendezvous_bind}");
        let base_url = format!("http://{bind}");
        let data_dir = fresh_data_dir("relay-session-reuse-node");
        let client_dir = fresh_data_dir("relay-session-reuse-client");

        let node_env = [
            ("BERRYKEEP_CLUSTER_ID", cluster_id),
            ("BERRYKEEP_RENDEZVOUS_URLS", rendezvous_url.as_str()),
            ("BERRYKEEP_RELAY_MODE", "fallback"),
            ("BERRYKEEP_PUBLIC_PEER_API_ENABLED", "true"),
            ("BERRYKEEP_REPLICATION_AUDIT_INTERVAL_SECS", "2"),
            ("BERRYKEEP_REPLICA_VIEW_SYNC_INTERVAL_SECS", "2"),
            ("BERRYKEEP_STARTUP_REPAIR_DELAY_SECS", "1"),
            ("BERRYKEEP_ADMIN_TOKEN", admin_token),
            ("BERRYKEEP_REQUIRE_CLIENT_AUTH", "true"),
        ];

        let mut rendezvous = start_rendezvous_service(rendezvous_bind).await?;
        let mut node = start_open_server_with_env(bind, &data_dir, node_id, 1, &node_env).await?;
        let http = reqwest::Client::new();

        let result = async {
            wait_for_rendezvous_registered_endpoints(&rendezvous_url, 1, 120).await?;

            let enrolled = issue_bootstrap_bundle_and_enroll_client(
                &http,
                &base_url,
                admin_token,
                &client_dir,
                "relay-session-reuse.bootstrap.json",
                Some("relay-session-reuse"),
                Some(3600),
            )
            .await?;

            let mut relay_only_bootstrap = enrolled.bootstrap.clone();
            for endpoint in &mut relay_only_bootstrap.direct_endpoints {
                if endpoint.usage != Some(client_sdk::BootstrapEndpointUse::Rendezvous)
                    && endpoint.usage != Some(client_sdk::BootstrapEndpointUse::PeerApi)
                {
                    endpoint.url = "http://127.0.0.1:9".to_string();
                }
            }
            let identity = enrolled.identity.clone();
            let client = tokio::task::spawn_blocking(move || {
                relay_only_bootstrap.build_client_with_identity(&identity)
            })
            .await
            .context("relay-only client construction task panicked")??;

            assert!(client.uses_relay_transport());
            let session_pool_before_requests = client.transport_session_pool_snapshot();
            let first = client.get_json_path("/cluster/status").await?;
            let second = client.get_json_path("/cluster/status").await?;
            for status in [&first, &second] {
                assert!(
                    status
                        .get("online_nodes")
                        .and_then(|value| value.as_u64())
                        .unwrap_or(0)
                        >= 1,
                    "expected cluster/status to report at least one online node: {status}"
                );
            }

            let snapshot = client.transport_session_pool_snapshot();
            let connect_delta = snapshot
                .connect_count
                .saturating_sub(session_pool_before_requests.connect_count);
            let reuse_delta = snapshot
                .reuse_count
                .saturating_sub(session_pool_before_requests.reuse_count);
            assert!(
                connect_delta <= 1,
                "expected at most one new relay transport session across two requests, observed {connect_delta}"
            );
            assert!(
                reuse_delta >= 1,
                "expected relay transport session reuse after multiple requests"
            );

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut rendezvous).await;
        stop_server(&mut node).await;
        let _ = fs::remove_dir_all(&data_dir);
        let _ = fs::remove_dir_all(&client_dir);

        result
    }

    #[tokio::test]
    async fn bootstrap_client_prefers_direct_and_uses_relay_after_rendezvous_restart_and_forced_direct_failure()
    -> Result<()> {
        let rendezvous_bind = "127.0.0.1:19137";
        let bind = "127.0.0.1:19138";
        let cluster_id = "11111111-1111-7111-8111-111111111113";
        let node_id = "00000000-0000-0000-0000-0000000008b2";
        let admin_token = "admin-secret";

        let rendezvous_url = format!("http://{rendezvous_bind}");
        let base_url = format!("http://{bind}");
        let data_dir = fresh_data_dir("relay-client-direct-then-relay-node");
        let client_dir = fresh_data_dir("relay-client-direct-then-relay-client");

        let node_env = [
            ("BERRYKEEP_CLUSTER_ID", cluster_id),
            ("BERRYKEEP_RENDEZVOUS_URLS", rendezvous_url.as_str()),
            ("BERRYKEEP_RELAY_MODE", "fallback"),
            ("BERRYKEEP_PUBLIC_PEER_API_ENABLED", "true"),
            ("BERRYKEEP_REPLICATION_AUDIT_INTERVAL_SECS", "2"),
            ("BERRYKEEP_REPLICA_VIEW_SYNC_INTERVAL_SECS", "2"),
            ("BERRYKEEP_STARTUP_REPAIR_DELAY_SECS", "1"),
            ("BERRYKEEP_ADMIN_TOKEN", admin_token),
            ("BERRYKEEP_REQUIRE_CLIENT_AUTH", "true"),
        ];

        let mut rendezvous = start_rendezvous_service(rendezvous_bind).await?;
        let mut node = start_open_server_with_env(bind, &data_dir, node_id, 1, &node_env).await?;
        let http = reqwest::Client::new();

        let result = async {
            wait_for_rendezvous_registered_endpoints(&rendezvous_url, 1, 120).await?;

            let bootstrap = issue_bootstrap_bundle(
                &http,
                &base_url,
                admin_token,
                Some("relay-cli"),
                Some(3600),
            )
            .await?;
            let bootstrap_path = client_dir.join("bootstrap.json");
            bootstrap.write_to_path(&bootstrap_path)?;

            let client_identity_path = client_dir.join("client-identity.json");
            let bootstrap_arg = bootstrap_path.to_string_lossy().into_owned();
            let client_identity_arg = client_identity_path.to_string_lossy().into_owned();

            run_cli(&[
                "--bootstrap-file",
                bootstrap_arg.as_str(),
                "--client-identity-file",
                client_identity_arg.as_str(),
                "enroll",
                "--label",
                "relay-cli",
            ])
            .await?;

            stop_server(&mut rendezvous).await;

            let direct_output = run_cli(&[
                "--bootstrap-file",
                bootstrap_arg.as_str(),
                "--client-identity-file",
                client_identity_arg.as_str(),
                "put",
                "direct-first-key",
                "payload-written-while-rendezvous-down",
            ])
            .await?;
            assert!(
                direct_output.contains("stored 'direct-first-key'"),
                "unexpected direct-path put output: {direct_output}"
            );

            rendezvous = start_rendezvous_service(rendezvous_bind).await?;
            wait_for_rendezvous_registered_endpoints(&rendezvous_url, 1, 120).await?;

            let mut relay_fallback_bootstrap = bootstrap.clone();
            for endpoint in &mut relay_fallback_bootstrap.direct_endpoints {
                if endpoint.usage == Some(client_sdk::BootstrapEndpointUse::PublicApi) {
                    endpoint.url = "http://127.0.0.1:9".to_string();
                }
            }
            let relay_fallback_bootstrap_path = client_dir.join("relay-fallback.bootstrap.json");
            relay_fallback_bootstrap.write_to_path(&relay_fallback_bootstrap_path)?;
            let relay_fallback_bootstrap_arg =
                relay_fallback_bootstrap_path.to_string_lossy().into_owned();

            let relay_output = run_cli(&[
                "--bootstrap-file",
                relay_fallback_bootstrap_arg.as_str(),
                "--client-identity-file",
                client_identity_arg.as_str(),
                "get",
                "direct-first-key",
            ])
            .await?;
            assert_eq!(relay_output.trim(), "payload-written-while-rendezvous-down");

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut rendezvous).await;
        stop_server(&mut node).await;
        let _ = fs::remove_dir_all(&data_dir);
        let _ = fs::remove_dir_all(&client_dir);

        result
    }

    #[tokio::test]
    async fn relay_required_nodes_reconnect_after_rendezvous_restart_and_replicate() -> Result<()> {
        let rendezvous_bind = "127.0.0.1:19139";
        let bind_a = "127.0.0.1:19140";
        let bind_b = "127.0.0.1:19141";
        let cluster_id = "11111111-1111-7111-8111-111111111114";
        let node_id_a = "00000000-0000-0000-0000-0000000008c1";
        let node_id_b = "00000000-0000-0000-0000-0000000008c2";
        let rendezvous_url = format!("http://{rendezvous_bind}");
        let base_a = format!("http://{bind_a}");
        let base_b = format!("http://{bind_b}");

        let data_a = fresh_data_dir("relay-restart-repl-node-a");
        let data_b = fresh_data_dir("relay-restart-repl-node-b");

        let node_env = [
            ("BERRYKEEP_CLUSTER_ID", cluster_id),
            ("BERRYKEEP_RENDEZVOUS_URLS", rendezvous_url.as_str()),
            ("BERRYKEEP_RELAY_MODE", "required"),
            ("BERRYKEEP_PUBLIC_PEER_API_ENABLED", "true"),
            ("BERRYKEEP_REPLICATION_AUDIT_INTERVAL_SECS", "2"),
            ("BERRYKEEP_REPLICA_VIEW_SYNC_INTERVAL_SECS", "2"),
            ("BERRYKEEP_STARTUP_REPAIR_DELAY_SECS", "1"),
        ];

        let mut rendezvous = start_rendezvous_service(rendezvous_bind).await?;
        let mut node_a = start_authenticated_server_with_env_options(
            bind_a, &data_a, node_id_a, 2, None, None, &node_env,
        )
        .await?;
        let mut node_b = start_authenticated_server_with_env_options(
            bind_b, &data_b, node_id_b, 2, None, None, &node_env,
        )
        .await?;
        let http = reqwest::Client::new();
        let client_a =
            enroll_authenticated_http_client(&base_a, "relay-restart-repl-a-client").await?;

        let result = async {
            let wait_for_known_nodes = |base_url: String, expected_nodes: usize| {
                let http = http.clone();
                async move {
                    for _ in 0..120 {
                        if let Ok(response) =
                            http.get(format!("{base_url}/cluster/nodes"))
                                .header("x-berrykeep-admin-token", TEST_ADMIN_TOKEN)
                                .send()
                                .await
                            && let Ok(response) = response.error_for_status()
                            && let Ok(nodes) = response.json::<serde_json::Value>().await
                            && let Some(entries) = nodes.as_array()
                            && entries.len() == expected_nodes
                        {
                            return Ok::<(), anyhow::Error>(());
                        }
                        sleep(Duration::from_millis(250)).await;
                    }
                    bail!("cluster did not converge to {expected_nodes} known nodes at {base_url}");
                }
            };

            wait_for_rendezvous_registered_endpoints(&rendezvous_url, 2, 120).await?;
            wait_for_known_nodes(base_a.clone(), 2).await?;
            wait_for_known_nodes(base_b.clone(), 2).await?;

            stop_server(&mut rendezvous).await;
            rendezvous = start_rendezvous_service(rendezvous_bind).await?;

            wait_for_rendezvous_registered_endpoints(&rendezvous_url, 2, 120).await?;
            wait_for_known_nodes(base_a.clone(), 2).await?;
            wait_for_known_nodes(base_b.clone(), 2).await?;

            client_a
                .http
                .request(Method::PUT, "/store/restart-relay-key")?
                .body("payload-after-rendezvous-restart")
                .send()
                .await?
                .error_for_status()?;

            let repair_report: serde_json::Value = http
                .post(format!("{base_a}/cluster/replication/repair"))
                .header("x-berrykeep-admin-token", TEST_ADMIN_TOKEN)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;

            let successful = repair_report
                .get("successful_transfers")
                .and_then(|v| v.as_u64())
                .context("missing successful_transfers after relay-required repair")?;
            assert!(
                successful >= 1,
                "expected at least one successful relay-required transfer, report={repair_report:?}"
            );

            let bootstrap_b = issue_bootstrap_bundle(
                &http,
                &base_b,
                TEST_ADMIN_TOKEN,
                Some("relay-restart-repl-b"),
                Some(3600),
            )
            .await?;
            let identity = client_a.http.identity.clone();
            let client_b_sdk = tokio::task::spawn_blocking(move || {
                bootstrap_b.build_client_with_identity(&identity)
            })
            .await
            .context("relay-required node B client construction task panicked")??;

            for _ in 0..120 {
                if let Ok(bytes) = client_b_sdk.get("restart-relay-key").await
                    && bytes.as_ref() == b"payload-after-rendezvous-restart"
                {
                    return Ok::<(), anyhow::Error>(());
                }
                sleep(Duration::from_millis(250)).await;
            }

            bail!("replicated relay-required payload was not readable through node B bootstrap-aware client");

        }
        .await;

        stop_server(&mut rendezvous).await;
        stop_server(&mut node_a).await;
        stop_server(&mut node_b).await;
        let _ = fs::remove_dir_all(&data_a);
        let _ = fs::remove_dir_all(&data_b);
        let _ = fs::remove_dir_all(&client_a.client_dir);

        result
    }

    #[tokio::test]
    async fn expired_zero_touch_node_can_rejoin_with_new_enrollment_bundle() -> Result<()> {
        let bind_a = find_available_bind_addr()?;
        let mut bind_b = find_available_bind_addr()?;
        while bind_b == bind_a {
            bind_b = find_available_bind_addr()?;
        }
        let admin_password = "expired-node-rejoin-password";

        let data_a = fresh_data_dir("zero-touch-expired-rejoin-a");
        let data_b = fresh_data_dir("zero-touch-expired-rejoin-b");

        let insecure_http = insecure_https_client()?;
        let mut node_a = start_zero_touch_server(&bind_a, &data_a).await?;
        let mut node_b = start_zero_touch_server(&bind_b, &data_b).await?;

        let result = async {
            let start_cluster_response =
                setup_start_cluster(&insecure_http, &bind_a, admin_password).await?;
            wait_for_runtime_admin_surface(&insecure_http, &bind_a).await?;
            let admin_cookie_a =
                admin_login_cookie(&insecure_http, &bind_a, admin_password).await?;

            let first_join_request = setup_generate_join_request(&insecure_http, &bind_b).await?;
            let node_id = first_join_request
                .get("node_id")
                .and_then(|value| value.as_str())
                .context("first join request missing node_id")?
                .to_string();
            let cluster_id = start_cluster_response
                .get("cluster_id")
                .and_then(|value| value.as_str())
                .context("start cluster response missing cluster_id")?
                .to_string();

            let initial_package = issue_node_enrollment_from_join_request_with_cookie(
                &insecure_http,
                &bind_a,
                &admin_cookie_a,
                &first_join_request,
            )
            .await?;
            setup_import_node_enrollment(&insecure_http, &bind_b, admin_password, &initial_package)
                .await?;
            wait_for_runtime_admin_surface(&insecure_http, &bind_b).await?;

            stop_server(&mut node_b).await;
            replace_runtime_internal_certificate_with_expired_one(
                &data_b
                    .join("managed")
                    .join("runtime")
                    .join("node-enrollment.json"),
                &data_a.join("managed").join("signer").join("cluster-ca.pem"),
                &data_a.join("managed").join("signer").join("cluster-ca.key"),
            )?;

            node_b = start_zero_touch_server(&bind_b, &data_b).await?;

            let recovery_status: serde_json::Value = serde_json::from_str(
                &fs::read_to_string(data_b.join("managed").join("setup-state.json"))
                    .context("failed reading recovered node setup-state.json")?,
            )
            .context("failed parsing recovered node setup-state.json")?;
            assert_eq!(
                recovery_status
                    .get("state")
                    .and_then(|value| value.as_str()),
                Some("recovery")
            );
            assert_eq!(
                recovery_status
                    .get("node_id")
                    .and_then(|value| value.as_str()),
                Some(node_id.as_str())
            );
            assert_eq!(
                recovery_status
                    .get("cluster_id")
                    .and_then(|value| value.as_str()),
                Some(cluster_id.as_str())
            );

            let start_cluster_response = insecure_http
                .post(format!("https://{bind_b}/setup/start-cluster"))
                .json(&serde_json::json!({
                    "admin_password": admin_password,
                    "public_origin": format!("https://{bind_b}"),
                }))
                .send()
                .await?;
            assert_eq!(start_cluster_response.status(), StatusCode::CONFLICT);

            let rejoin_request = setup_generate_join_request(&insecure_http, &bind_b).await?;
            assert_eq!(
                rejoin_request
                    .get("node_id")
                    .and_then(|value| value.as_str()),
                Some(node_id.as_str())
            );

            let rejoin_package = issue_node_enrollment_from_join_request_with_cookie(
                &insecure_http,
                &bind_a,
                &admin_cookie_a,
                &rejoin_request,
            )
            .await?;
            let import_response = setup_import_node_enrollment(
                &insecure_http,
                &bind_b,
                admin_password,
                &rejoin_package,
            )
            .await?;
            assert_eq!(
                import_response
                    .get("node_id")
                    .and_then(|value| value.as_str()),
                Some(node_id.as_str())
            );
            assert_eq!(
                import_response
                    .get("cluster_id")
                    .and_then(|value| value.as_str()),
                Some(cluster_id.as_str())
            );

            wait_for_runtime_admin_surface(&insecure_http, &bind_b).await?;
            let admin_cookie_b =
                admin_login_cookie(&insecure_http, &bind_b, admin_password).await?;
            let session: serde_json::Value = insecure_http
                .get(format!("https://{bind_b}/auth/admin/session"))
                .header(reqwest::header::COOKIE, &admin_cookie_b)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            assert_eq!(
                session
                    .get("authenticated")
                    .and_then(|value| value.as_bool()),
                Some(true)
            );

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut node_a).await;
        stop_server(&mut node_b).await;
        let _ = fs::remove_dir_all(&data_a);
        let _ = fs::remove_dir_all(&data_b);

        result
    }

    #[tokio::test]
    async fn zero_touch_managed_rendezvous_failover_promotes_second_node_and_keeps_relay_clients_working()
    -> Result<()> {
        let bind_a = "127.0.0.1:19150";
        let bind_b = "127.0.0.1:19151";
        let rendezvous_bind = "127.0.0.1:20150";
        let rendezvous_url = format!("https://{rendezvous_bind}");
        let admin_password = "correct horse battery staple";
        let failover_passphrase = "managed rendezvous failover secret";

        let data_a = fresh_data_dir("zero-touch-rendezvous-failover-a");
        let data_b = fresh_data_dir("zero-touch-rendezvous-failover-b");
        let client_dir = fresh_data_dir("zero-touch-rendezvous-failover-client");

        let insecure_http = insecure_https_client()?;
        let mut node_a = start_zero_touch_server(bind_a, &data_a).await?;
        let mut node_b = start_zero_touch_server(bind_b, &data_b).await?;

        let result = async {
            setup_start_cluster(&insecure_http, bind_a, admin_password).await?;
            wait_for_runtime_admin_surface(&insecure_http, bind_a).await?;
            let admin_cookie_a = admin_login_cookie(&insecure_http, bind_a, admin_password).await?;

            let join_request = setup_generate_join_request(&insecure_http, bind_b).await?;
            let target_node_id = join_request
                .get("node_id")
                .and_then(|value| value.as_str())
                .context("join request missing node_id")?
                .to_string();

            let enrollment_package = issue_node_enrollment_from_join_request_with_cookie(
                &insecure_http,
                bind_a,
                &admin_cookie_a,
                &join_request,
            )
            .await?;
            setup_import_node_enrollment(
                &insecure_http,
                bind_b,
                admin_password,
                &enrollment_package,
            )
            .await?;
            wait_for_runtime_admin_surface(&insecure_http, bind_b).await?;
            let admin_cookie_b = admin_login_cookie(&insecure_http, bind_b, admin_password).await?;

            let promotion_package = export_managed_control_plane_promotion_with_cookie(
                &insecure_http,
                bind_a,
                &admin_cookie_a,
                failover_passphrase,
                &target_node_id,
                &rendezvous_url,
            )
            .await?;
            let import_report = import_managed_control_plane_promotion_with_cookie(
                &insecure_http,
                bind_b,
                &admin_cookie_b,
                failover_passphrase,
                &promotion_package,
                rendezvous_bind,
            )
            .await?;
            assert_eq!(
                import_report
                    .get("restart_required")
                    .and_then(|value| value.as_bool()),
                Some(true)
            );

            stop_server(&mut node_a).await;
            stop_server(&mut node_b).await;
            node_b = start_zero_touch_server(bind_b, &data_b).await?;

            wait_for_runtime_admin_surface(&insecure_http, bind_b).await?;
            let managed_rendezvous_http = managed_runtime_mtls_client_from_data_dir(&data_b)?;
            wait_for_url_status_with_client(
                &managed_rendezvous_http,
                &format!("{rendezvous_url}/health"),
                StatusCode::OK,
                120,
            )
            .await?;
            let admin_cookie_b = admin_login_cookie(&insecure_http, bind_b, admin_password).await?;

            let bootstrap = issue_bootstrap_bundle_with_cookie(
                &insecure_http,
                bind_b,
                &admin_cookie_b,
                Some("relay-after-failover"),
                Some(3600),
            )
            .await?;
            let bootstrap_path = client_dir.join("relay-after-failover.bootstrap.json");
            bootstrap.write_to_path(&bootstrap_path)?;
            let bootstrap_arg = bootstrap_path.to_string_lossy().into_owned();

            let client_identity_path = client_dir.join("relay-after-failover.identity.json");
            let client_identity_arg = client_identity_path.to_string_lossy().into_owned();

            let enroll_output = run_cli(&[
                "--bootstrap-file",
                bootstrap_arg.as_str(),
                "--client-identity-file",
                client_identity_arg.as_str(),
                "enroll",
                "--label",
                "relay-after-failover",
            ])
            .await?;
            assert!(
                enroll_output.contains("enrolled device"),
                "unexpected enroll output: {enroll_output}"
            );

            let mut relay_only_bootstrap = bootstrap.clone();
            for endpoint in &mut relay_only_bootstrap.direct_endpoints {
                if endpoint.usage == Some(client_sdk::BootstrapEndpointUse::PublicApi) {
                    endpoint.url = "http://127.0.0.1:9".to_string();
                }
            }
            let relay_only_bootstrap_path =
                client_dir.join("relay-only-after-failover.bootstrap.json");
            relay_only_bootstrap.write_to_path(&relay_only_bootstrap_path)?;
            let relay_only_bootstrap_arg = relay_only_bootstrap_path.to_string_lossy().into_owned();

            let put_output = run_cli(&[
                "--bootstrap-file",
                relay_only_bootstrap_arg.as_str(),
                "--client-identity-file",
                client_identity_arg.as_str(),
                "put",
                "relay-failover-key",
                "payload-via-promoted-rendezvous",
            ])
            .await?;
            assert!(
                put_output.contains("stored 'relay-failover-key'"),
                "unexpected put output after failover: {put_output}"
            );

            for _ in 0..120 {
                if let Ok(output) = run_cli(&[
                    "--bootstrap-file",
                    relay_only_bootstrap_arg.as_str(),
                    "--client-identity-file",
                    client_identity_arg.as_str(),
                    "get",
                    "relay-failover-key",
                ])
                .await
                    && output.trim() == "payload-via-promoted-rendezvous"
                {
                    return Ok::<(), anyhow::Error>(());
                }
                sleep(Duration::from_millis(250)).await;
            }

            bail!("relay-only client did not recover through the promoted managed rendezvous host");
        }
        .await;

        stop_server(&mut node_a).await;
        stop_server(&mut node_b).await;
        let _ = fs::remove_dir_all(&data_a);
        let _ = fs::remove_dir_all(&data_b);
        let _ = fs::remove_dir_all(&client_dir);

        result
    }

    #[tokio::test]
    async fn maintenance_cleanup_removes_orphans_and_keeps_live_data() -> Result<()> {
        let bind = "127.0.0.1:19102";
        let mut fixture = start_authenticated_cluster_fixture(
            bind,
            "maintenance-cleanup",
            "maintenance-cleanup-client",
        )
        .await?;
        let client = reqwest::Client::new();

        let result = async {
            fixture
                .http
                .request(Method::PUT, "/store/live-key")?
                .body("live-payload")
                .send()
                .await?
                .error_for_status()?;

            let orphan_chunk_bytes = b"orphan-chunk-payload";
            let orphan_chunk_hash = blake3::hash(orphan_chunk_bytes).to_hex().to_string();
            let orphan_chunk_dir = fixture
                .data_dir
                .join("chunks")
                .join(&orphan_chunk_hash[0..2]);
            fs::create_dir_all(&orphan_chunk_dir)?;
            fs::write(
                orphan_chunk_dir.join(&orphan_chunk_hash),
                orphan_chunk_bytes,
            )?;

            let orphan_manifest = serde_json::json!({
                "key": "orphan-key",
                "total_size_bytes": orphan_chunk_bytes.len(),
                "chunks": [
                    {
                        "hash": orphan_chunk_hash.clone(),
                        "size_bytes": orphan_chunk_bytes.len()
                    }
                ]
            });

            let orphan_manifest_bytes = serde_json::to_vec_pretty(&orphan_manifest)?;
            let orphan_manifest_hash = blake3::hash(&orphan_manifest_bytes).to_hex().to_string();
            fs::write(
                fixture
                    .data_dir
                    .join("manifests")
                    .join(format!("{orphan_manifest_hash}.json")),
                orphan_manifest_bytes,
            )?;

            let cleanup_response = client
                .post(format!(
                    "{}/maintenance/cleanup?retention_secs=0&dry_run=false&approve=true",
                    fixture.http.base_url
                ))
                .header("x-berrykeep-admin-token", TEST_ADMIN_TOKEN)
                .send()
                .await?
                .error_for_status()?;

            let cleanup_report: serde_json::Value = cleanup_response.json().await?;
            assert!(
                cleanup_report
                    .get("deleted_manifests")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(0)
                    >= 1,
                "expected at least one orphan manifest to be deleted"
            );
            assert!(
                cleanup_report
                    .get("deleted_chunks")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(0)
                    >= 1,
                "expected at least one orphan chunk to be deleted"
            );

            let live_payload = fixture
                .http
                .request(Method::GET, "/store/live-key")?
                .send()
                .await?
                .error_for_status()?
                .text()
                .await?;
            assert_eq!(live_payload, "live-payload");

            let orphan_manifest_still_exists = fixture
                .data_dir
                .join("manifests")
                .join(format!("{orphan_manifest_hash}.json"))
                .exists();
            assert!(
                !orphan_manifest_still_exists,
                "orphan manifest should be removed"
            );

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut fixture.server).await;
        let _ = fs::remove_dir_all(&fixture.data_dir);
        let _ = fs::remove_dir_all(&fixture.client_dir);
        result
    }

    #[tokio::test]
    async fn bootstrap_claim_enrollment_succeeds_via_relay_with_auth_required_node() -> Result<()> {
        let rendezvous_bind = "127.0.0.1:19220";
        let bind = "127.0.0.1:19221";
        let cluster_id = "11111111-1111-7111-8111-111111111120";
        let node_id = "00000000-0000-0000-0000-000000000920";
        let admin_token = "claim-relay-secret";

        let rendezvous_url = format!("http://{rendezvous_bind}");
        let base_url = format!("http://{bind}");
        let data_dir = fresh_data_dir("bootstrap-claim-relay-auth-node");
        let client_dir = fresh_data_dir("bootstrap-claim-relay-auth-client");

        let node_env = [
            ("BERRYKEEP_CLUSTER_ID", cluster_id),
            ("BERRYKEEP_RENDEZVOUS_URLS", rendezvous_url.as_str()),
            ("BERRYKEEP_RELAY_MODE", "fallback"),
            ("BERRYKEEP_ADMIN_TOKEN", admin_token),
            ("BERRYKEEP_REQUIRE_CLIENT_AUTH", "true"),
            ("BERRYKEEP_PUBLIC_PEER_API_ENABLED", "true"),
        ];

        let mut rendezvous = start_rendezvous_service(rendezvous_bind).await?;
        let mut node = start_open_server_with_env(bind, &data_dir, node_id, 1, &node_env).await?;
        let http = reqwest::Client::new();

        let result = async {
            wait_for_rendezvous_registered_endpoints(&rendezvous_url, 1, 120).await?;

            let issued = issue_bootstrap_claim(
                &http,
                &base_url,
                admin_token,
                Some("claim-relay-cli"),
                Some(3600),
                None,
            )
            .await?;
            issued.validate()?;

            let claim_path = client_dir.join("claim-relay.claim.json");
            fs::write(&claim_path, issued.bootstrap_claim.to_json_pretty()?)
                .context("failed writing bootstrap claim json")?;
            let claim_arg = claim_path.to_string_lossy().into_owned();

            let client_identity_path = client_dir.join("claim-relay.identity.json");
            let client_identity_arg = client_identity_path.to_string_lossy().into_owned();

            let enroll_output = run_cli(&[
                "--bootstrap-file",
                claim_arg.as_str(),
                "--client-identity-file",
                client_identity_arg.as_str(),
                "enroll",
                "--label",
                "claim-relay-cli",
            ])
            .await?;
            assert!(
                enroll_output.contains("enrolled device"),
                "unexpected enroll output: {enroll_output}"
            );
            assert!(
                client_identity_path.exists(),
                "expected client identity file to be written after claim enrollment"
            );

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut rendezvous).await;
        stop_server(&mut node).await;
        let _ = fs::remove_dir_all(&data_dir);
        let _ = fs::remove_dir_all(&client_dir);

        result
    }

    #[tokio::test]
    async fn bootstrap_claim_enrolled_client_roundtrips_with_auth_required_node() -> Result<()> {
        let rendezvous_bind = "127.0.0.1:19225";
        let bind = "127.0.0.1:19226";
        let cluster_id = "11111111-1111-7111-8111-111111111126";
        let node_id = "00000000-0000-0000-0000-000000000926";
        let admin_token = "claim-roundtrip-secret";

        let rendezvous_url = format!("http://{rendezvous_bind}");
        let base_url = format!("http://{bind}");
        let data_dir = fresh_data_dir("bootstrap-claim-roundtrip-auth-node");
        let client_dir = fresh_data_dir("bootstrap-claim-roundtrip-auth-client");

        let node_env = [
            ("BERRYKEEP_CLUSTER_ID", cluster_id),
            ("BERRYKEEP_RENDEZVOUS_URLS", rendezvous_url.as_str()),
            ("BERRYKEEP_RELAY_MODE", "fallback"),
            ("BERRYKEEP_ADMIN_TOKEN", admin_token),
            ("BERRYKEEP_REQUIRE_CLIENT_AUTH", "true"),
            ("BERRYKEEP_PUBLIC_PEER_API_ENABLED", "true"),
        ];

        let mut rendezvous = start_rendezvous_service(rendezvous_bind).await?;
        let mut node = start_open_server_with_env(bind, &data_dir, node_id, 1, &node_env).await?;
        let http = reqwest::Client::new();

        let result = async {
            wait_for_rendezvous_registered_endpoints(&rendezvous_url, 1, 120).await?;

            let enrolled = issue_bootstrap_claim_and_enroll_client(
                &http,
                &base_url,
                admin_token,
                &client_dir,
                "claim-roundtrip.claim.json",
                "claim-roundtrip.bootstrap.json",
                Some("claim-roundtrip-client"),
                Some(3600),
                None,
            )
            .await?;
            let client = enrolled.build_client_async().await?;
            let key = "claim-roundtrip.txt";
            let payload = Bytes::from_static(b"hello from claim-enrolled client");

            client.put(key, payload.clone()).await?;
            let fetched = client.get(key).await?;
            assert_eq!(fetched, payload);

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut rendezvous).await;
        stop_server(&mut node).await;
        let _ = fs::remove_dir_all(&data_dir);
        let _ = fs::remove_dir_all(&client_dir);

        result
    }

    #[tokio::test]
    async fn bootstrap_claim_enrollment_fails_when_node_not_registered_at_rendezvous() -> Result<()>
    {
        // PresenceRegistry has no TTL — entries are never evicted when a node disconnects.
        // Instead of stopping the node and waiting for deregistration (which never happens),
        // we redirect the claim's rendezvous URL to a fresh rendezvous that has no nodes,
        // which reliably produces the "not currently connected to rendezvous" error.
        let rendezvous_bind = "127.0.0.1:19222";
        let empty_rendezvous_bind = "127.0.0.1:19224";
        let bind = "127.0.0.1:19223";
        let cluster_id = "11111111-1111-7111-8111-111111111121";
        let node_id = "00000000-0000-0000-0000-000000000921";
        let admin_token = "claim-offline-secret";

        let rendezvous_url = format!("http://{rendezvous_bind}");
        let empty_rendezvous_url = format!("http://{empty_rendezvous_bind}");
        let base_url = format!("http://{bind}");
        let data_dir = fresh_data_dir("bootstrap-claim-offline-node");
        let client_dir = fresh_data_dir("bootstrap-claim-offline-client");

        let node_env = [
            ("BERRYKEEP_CLUSTER_ID", cluster_id),
            ("BERRYKEEP_RENDEZVOUS_URLS", rendezvous_url.as_str()),
            ("BERRYKEEP_RELAY_MODE", "fallback"),
            ("BERRYKEEP_ADMIN_TOKEN", admin_token),
            ("BERRYKEEP_REQUIRE_CLIENT_AUTH", "true"),
            ("BERRYKEEP_PUBLIC_PEER_API_ENABLED", "true"),
        ];

        let mut rendezvous = start_rendezvous_service(rendezvous_bind).await?;
        let mut empty_rendezvous = start_rendezvous_service(empty_rendezvous_bind).await?;
        let mut node = start_open_server_with_env(bind, &data_dir, node_id, 1, &node_env).await?;
        let http = reqwest::Client::new();

        let result = async {
            wait_for_rendezvous_registered_endpoints(&rendezvous_url, 1, 120).await?;

            let issued = issue_bootstrap_claim(
                &http,
                &base_url,
                admin_token,
                Some("claim-offline-cli"),
                Some(3600),
                None,
            )
            .await?;
            issued.validate()?;

            // Redirect the claim's rendezvous URL to the empty rendezvous, which has no
            // nodes registered. The claim JSON uses the short wire key "r" for rendezvous_urls.
            let mut claim_json: serde_json::Value =
                serde_json::from_str(&issued.bootstrap_claim.to_json_pretty()?)
                    .context("failed to parse claim json for tampering")?;
            claim_json["r"] = serde_json::json!([format!("{empty_rendezvous_url}/")]);
            let tampered_claim_path = client_dir.join("claim-offline.claim.json");
            fs::write(
                &tampered_claim_path,
                serde_json::to_string_pretty(&claim_json)
                    .context("failed to re-serialize tampered claim")?,
            )
            .context("failed writing tampered claim json")?;
            let claim_arg = tampered_claim_path.to_string_lossy().into_owned();

            let client_identity_path = client_dir.join("claim-offline.identity.json");
            let client_identity_arg = client_identity_path.to_string_lossy().into_owned();

            let enroll_result = run_cli(&[
                "--bootstrap-file",
                claim_arg.as_str(),
                "--client-identity-file",
                client_identity_arg.as_str(),
                "enroll",
                "--label",
                "claim-offline-cli",
            ])
            .await;

            let err = enroll_result
                .err()
                .context("expected enrollment to fail but it succeeded")?
                .to_string();
            assert!(
                err.contains("not currently connected to rendezvous"),
                "expected 'not currently connected to rendezvous' error, got: {err}"
            );

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut rendezvous).await;
        stop_server(&mut empty_rendezvous).await;
        stop_server(&mut node).await;
        let _ = fs::remove_dir_all(&data_dir);
        let _ = fs::remove_dir_all(&client_dir);

        result
    }

    #[tokio::test]
    async fn rendezvous_mesh_reports_connected_peers_and_reflexive_candidates() -> Result<()> {
        let rendezvous_bind_a = "127.0.0.1:19260";
        let rendezvous_bind_b = "127.0.0.1:19261";
        let bind = "127.0.0.1:19262";
        let node_id = "00000000-0000-0000-0000-000000000962";
        let rendezvous_url_a = format!("http://{rendezvous_bind_a}");
        let rendezvous_url_b = format!("http://{rendezvous_bind_b}");
        let data_dir = fresh_data_dir("rendezvous-mesh-reflexive-node");
        let localhost_internal_url = localhost_internal_base_url_from_public_bind(bind)?;
        let expected_reflexive_endpoint = internal_base_url_from_public_bind(bind)?;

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
        let mut node = start_open_server_with_env(bind, &data_dir, node_id, 1, &node_env).await?;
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

            let mesh: serde_json::Value = http
                .get(format!("{rendezvous_url_a}/control/mesh"))
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            assert!(
                mesh.get("endpoint_statuses")
                    .and_then(|value| value.as_array())
                    .is_some_and(|statuses| {
                        statuses.iter().any(|status| {
                            status.get("url").and_then(|value| value.as_str())
                                == Some(rendezvous_url_b.as_str())
                                && status.get("status").and_then(|value| value.as_str())
                                    == Some("connected")
                        })
                    }),
                "expected mesh status to report {rendezvous_url_b} as connected: {mesh:#}"
            );

            let presence: serde_json::Value = http
                .get(format!("{rendezvous_url_a}/control/presence"))
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            let reflexive_candidate = presence
                .get("entries")
                .and_then(|value| value.as_array())
                .and_then(|entries| entries.first())
                .and_then(|entry| entry.get("registration"))
                .and_then(|registration| registration.get("direct_candidates"))
                .and_then(|value| value.as_array())
                .and_then(|candidates| {
                    candidates.iter().find(|candidate| {
                        candidate.get("endpoint").and_then(|value| value.as_str())
                            == Some(expected_reflexive_endpoint.as_str())
                    })
                })
                .context("reflexive candidate missing from presence payload")?;
            assert_eq!(
                reflexive_candidate
                    .get("kind")
                    .and_then(|value| value.as_str()),
                Some("server_reflexive")
            );

            Ok::<(), anyhow::Error>(())
        }
        .await;

        stop_server(&mut rendezvous_a).await;
        stop_server(&mut rendezvous_b).await;
        stop_server(&mut node).await;
        let _ = fs::remove_dir_all(&data_dir);

        result
    }
}
