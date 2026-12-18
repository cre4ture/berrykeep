use crate::framework::*;
use crate::managed_cluster_test_support::*;
use anyhow::{Context, Result, bail};
use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tokio::time::sleep;
use transport_sdk::NodeEnrollmentPackage;

#[tokio::test]
async fn configured_ca_recovers_after_temporary_certificate_invalidity_without_restart()
-> Result<()> {
    use rcgen::{
        CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair, KeyUsagePurpose, SanType,
    };
    use time::OffsetDateTime;
    use uuid::Uuid;

    let data = fresh_data_dir("shared-ca-clock-recovery");
    let bind = find_available_bind_addr()?;
    let node_id = Uuid::new_v4().to_string();
    let cluster_id = Uuid::new_v4().to_string();
    let now = OffsetDateTime::now_utc();
    let ca_key = KeyPair::generate()?;
    let ca_key_pem = ca_key.serialize_pem();
    let mut ca_params = CertificateParams::new(Vec::new())?;
    ca_params.is_ca = IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    ca_params.not_before = now + time::Duration::hours(1);
    ca_params.not_after = now + time::Duration::days(365);
    let future_ca = ca_params.self_signed(&ca_key)?.pem();
    let issuer = Issuer::from_ca_cert_pem(&future_ca, KeyPair::from_pem(&ca_key_pem)?)?;
    let node_key = KeyPair::generate()?;
    let mut leaf = CertificateParams::new(vec!["localhost".into(), "127.0.0.1".into()])?;
    leaf.not_before = now - time::Duration::hours(1);
    leaf.not_after = now + time::Duration::days(30);
    leaf.extended_key_usages = vec![
        ExtendedKeyUsagePurpose::ClientAuth,
        ExtendedKeyUsagePurpose::ServerAuth,
    ];
    leaf.subject_alt_names.extend([
        SanType::URI(format!("urn:berrykeep:node:{node_id}").try_into()?),
        SanType::URI(format!("urn:berrykeep:cluster:{cluster_id}").try_into()?),
    ]);
    let ca_path = data.join("configured-ca.pem");
    let ca_key_path = data.join("configured-ca.key");
    let cert_path = data.join("configured-node.pem");
    let key_path = data.join("configured-node.key");
    std::fs::write(&ca_path, &future_ca)?;
    std::fs::write(&ca_key_path, &ca_key_pem)?;
    std::fs::write(&cert_path, leaf.signed_by(&node_key, &issuer)?.pem())?;
    std::fs::write(&key_path, node_key.serialize_pem())?;
    let paths = [
        ca_path.display().to_string(),
        ca_key_path.display().to_string(),
        cert_path.display().to_string(),
        key_path.display().to_string(),
    ];
    let env = [
        ("BERRYKEEP_CLUSTER_ID", cluster_id.as_str()),
        ("BERRYKEEP_INTERNAL_TLS_CA_CERT", paths[0].as_str()),
        ("BERRYKEEP_INTERNAL_TLS_CA_KEY", paths[1].as_str()),
        ("BERRYKEEP_INTERNAL_TLS_CERT", paths[2].as_str()),
        ("BERRYKEEP_INTERNAL_TLS_KEY", paths[3].as_str()),
        ("BERRYKEEP_RENDEZVOUS_URLS", "https://127.0.0.1:9"),
        ("BERRYKEEP_RENDEZVOUS_CA_CERT", paths[0].as_str()),
        ("BERRYKEEP_RENDEZVOUS_REGISTRATION_ENABLED", "true"),
        ("BERRYKEEP_RENDEZVOUS_MTLS_REQUIRED", "true"),
        ("BERRYKEEP_GLOBAL_RENDEZVOUS_REGISTRATION_ENABLED", "true"),
    ];
    let mut server = start_open_server_with_env(&bind, &data, &node_id, 1, &env).await?;
    let result = async {
        let http = Client::new();
        let request = json!({
            "node_id": Uuid::new_v4(), "data_dir": data.join("issued"),
            "bind_addr": "127.0.0.1:18443", "public_url": "https://issued.example:18443",
            "internal_bind_addr": "127.0.0.1:19443", "internal_url": "https://issued.example:19443",
            "internal_tls": { "ca_cert_path": "tls/ca.pem", "cert_path": "tls/node.pem", "key_path": "tls/node.key" }
        });
        let issue = || http.post(format!("http://{bind}/auth/node-enrollments/issue"))
            .header("x-berrykeep-admin-token", TEST_ADMIN_TOKEN).json(&request);
        assert_eq!(issue().send().await?.status(), StatusCode::PRECONDITION_FAILED);
        // Updating only the certificate's validity models the clock becoming
        // usable while retaining exactly the configured private key.
        ca_params.not_before = now - time::Duration::hours(1);
        std::fs::write(&ca_path, ca_params.self_signed(&ca_key)?.pem())?;
        let response = issue().send().await?;
        let status = response.status();
        if !status.is_success() { bail!("configured signer did not recover live: {status}: {}", response.text().await?); }
        assert!(!data.join("managed/signer/shared-ca.json").exists());
        Ok::<(), anyhow::Error>(())
    }.await;
    stop_server(&mut server).await;
    let _ = std::fs::remove_dir_all(data);
    result
}

fn enrollment_path(data_dir: &Path) -> PathBuf {
    data_dir.join("managed/runtime/node-enrollment.json")
}

async fn wait_for_shared_ca(data_dir: &Path, expected_ca: &str) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(60);
    while Instant::now() < deadline {
        if let Ok(raw) = std::fs::read(data_dir.join("managed/signer/shared-ca.json"))
            && let Ok(value) = serde_json::from_slice::<Value>(&raw)
            && value["ca_cert_pem"] == expected_ca
            && value["ca_key_pem"]
                .as_str()
                .is_some_and(|key| key.contains("PRIVATE KEY"))
        {
            return Ok(());
        }
        sleep(Duration::from_millis(100)).await;
    }
    bail!(
        "admitted node did not receive shared signing material at {}",
        data_dir.display()
    )
}

async fn register_direct_peer(
    http: &Client,
    bind: &str,
    cookie: &str,
    peer_id: &str,
    peer_bind: &str,
    peer_cookie: &str,
) -> Result<()> {
    let advertised: Vec<Value> = http
        .get(format!("https://{peer_bind}/cluster/nodes"))
        .header(reqwest::header::COOKIE, peer_cookie)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    // Preserve authenticated QUIC endpoint identities as well as HTTPS locators.
    // A restarted last survivor may still be pending and absent from its admitted view.
    let registration = advertised.into_iter().find(|node| node["node_id"] == peer_id)
        .unwrap_or(json!({
            "reachability": { "public_api_url": format!("https://{peer_bind}"), "peer_api_url": internal_base_url_from_public_bind(peer_bind)? },
            "capabilities": { "public_api": true, "peer_api": true },
            "labels": {}, "capacity_bytes": 1_000_000, "free_bytes": 900_000,
        }));
    http.put(format!("https://{bind}/cluster/nodes/{peer_id}"))
        .header(reqwest::header::COOKIE, cookie)
        .json(&registration)
        .send()
        .await?
        .error_for_status()?;
    Ok(())
}

#[tokio::test]
async fn shared_ca_survives_origin_loss_restart_and_admits_another_signer() -> Result<()> {
    let binds: Vec<_> = (0..3)
        .map(|_| find_available_bind_addr())
        .collect::<Result<_>>()?;
    let dirs: Vec<_> = (0..3)
        .map(|index| fresh_data_dir(&format!("shared-ca-{index}")))
        .collect();
    let password = "shared-ca-test-admin-password";
    let http = insecure_https_client()?;
    let mut a = start_zero_touch_server(&binds[0], &dirs[0]).await?;
    let mut b = start_zero_touch_server(&binds[1], &dirs[1]).await?;
    let mut c = start_zero_touch_server(&binds[2], &dirs[2]).await?;
    let result = async {
        setup_start_cluster(&http, &binds[0], password).await?;
        wait_for_runtime_admin_surface(&http, &binds[0]).await?;
        let cookie_a = admin_login_cookie(&http, &binds[0], password).await?;
        let join_b = setup_generate_join_request(&http, &binds[1]).await?;
        let package_b = issue_node_enrollment_from_join_request_with_cookie(
            &http, &binds[0], &cookie_a, &join_b,
        )
        .await?;
        setup_import_node_enrollment(&http, &binds[1], password, &package_b).await?;
        wait_for_runtime_admin_surface(&http, &binds[1]).await?;
        let original = NodeEnrollmentPackage::from_path(&enrollment_path(&dirs[1]))?;
        let root = original
            .bootstrap
            .trust_roots
            .cluster_ca_pem
            .clone()
            .context("missing cluster root")?;
        wait_for_shared_ca(&dirs[1], &root).await?;

        // The CA origin and its embedded rendezvous are both unavailable from here onward.
        stop_server(&mut a).await;
        stop_server(&mut b).await;
        let mut due = NodeEnrollmentPackage::from_path(&enrollment_path(&dirs[1]))?;
        let old_internal_key = due
            .internal_tls_material
            .as_ref()
            .context("missing internal TLS")?
            .key_pem
            .clone();
        let old_public_key = due
            .public_tls_material
            .as_ref()
            .context("missing public TLS")?
            .key_pem
            .clone();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_secs();
        for material in [&mut due.internal_tls_material, &mut due.public_tls_material]
            .into_iter()
            .flatten()
        {
            material.metadata.renew_after_unix = now;
        }
        due.write_to_path(&enrollment_path(&dirs[1]))?;
        b = start_zero_touch_server(&binds[1], &dirs[1]).await?;
        wait_for_runtime_admin_surface(&http, &binds[1]).await?;
        let cookie_b = admin_login_cookie(&http, &binds[1], password).await?;
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let renewed = NodeEnrollmentPackage::from_path(&enrollment_path(&dirs[1]))?;
            if renewed
                .internal_tls_material
                .as_ref()
                .is_some_and(|tls| tls.key_pem != old_internal_key)
                && renewed
                    .public_tls_material
                    .as_ref()
                    .is_some_and(|tls| tls.key_pem != old_public_key)
            {
                assert_eq!(renewed.bootstrap.node_id, original.bootstrap.node_id);
                assert_eq!(renewed.bootstrap.cluster_id, original.bootstrap.cluster_id);
                let status: Value = http
                    .get(format!(
                        "https://{}/auth/node-certificates/status",
                        binds[1]
                    ))
                    .header(reqwest::header::COOKIE, &cookie_b)
                    .send()
                    .await?
                    .error_for_status()?
                    .json()
                    .await?;
                if status["auto_renew"]["last_success_unix"].is_number()
                    && status["auto_renew"]["restart_required"] == false
                {
                    break;
                }
            }
            if Instant::now() >= deadline {
                bail!("last surviving signer did not renew after restart");
            }
            sleep(Duration::from_millis(100)).await;
        }
        let join_c = setup_generate_join_request(&http, &binds[2]).await?;
        let package_c = issue_node_enrollment_from_join_request_with_cookie(
            &http, &binds[1], &cookie_b, &join_c,
        )
        .await?;
        setup_import_node_enrollment(&http, &binds[2], password, &package_c).await?;
        wait_for_runtime_admin_surface(&http, &binds[2]).await?;
        let cookie_c = admin_login_cookie(&http, &binds[2], password).await?;
        // Provide direct discovery independently of the unavailable rendezvous service.
        register_direct_peer(
            &http,
            &binds[1],
            &cookie_b,
            join_c["node_id"].as_str().context("missing C identity")?,
            &binds[2],
            &cookie_c,
        )
        .await?;
        register_direct_peer(
            &http,
            &binds[2],
            &cookie_c,
            &original.bootstrap.node_id.to_string(),
            &binds[1],
            &cookie_b,
        )
        .await?;
        wait_for_shared_ca(&dirs[2], &root).await?;

        let bootstrap = issue_bootstrap_bundle_with_cookie(
            &http,
            &binds[1],
            &cookie_b,
            Some("surviving-signer-client"),
            None,
        )
        .await?;
        let enrollment =
            tokio::task::spawn_blocking(move || bootstrap.enroll_blocking(None, None)).await??;
        assert!(
            enrollment
                .rendezvous_client_identity_pem
                .as_deref()
                .is_some_and(|pem| pem.contains("CERTIFICATE"))
        );
        let response = http
            .post(format!("https://{}/auth/node-certificates/renew", binds[2]))
            .header(reqwest::header::COOKIE, &cookie_c)
            .send()
            .await?;
        assert_eq!(response.status(), StatusCode::OK);
        Ok::<(), anyhow::Error>(())
    }
    .await;
    stop_server(&mut c).await;
    stop_server(&mut b).await;
    stop_server(&mut a).await;
    for directory in dirs {
        let _ = std::fs::remove_dir_all(directory);
    }
    result
}
