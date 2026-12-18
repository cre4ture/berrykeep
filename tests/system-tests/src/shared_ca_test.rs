use crate::framework::*;
use crate::managed_cluster_test_support::*;
use anyhow::{Context, Result, bail};
use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tokio::time::sleep;
use transport_sdk::NodeEnrollmentPackage;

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
