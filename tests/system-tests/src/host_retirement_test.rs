use crate::framework::*;
use anyhow::{Context, Result, bail};
use reqwest::{Client, StatusCode};
use serde_json::Value;
use std::time::{Duration, Instant};
use tokio::time::sleep;
use uuid::Uuid;

async fn wait_for_json(
    http: &Client,
    url: &str,
    label: &str,
    condition: impl Fn(&Value) -> bool,
) -> Result<Value> {
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut last = Value::Null;
    while Instant::now() < deadline {
        if let Ok(response) = http
            .get(url)
            .header("x-berrykeep-admin-token", TEST_ADMIN_TOKEN)
            .send()
            .await
            && response.status().is_success()
            && let Ok(value) = response.json::<Value>().await
        {
            if condition(&value) {
                return Ok(value);
            }
            last = value;
        }
        sleep(Duration::from_millis(100)).await;
    }
    bail!("{label} did not converge at {url}; last response: {last}")
}

async fn assert_host_excluded(http: &Client, base: &str, node_id: &str, key: &str) -> Result<()> {
    wait_for_json(
        http,
        &format!("{base}/cluster/nodes"),
        "host removal",
        |nodes| {
            nodes
                .as_array()
                .is_some_and(|nodes| nodes.iter().all(|node| node["node_id"] != node_id))
        },
    )
    .await?;
    let placement: Value = http
        .get(format!("{base}/cluster/placement/{key}"))
        .header("x-berrykeep-admin-token", TEST_ADMIN_TOKEN)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert!(
        !placement["selected_nodes"]
            .as_array()
            .context("placement nodes missing")?
            .iter()
            .any(|id| id == node_id)
    );
    let plan: Value = http
        .get(format!("{base}/cluster/replication/plan"))
        .header("x-berrykeep-admin-token", TEST_ADMIN_TOKEN)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    for item in plan["items"]
        .as_array()
        .context("replication plan items missing")?
    {
        for field in [
            "desired_nodes",
            "current_nodes",
            "missing_nodes",
            "extra_nodes",
        ] {
            assert!(
                !item[field]
                    .as_array()
                    .context("replication plan node list missing")?
                    .iter()
                    .any(|id| id == node_id),
                "retired host remains in {field}: {item}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn permanent_host_retirement_survives_origin_loss_restarts_and_old_identity_return()
-> Result<()> {
    let env = [
        ("BERRYKEEP_ADMIN_TOKEN", TEST_ADMIN_TOKEN),
        ("BERRYKEEP_AUTONOMOUS_HEARTBEAT_ENABLED", "true"),
        ("BERRYKEEP_AUTONOMOUS_HEARTBEAT_INTERVAL_SECS", "1"),
        ("BERRYKEEP_REPLICA_VIEW_SYNC_INTERVAL_SECS", "1"),
        ("BERRYKEEP_REPLICATION_REPAIR_ENABLED", "true"),
        ("BERRYKEEP_AUTONOMOUS_REPLICATION_ON_PUT_ENABLED", "true"),
    ];
    let http = Client::builder().timeout(Duration::from_secs(5)).build()?;
    let ids: Vec<_> = (0..4).map(|_| Uuid::new_v4().to_string()).collect();
    let dirs: Vec<_> = (0..4)
        .map(|index| fresh_data_dir(&format!("host-retirement-{index}")))
        .collect();
    let mut binds = Vec::new();
    let mut servers = Vec::new();
    for index in 0..4 {
        let bind = find_available_bind_addr()?;
        servers.push(
            start_open_server_with_env_options(
                &bind,
                &dirs[index],
                &ids[index],
                3,
                None,
                Some(2),
                &env,
            )
            .await?,
        );
        binds.push(bind);
    }
    let bases: Vec<_> = binds.iter().map(|bind| format!("http://{bind}")).collect();
    let result = async {
        for origin in 0..4 {
            for peer in 0..4 {
                if origin != peer { register_advertised_node(&http, &bases[origin], &ids[peer], &bases[peer]).await?; }
            }
        }
        let internal_a = internal_base_url_from_public_bind(&binds[0])?;
        let mtls_a = mtls_client_for_node_id(&ids[0])?;
        wait_for_json(&mtls_a, &format!("{internal_a}/cluster/membership/retirements"), "protocol negotiation", |page| {
            page["records"].as_array().is_some_and(|records| ids.iter().all(|id| records.iter().any(|record| record["kind"] == "supports" && record["node_id"] == *id)))
        }).await?;
        let mut key = None;
        for index in 0..32 {
            let candidate = format!("host-retirement-{index}");
            let placement: Value = http.get(format!("{}/cluster/placement/{candidate}", bases[0])).header("x-berrykeep-admin-token", TEST_ADMIN_TOKEN).send().await?.error_for_status()?.json().await?;
            // Repair counts the write origin's existing copy toward the replica
            // factor. Select a placement containing both it and the failed host
            // so that host is guaranteed to receive one of the remaining copies.
            if placement["selected_nodes"].as_array().is_some_and(|nodes| [0, 3].iter().all(|index| nodes.iter().any(|id| id == &ids[*index]))) { key = Some(candidate); break; }
        }
        let key = key.context("no placement key selected the future retired host")?;
        let payload = "replicated data survives permanent host retirement";
        http.put(format!("{}/store/{key}", bases[0])).body(payload).send().await?.error_for_status()?;
        let internal_d = internal_base_url_from_public_bind(&binds[3])?;
        wait_for_json(&mtls_a, &format!("{internal_d}/cluster/availability/subjects/local"), "initial durable replica", |view| {
            view["subjects"].as_array().is_some_and(|subjects| subjects.iter().any(|subject| subject == &key))
        }).await?;

        servers[2].stop().await?; // A disconnected survivor.
        servers[3].force_stop().await?; // The permanently failed target.
        // Admission and liveness are independent: an online peer awaiting
        // membership can already be absent from the admitted online count.
        wait_for_json(&http, &format!("{}/cluster/nodes", bases[0]), "stopped hosts marked offline", |value| {
            value.as_array().is_some_and(|nodes| ids[2..].iter().all(|id| {
                nodes.iter().any(|node| node["node_id"] == *id && node["status"] == "offline")
            }))
        }).await?;
        let response = http.post(format!("{}/api/v1/auth/cluster/nodes/{}/retire", bases[0], ids[3]))
            .header("x-berrykeep-admin-token", TEST_ADMIN_TOKEN)
            .json(&serde_json::json!({ "confirm_node_id": ids[3], "reason": "Machine permanently lost", "idempotency_key": Uuid::new_v4().to_string() }))
            .send().await?;
        let status = response.status();
        let operation: Value = response.json().await?;
        assert_eq!(status, StatusCode::ACCEPTED, "{operation}");
        let operation_id = operation["retirement"]["retirement_id"].as_str().context("retirement operation ID missing")?;
        let operation_path = format!("/api/v1/auth/cluster/retirements/{operation_id}");
        wait_for_json(&http, &format!("{}{operation_path}", bases[1]), "connected peer application", |value| value["applied_locally"] == true).await?;
        assert_host_excluded(&http, &bases[1], &ids[3], &key).await?;

        // Membership acknowledgment does not imply replica repair has finished.
        // Keep the origin until another surviving host has a durable data copy.
        let internal_b = internal_base_url_from_public_bind(&binds[1])?;
        wait_for_json(&mtls_a, &format!("{internal_b}/cluster/availability/subjects/local"), "surviving durable replica before origin loss", |view| {
            view["subjects"].as_array().is_some_and(|subjects| subjects.iter().any(|subject| subject == &key))
        }).await?;
        servers[0].stop().await?; // Catch-up can no longer depend on the origin.
        servers[2] = start_open_server_with_env_options(&binds[2], &dirs[2], &ids[2], 3, None, Some(2), &env).await?;
        wait_for_json(&http, &format!("{}{operation_path}", bases[2]), "disconnected survivor catch-up", |value| value["applied_locally"] == true).await?;
        wait_for_json(&http, &format!("{}/cluster/status", bases[2]), "survivor admission", |value| value["membership_ready"] == true).await?;
        assert_host_excluded(&http, &bases[2], &ids[3], &key).await?;
        // File metadata and replica repair converge independently of membership.
        wait_for_object_payload(&http, &bases[2], &key, payload, 300).await?;

        // A still-valid certificate and pre-retirement data directory cannot revive the ID.
        servers[3] = start_open_server_with_env_options(&binds[3], &dirs[3], &ids[3], 3, None, Some(2), &env).await?;
        wait_for_json(&http, &format!("{}/cluster/status", bases[3]), "returned host quarantine", |value| value["local_node_retired"] == true && value["membership_ready"] == false).await?;
        assert_eq!(http.get(format!("{}/store/{key}", bases[3])).send().await?.status(), StatusCode::SERVICE_UNAVAILABLE);
        let mtls_d = mtls_client_for_node_id(&ids[3])?;
        assert_eq!(mtls_d.post(format!("{internal_b}/cluster/nodes/{}/heartbeat", ids[3])).json(&serde_json::json!({})).send().await?.status(), StatusCode::GONE);
        assert_host_excluded(&http, &bases[1], &ids[3], &key).await?;
        servers[1].stop().await?;
        servers[1] = start_open_server_with_env_options(&binds[1], &dirs[1], &ids[1], 3, None, Some(2), &env).await?;
        wait_for_json(&http, &format!("{}{operation_path}", bases[1]), "durable survivor restart", |value| value["applied_locally"] == true).await?;
        assert_host_excluded(&http, &bases[1], &ids[3], &key).await?;
        Ok::<(), anyhow::Error>(())
    }.await;
    for server in &mut servers {
        stop_server(server).await;
    }
    for dir in &dirs {
        if result.is_err() {
            for name in ["server-node.stdout.log", "server-node.stderr.log"] {
                let log = std::fs::read_to_string(dir.join(name)).unwrap_or_default();
                let tail = log.lines().rev().take(40).collect::<Vec<_>>();
                eprintln!(
                    "{}: {}",
                    dir.join(name).display(),
                    tail.into_iter().rev().collect::<Vec<_>>().join("\n")
                );
            }
        }
        let _ = std::fs::remove_dir_all(dir);
    }
    result
}
