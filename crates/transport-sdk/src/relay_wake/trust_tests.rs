use super::*;
use crate::rendezvous::{RendezvousClientConfig, RendezvousControlClient};
use rcgen::{BasicConstraints, Certificate, CertificateParams, IsCa, Issuer, KeyPair};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio_rustls::TlsAcceptor;
use uuid::Uuid;

const FIXTURE_DIR_ENV: &str = "BERRYKEEP_RELAY_WAKE_TRUST_TEST_DIR";

#[derive(Serialize, Deserialize)]
struct TlsFixture {
    server_certificate: String,
    server_key: String,
    private_ca: String,
}

fn test_ca() -> (Certificate, Issuer<'static, KeyPair>) {
    let key = KeyPair::generate().unwrap();
    let mut params = CertificateParams::new(Vec::new()).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let certificate = params.self_signed(&key).unwrap();
    (certificate, Issuer::new(params, key))
}

#[test]
fn public_wake_api_keeps_private_ca_scope() {
    if let Some(directory) = std::env::var_os(FIXTURE_DIR_ENV) {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                tokio::time::timeout(
                    Duration::from_secs(15),
                    check_wake_trust(Path::new(&directory)),
                )
                .await
                .expect("wake trust regression must complete");
            });
        return;
    }

    // A subprocess gives this test its own platform trust store and cache without
    // mutating process-wide certificate environment variables in parallel tests.
    let directory = std::env::temp_dir().join(format!("berrykeep-wake-trust-{}", Uuid::new_v4()));
    std::fs::create_dir(&directory).unwrap();
    let (platform_ca, issuer) = test_ca();
    let server_key = KeyPair::generate().unwrap();
    let server_certificate = CertificateParams::new(vec!["localhost".to_owned()])
        .unwrap()
        .signed_by(&server_key, &issuer)
        .unwrap();
    let fixture = TlsFixture {
        server_certificate: server_certificate.pem(),
        server_key: server_key.serialize_pem(),
        private_ca: test_ca().0.pem(),
    };
    std::fs::write(directory.join("platform-ca.pem"), platform_ca.pem()).unwrap();
    std::fs::write(
        directory.join("fixture.json"),
        serde_json::to_vec(&fixture).unwrap(),
    )
    .unwrap();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "relay_wake::trust_tests::public_wake_api_keeps_private_ca_scope",
            "--nocapture",
        ])
        .env(FIXTURE_DIR_ENV, &directory)
        .env("SSL_CERT_FILE", directory.join("platform-ca.pem"))
        .env_remove("SSL_CERT_DIR")
        .output()
        .unwrap();
    let completed = directory.join("completed").exists();
    std::fs::remove_dir_all(&directory).unwrap();
    assert!(
        output.status.success() && completed,
        "wake trust subprocess failed:\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

async fn check_wake_trust(directory: &Path) {
    let fixture: TlsFixture =
        serde_json::from_slice(&std::fs::read(directory.join("fixture.json")).unwrap()).unwrap();
    let _ = rustls::crypto::ring::default_provider().install_default();
    let tls = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(
            vec![CertificateDer::from_pem_slice(fixture.server_certificate.as_bytes()).unwrap()],
            PrivateKeyDer::from_pem_slice(fixture.server_key.as_bytes()).unwrap(),
        )
        .unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(tls));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!(
        "https://localhost:{}",
        listener.local_addr().unwrap().port()
    );
    let server = tokio::spawn(async move {
        loop {
            let (tcp, _) = listener.accept().await.unwrap();
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                let Ok(tls) = acceptor.accept(tcp).await else {
                    return;
                };
                let mut websocket = tokio_tungstenite::accept_async(tls).await.unwrap();
                let message = websocket.next().await.unwrap().unwrap();
                assert!(matches!(
                    serde_json::from_str::<RelayWakeControlMessage>(message.to_text().unwrap())
                        .unwrap(),
                    RelayWakeControlMessage::Register { .. }
                ));
                websocket
                    .send(Message::Text(
                        serde_json::to_string(&RelayWakeControlMessage::Registered).unwrap(),
                    ))
                    .await
                    .unwrap();
            });
        }
    });
    let registration = RelayWakeRegistration {
        cluster_id: Uuid::new_v4(),
        target: PeerIdentity::Node(Uuid::new_v4()),
        session_kind: RelayTunnelSessionKind::MultiplexTransport,
    };
    let public_result = RelayWakeClient::connect(
        &base_url,
        Some(&fixture.private_ca),
        None,
        registration.clone(),
    )
    .await;
    assert!(
        public_result.is_err(),
        "the public wake API must reject a platform-only issuer when a private CA is supplied"
    );
    let configured = RendezvousControlClient::new(
        RendezvousClientConfig {
            cluster_id: registration.cluster_id,
            rendezvous_urls: vec![base_url],
            heartbeat_interval_secs: 30,
        },
        Some(&fixture.private_ca),
        None,
    )
    .unwrap();
    configured
        .connect_relay_wake(&registration)
        .await
        .expect("a configured rendezvous may opt into mixed platform/private trust");
    server.abort();
    std::fs::write(directory.join("completed"), b"ok").unwrap();
}
