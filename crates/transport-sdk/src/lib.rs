pub mod bootstrap;
pub mod bootstrap_claim;
pub mod candidates;
pub mod cluster_registration;
pub mod direct_quic;
pub mod http_connector;
pub mod identity;
pub mod multiplex_transport;
pub mod mux;
pub mod peer;
mod platform_roots;
pub mod relay;
pub mod relay_security;
pub mod relay_tunnel;
pub mod relay_wake;
pub mod rendezvous;
pub mod rendezvous_runtime;
pub mod request_auth;
pub mod session;
pub mod transport_protocol;
pub mod websocket_client;
pub mod ws_stream;

pub use platform_roots::platform_root_certificates;

pub use bootstrap::{
    BootstrapEndpoint, BootstrapEndpointUse, BootstrapMutualTlsMaterial, BootstrapServerTlsFiles,
    BootstrapTlsFiles, BootstrapTlsMaterialMetadata, BootstrapTrustRoots, CLIENT_BOOTSTRAP_VERSION,
    ClientBootstrap, NodeBootstrap, NodeBootstrapMode, NodeEnrollmentPackage, NodeJoinRequest,
    RelayMode,
};
pub use bootstrap_claim::{
    CLIENT_BOOTSTRAP_CLAIM_VERSION, ClientBootstrapClaim, ClientBootstrapClaimIssueResponse,
    ClientBootstrapClaimPublishRequest, ClientBootstrapClaimPublishResponse,
    ClientBootstrapClaimRedeemRequest, ClientBootstrapClaimRedeemResponse,
    ClientBootstrapClaimTrust,
};
pub use candidates::{CandidateKind, ConnectionCandidate, rank_candidates};
pub use cluster_registration::{
    CLUSTER_REGISTRATION_PROTOCOL_VERSION, ClusterRegistrationChallengeRequest,
    ClusterRegistrationChallengeResponse, ClusterRegistrationCompleteRequest,
    ClusterRegistrationProofAlgorithm, ClusterRegistrationRecord,
    ClusterRegistrationRegistryStatus, ClusterSuspendStatus,
    canonical_cluster_registration_proof_message_v1, cluster_ca_fingerprint_sha256,
    cluster_registration_proof_message_v1,
};
pub use direct_quic::{
    DEFAULT_DIRECT_QUIC_ALPN, DirectQuicAcceptedConnection, DirectQuicEndpoint,
    DirectQuicEndpointConfig, DirectQuicEndpointSnapshot, DirectQuicRelayConfig, DirectQuicSession,
    IrohRelayTicketRollover, IrohRelayTicketSet, direct_quic_endpoint_url,
    endpoint_addr_from_candidate, endpoint_id_from_candidate, has_usable_peer_addresses,
    load_or_create_secret_key, read_secret_key_from_path, usable_peer_socket_addrs_from_candidate,
    write_secret_key_to_path,
};

/// Publishes the Android JVM and application context to Iroh before its DNS
/// resolver or endpoint implementation is used.
#[cfg(target_os = "android")]
#[allow(unsafe_code)]
pub unsafe fn install_android_jni_context(
    java_vm: *mut std::ffi::c_void,
    context_jobject: *mut std::ffi::c_void,
) {
    unsafe { iroh::dns::install_android_jni_context(java_vm, context_jobject) }
}
pub use http_connector::{HttpRouteKind, TransportHttpClientConfig, TransportHttpRequestTarget};
pub use identity::{
    ClientEnrollmentRequest, ClientIdentityMaterial, IssuedClientIdentity, next_device_id,
};
pub use multiplex_transport::{
    BufferedTransportRequest, BufferedTransportResponse,
    MAX_BUFFERED_TRANSPORT_RESPONSE_BODY_BYTES, TransportRequestHead, TransportResponseHead,
    perform_transport_client_handshake, perform_transport_server_handshake,
    read_buffered_transport_request, read_buffered_transport_response, read_transport_request_head,
    read_transport_response_head, write_buffered_transport_request,
    write_buffered_transport_response, write_transport_request_head, write_transport_response_head,
};
pub use mux::{MultiplexConfig, MultiplexMode, MultiplexStream, MultiplexedSession};
pub use peer::{PeerIdentity, PeerTransportClient, PeerTransportClientConfig};
pub use relay::{
    RelayHttpHeader, RelayTicket, RelayTicketReleaseRequest, RelayTicketReleaseResponse,
    RelayTicketRequest, RelayTunnelSecurityMode, RelayTunnelSessionKind,
};
pub use relay_security::{
    RelayTunnelSourceSecurityConfig, RelayTunnelTargetSecurityConfig, RelayTunnelTlsIdentity,
};
pub use relay_tunnel::{
    RelayTunnelAcceptRequest, RelayTunnelClient, RelayTunnelControlMessage, RelayTunnelEvent,
    RelayTunnelPairingTiming, RelayTunnelSession, relay_tunnel_ws_url,
};
pub use relay_wake::{
    RelayWakeClient, RelayWakeControlMessage, RelayWakeEvent, RelayWakeRegistration,
};
pub use rendezvous::{
    DiscoveryResponse, IrohRelayAdvertisement, IrohRelayTicket, IrohRelayTicketCollection,
    IrohRelayTicketReleaseRequest, IrohRelayTicketReleaseResponse, IrohRelayTicketRequest,
    IssuedIrohRelayTicket, MAX_NODE_CONNECTION_PRIORITY, MIN_NODE_CONNECTION_PRIORITY,
    NODE_CONNECTION_PRIORITY_LABEL, PresenceEntry, PresenceListResponse, PresenceRegistration,
    RENDEZVOUS_IDENTITY_RENEWAL_WINDOW_SECS, RegisterPresenceResponse, RendezvousBackpressure,
    RendezvousClientConfig, RendezvousControlClient, RendezvousEndpointConnectionState,
    RendezvousEndpointStatus, RendezvousRuntimeState, RendezvousServiceHealth,
    RendezvousServiceHealthSnapshot, ServiceHealth, TransportCapability,
    is_expected_idle_relay_tunnel_accept_timeout, is_rendezvous_backpressure,
    node_connection_priority_from_labels, rendezvous_client_identity_has_expected_cluster_uri_san,
    rendezvous_client_identity_is_expired_at, rendezvous_client_identity_needs_renewal_at,
    rendezvous_client_identity_not_after_unix, validate_node_connection_priority,
};
pub use rendezvous_runtime::{
    BootstrapClaimBroker, BootstrapClaimRecord, PresenceRegistry, RelayTunnelBroker,
    RelayTunnelEndpoint, RelayTunnelFrame, WakeRegistrationHandle, issue_relay_ticket,
};
pub use request_auth::{
    HEADER_AUTH_NONCE, HEADER_AUTH_SIGNATURE, HEADER_AUTH_TIMESTAMP, HEADER_CLUSTER_ID,
    HEADER_CONNECTION_NAME, HEADER_CREDENTIAL_FINGERPRINT, HEADER_DEVICE_ID, HEADER_OPERATION_ID,
    LEGACY_HEADER_AUTH_NONCE, LEGACY_HEADER_AUTH_SIGNATURE, LEGACY_HEADER_AUTH_TIMESTAMP,
    LEGACY_HEADER_CLUSTER_ID, LEGACY_HEADER_CONNECTION_NAME, LEGACY_HEADER_CREDENTIAL_FINGERPRINT,
    LEGACY_HEADER_DEVICE_ID, LEGACY_HEADER_OPERATION_ID, SignedRequestHeaders,
    build_signed_request_headers, credential_fingerprint, next_auth_nonce, public_key_fingerprint,
    verify_signed_request_headers,
};
pub use session::{
    SessionPreference, TransportPathKind, TransportSessionPlan, TransportSessionRequest,
    select_session_plan,
};
pub use transport_protocol::{
    HEADER_SERVER_PROCESSING_DURATION_US, HEADER_SERVER_RECEIVED_UNIX_MS,
    HEADER_SERVER_RESPONDED_UNIX_MS, TRANSPORT_PROTOCOL_VERSION, TransportHeader,
    TransportSessionControlMessage, TransportSessionRole, TransportStreamControlMessage,
    TransportStreamKind,
};
pub use websocket_client::{
    ExpectedNodeServerIdentity, build_tls_client_config,
    connect_websocket_with_expected_server_identity,
};
pub use websocket_client::{connect_websocket, websocket_url};
pub use ws_stream::{DecodedWebSocketMessage, WebSocketByteStream, WebSocketMessageCodec};
