# Shared Cluster CA

## Trust model

Every admitted server node is trusted with the same cluster CA private key. A
node can issue node and device TLS certificates and renew its own enrollment
without contacting the node that originally created the cluster. Certificate
signing does not require a leader, quorum, or shared online database.

Possession of this key permits signing any identity trusted by this cluster CA.
Compromise of one server can therefore compromise the cluster PKI. Removing a
node from membership does not invalidate a key it already copied. Every server
must be operated at the same trust level as the initial signer.

## Distribution

The first node creates the CA during managed setup. Every internal-mTLS server
node periodically attempts to acquire its own durable copy from an admitted
peer, independently of object data replication and the object replication
factor. The first successful authenticated transfer is enough; a node that
already has the key does not repeatedly download it. Existing clusters acquire
this behavior after their nodes upgrade.

The internal-only `GET /cluster/shared-ca` endpoint requires:

- a transport-authenticated node identity from this cluster;
- verified end-to-end encryption and authentication (an identity asserted by a
  legacy plaintext relay is insufficient, regardless of the listener configuration);
- an admitted caller and an admitted, non-retired serving node;
- completion of membership catch-up, including durable retirement receipts.

Transfers use the existing authenticated peer transport: HTTPS with node mTLS,
direct QUIC, or a relay tunnel protected by inner mTLS. Plain HTTP is refused.
Responses are bound to the protocol version, cluster, source node, and intended
recipient and have `Cache-Control: no-store, private`. The receiver verifies that
the CA certificate exactly matches its installed trust anchor and that the
private key matches the certificate. The transfer cannot replace a trust root.
Received material is validated and synced to a private staged file on a blocking
worker before the final membership check. Only its atomic publication as the
active signer is protected by the membership and renewal locks. The publication
worker retains those locks even if its caller is cancelled, so retirement cannot
race an unfinished import.

A stale, expired, mismatched, or corrupt cached copy is never used to sign.
An unusable copy cannot block ordinary startup or the configured signer / remote
issuer fallback. Nodes without a usable configured signer replace that cache
with valid material received from an admitted peer.

Configured signing keys are checked against their current cluster/public CA as
well. A key left behind by an earlier enrollment does not enable local renewal
or block recovery from an admitted peer. The existing issuer remains the
fallback until usable local signing authority is available.

A usable configured signer takes precedence and is used without copying its key
into the data directory. Only material received from peers is stored in
`shared-ca.json`. Membership controls distribution: removing a configured key
path is not a way to revoke an admitted node's shared signing authority.

Configured key material is retained for live validation rather than discarded
when temporarily unusable, for example before clock synchronization. If optional
global rendezvous registration has to wait for a usable signer, ordinary node
startup continues and registration retries in the background. Issuance remains
disabled until CA validation succeeds.

Signing material is stored separately from ordinary objects and enrollment
artifacts at `<data_dir>/managed/signer/shared-ca.json`. The certificate and key
are replaced together using an atomic, synced file write. On Unix the signer
directory has mode `0700` and the file has mode `0600`. On Windows its directory
ACL grants access to the service identity, SYSTEM, and Administrators and the
file inherits that ACL. Private material is redacted in debug output.

The initial managed `cluster-ca.pem` and `cluster-ca.key` files remain supported
for setup and existing encrypted backup workflows. Backups containing a CA key
remain sensitive even after the originating node is retired.

Distribution is asynchronous. Keep the initial signer reachable until another
node has received its durable copy. Mixed-version peers continue to work, but
older nodes do not participate in automatic key distribution.

## Renewal and restart

Node enrollment renewal prefers a local signer whenever the node can issue all
TLS roles in its enrollment. The original `enrollment_issuer_url` remains the
compatibility fallback for nodes without local signing material. Self-renewal
preserves that URL, including when the node later loses its local signing
authority. The default
30-day certificate lifetime and six-day renewal window are unchanged.

Acquired material becomes available immediately to node and device certificate
issuance; no restart is needed. It is also loaded before startup operations that
need a signer. Successful node renewal reloads listeners and outbound TLS
identities through the existing live-reload path.

The renewal loop is enabled by default for enrollments with internal TLS even
when the initial issuer URL and local signing key are absent. It can therefore
use a key received later without restarting. The explicit auto-renew environment
override remains supported.

A last surviving node can restart and renew its own existing identity while
other nodes are unavailable and membership catch-up is pending. It uses its
last durable retirement state and cannot renew if that state retires its own
identity. This exception does not admit peers or allow signing-material exports
before membership catch-up. As with any disconnected node, retirement decisions
made elsewhere take effect after they are received.

Automatic node renewal still uses the node enrollment and its managed TLS
identity. Managed startup with expired credentials continues to use the existing
setup recovery / re-enrollment workflow. A separately managed public TLS CA still needs its own
signer; distributing the cluster CA does not distribute unrelated private keys.

## Operational boundaries

This removes the original signer host from the certificate-issuance availability
path after key distribution. Rendezvous reachability, peer discovery, and admin
access must independently remain available. Another node can distribute the CA
and onboard further signers even when the original signer is permanently lost.

Membership and retirement rules use the existing durable membership protocol.
Shared signing authority does not turn certificate issuance into authorization
to join or undo a retirement.

A different CA is deliberately rejected by this exchange. A root-key compromise
requires an operator-coordinated CA replacement that updates server, client, and
rendezvous trust and removes the old root. Automatic trust-anchor rollover is a
separate lifecycle operation; distributing the existing CA is not a rollover
mechanism. The global rendezvous continues to select the same registered cluster
root, independently of which node issued a leaf certificate.

## Validation

Unit and real-mTLS tests cover trust-anchor/key matching, protocol and recipient
binding, restrictive storage, authorization, hot availability, local renewal,
and retained-key refusal after retirement. The process-level system test stops
the initial signer, restarts the survivor with renewal due, verifies live TLS
rotation, and onboards a further signer and a client through the survivor.
