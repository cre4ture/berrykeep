# Developer Workspace Notes

This document contains the developer-focused material that used to live in the
main README.

## Workspace layout

- `crates/common` — shared models used by all nodes/apps.
- `crates/client-sdk` — client library with server access + local cache.
- `apps/server-node` — storage server node.
- `apps/cli-client` — Cargo package for the public `berrykeep` CLI and built-in web interface endpoint.
- `apps/android-app` — Android-facing Rust app layer.
- `apps/ios-app` — iOS-facing Rust app layer.

## First-release scope snapshot

- Stable release-facing command names are `berrykeep`, `berrykeep-server-node`, `berrykeep-rendezvous-service`, `berrykeep-os-integration`, and `berrykeep-folder-agent`.
- Canonical release-facing bootstrap filenames use the `berrykeep-client-bootstrap*.json` family with sibling `*.client-identity.json` files, while Windows persisted sync-root state stays on `connection-bootstrap.json` and `client-identity.json` under `%LOCALAPPDATA%\BerryKeep\sync-roots\...`.
- Source-checkout examples in this repo may still use `cargo run -p ...`; those are Cargo package names for local development, not the installed command names users should depend on.
- Android and iOS remain app shells rather than first-release consumer products, Apple filesystem integration is still expected to evolve, and GNOME desktop integration remains optional rather than a mandatory packaging contract.
- Advanced tuning or debug envs outside the runtime env contract below are operational knobs, not frozen first-release compatibility promises.

## Quick start

```bash
cd web && pnpm install
cargo check --workspace
cargo run -p server-node
cargo run -p cli-client -- --help
```

The Rust `server-node` build triggers `pnpm build` inside `web/`, so the frontend dependencies must be installed in [`web/package.json`](../web/package.json) first. If you accidentally run `pnpm` or `npm` from the repo root, you'll create an unused top-level `node_modules/` that this workspace does not use.

## Justfile commands

Common workflows are available via `just`:

```bash
just check-stable
just clippy-stable
just test-stable
just test-system-nightly
```

Single system-test targeting:

```bash
just test-system-nightly-one tests::autonomous_peer_heartbeat_recovers_after_peer_restart
```

## System-tests toolchain policy (nightly)

`tests/system-tests` uses Cargo binary artifact dependencies to consume the `berrykeep-server-node` and `berrykeep` binaries directly during test runs.

Why this was chosen:

- Avoids nested `cargo build` calls from inside tests.
- Prevents duplicate compilation phases during one test invocation.
- Reduces side effects and timing noise that made integration tests flaky.
- Makes binary provisioning explicit in Cargo dependency resolution.

Current setup:

- Workspace is pinned to nightly via `rust-toolchain.toml`.
- `bindeps` is enabled in `.cargo/config.toml`.
- CI is split to limit nightly blast radius:
	- Stable lanes: root workspace check/clippy/unit tests/coverage.
	- Nightly lane: `system-tests` only (`cargo +nightly -Z bindeps test --manifest-path tests/system-tests/Cargo.toml`).

The `system-tests` crate is intentionally isolated from root workspace membership so stable Cargo can run root workspace jobs without parsing nightly-only `artifact` dependency declarations.

When you need to run `system-tests`, invoke it directly with nightly:

```bash
cargo +nightly -Z bindeps test --manifest-path tests/system-tests/Cargo.toml
```

Note: CI/push hooks may enforce stricter checks across the workspace. If local commits are needed while unrelated lint debt exists in untouched crates, use local-only commits and avoid pushing until lint debt is resolved.

## Local 4-node cluster (manual testing)

Use the helper script to start/stop a 4-node cluster on one machine with isolated data dirs:

```bash
scripts/local-cluster.sh start
scripts/local-cluster.sh status
scripts/local-cluster.sh stop
```

Defaults:

- Base port: `18080` (nodes on `18080..18083`)
- Data + logs + pid files: `data/local-cluster/`

For the newer rendezvous-plus-relay architecture, use the dedicated manual recipe in [manual-rendezvous-relay-test.md](manual-rendezvous-relay-test.md). The helper script does not yet start `berrykeep-rendezvous-service`. For local plain-HTTP rendezvous testing, the manual recipe now sets `BERRYKEEP_RENDEZVOUS_ALLOW_INSECURE_HTTP=true` explicitly because insecure startup is refused by default.

Optional overrides:

- `BERRYKEEP_LOCAL_CLUSTER_BASE_PORT`
- `BERRYKEEP_LOCAL_CLUSTER_DIR`
- `BERRYKEEP_SERVER_BIN`

## Runtime Env Contract

Treat only a small runtime subset as the first-release env var contract.

- `berrykeep-server-node` supported runtime envs: `BERRYKEEP_NODE_ENROLLMENT_FILE`, `BERRYKEEP_NODE_BOOTSTRAP_FILE`, `BERRYKEEP_NODE_ID`, `BERRYKEEP_CLUSTER_ID`, `BERRYKEEP_DATA_DIR`, `BERRYKEEP_SERVER_BIND`, `BERRYKEEP_PUBLIC_URL`, `BERRYKEEP_PUBLIC_TLS_CERT`, `BERRYKEEP_PUBLIC_TLS_KEY`, `BERRYKEEP_INTERNAL_BIND`, `BERRYKEEP_INTERNAL_URL`, `BERRYKEEP_INTERNAL_TLS_CA_CERT`, `BERRYKEEP_INTERNAL_TLS_CERT`, `BERRYKEEP_INTERNAL_TLS_KEY`, `BERRYKEEP_LOCAL_STATUS_BIND`, `BERRYKEEP_RENDEZVOUS_URLS`, `BERRYKEEP_RENDEZVOUS_CA_CERT`, `BERRYKEEP_RENDEZVOUS_MTLS_REQUIRED`, `BERRYKEEP_RELAY_MODE`, and `BERRYKEEP_ADMIN_TOKEN`.
- `berrykeep-rendezvous-service` supported runtime envs: `BERRYKEEP_RENDEZVOUS_BIND`, `BERRYKEEP_RENDEZVOUS_PUBLIC_URL`, `BERRYKEEP_RELAY_PUBLIC_URLS`, `BERRYKEEP_RENDEZVOUS_CLIENT_CA_CERT`, `BERRYKEEP_RENDEZVOUS_TLS_CERT`, `BERRYKEEP_RENDEZVOUS_TLS_KEY`, `BERRYKEEP_RENDEZVOUS_FAILOVER_PACKAGE`, `BERRYKEEP_RENDEZVOUS_FAILOVER_PASSPHRASE`, `BERRYKEEP_RENDEZVOUS_MAX_CONNECTIONS`, `BERRYKEEP_RENDEZVOUS_MAX_TLS_HANDSHAKES`, `BERRYKEEP_RENDEZVOUS_MAX_RELAY_TICKETS_PER_CLIENT`, and `BERRYKEEP_RENDEZVOUS_MAX_RELAY_TICKET_ISSUES_PER_MINUTE`. The same-port embedded Iroh relay is enabled by default; `BERRYKEEP_IROH_RELAY_ENABLED`, `BERRYKEEP_IROH_RELAY_TICKET_TTL_SECS`, `BERRYKEEP_IROH_RELAY_CLIENT_RX_BYTES_PER_SECOND`, `BERRYKEEP_IROH_RELAY_CLIENT_RX_MAX_BURST_BYTES`, `BERRYKEEP_IROH_RELAY_MAX_TICKET_LEASES_PER_CLIENT`, `BERRYKEEP_IROH_RELAY_MAX_TICKET_ISSUES_PER_MINUTE`, and `BERRYKEEP_IROH_RELAY_MAX_ACTIVE_CONNECTIONS_PER_CLIENT` disable or tune its endpoint leases. QUIC Address Discovery reuses the Rendezvous TLS identity on UDP `7842`; `BERRYKEEP_IROH_RELAY_QUIC_BIND`, `BERRYKEEP_IROH_RELAY_QUIC_PUBLIC_PORT`, `BERRYKEEP_IROH_RELAY_QUIC_TLS_CERT`, and `BERRYKEEP_IROH_RELAY_QUIC_TLS_KEY` override that listener or identity; see [Embedded Iroh Relay Operations](iroh-relay-companion-operations.md). Standalone failover startup now expects `--bind-addr`, and new failover exports embed the rendezvous client CA so `BERRYKEEP_RENDEZVOUS_CLIENT_CA_CERT` is only needed for file-based TLS or legacy failover packages.
- Local-dev or helper-only envs are intentionally separate contracts: `BERRYKEEP_LOCAL_CLUSTER_*`, `BERRYKEEP_SERVER_BIN`, `BERRYKEEP_CLI_BIN`, and `BERRYKEEP_RENDEZVOUS_DEPLOY_*`. `BERRYKEEP_RENDEZVOUS_ALLOW_INSECURE_HTTP`, `BERRYKEEP_ALLOW_INSECURE_PUBLIC_HTTP`, and `BERRYKEEP_ALLOW_UNAUTHENTICATED_CLIENTS` are development-only and should not be treated as production runtime contracts.
- Advanced tuning and debug envs such as `BERRYKEEP_METADATA_*`, `BERRYKEEP_AUTONOMOUS_*`, `BERRYKEEP_REPLICATION_*`, `BERRYKEEP_REPAIR_*`, `BERRYKEEP_DATA_SCRUB_*`, `BERRYKEEP_STORAGE_STATS_*`, `BERRYKEEP_MAP_*`, and `BERRYKEEP_TEST_*` are current operational knobs, not frozen compatibility promises for the first release.

## Local git hooks (recommended)

Enable repository-managed hooks once per clone:

```bash
git config core.hooksPath .githooks
```

The `pre-push` hook runs:

```bash
cargo fmt --all -- --check
```

The `pre-commit` hook runs:

```bash
cargo clippy --workspace --all-targets -- -D warnings
```

This prevents pushes that would fail the CI rustfmt check.

## Coverage gate

CI enforces a minimum line coverage floor using `cargo-llvm-cov`:

```bash
cargo llvm-cov \
	-p client-sdk \
	-p sync-core \
	-p transport-sdk \
	-p rendezvous-server \
	-p server-node-sdk \
	--lib \
	--all-features \
	--summary-only \
	--ignore-filename-regex 'crates/common/src/lib.rs|crates/client-sdk/src/content_addressed_client_cache.rs|crates/server-node-sdk/src/(embedded_rendezvous|setup|ui\.rs)|crates/server-node-sdk/src/web_maps(\.rs|/)' \
	--fail-under-lines 68
```

Notes:

- The excluded files are shell/bootstrap entrypoints, desktop/system-integration surfaces, and system-test-covered wrappers that currently have no direct unit coverage.
- `crates/server-node-sdk/src/lib.rs` is deliberately included: its HTTP routes and request handling are exercised by the SDK's in-process router tests.
- The threshold is intentionally conservative for now and can be raised as targeted tests are added.

## Notes for mobile integration

`android-app` and `ios-app` are Rust-first shells designed to expose the storage SDK and web GUI string payload to native layers. Typical production integration uses:

- Android: JNI/Kotlin bridge (or UniFFI).
- iOS: C-ABI/Swift bridge. The current Apple File Provider plan explicitly prefers a manual C ABI plus `cbindgen` over `UniFFI` for the initial slice.

Those bridges can be added incrementally without changing the workspace topology.

## Storage design

- Persistent storage strategy and requirements are documented in [persistent-storage-strategy.md](persistent-storage-strategy.md).
- S3 compatibility-front-end design is documented in [s3-compatible-front-end-design.md](s3-compatible-front-end-design.md).

### Recent S3 milestone notes

- 2026-07-06: official AWS Rust SDK compatibility coverage now spans the native listener plus both direct and relay-backed `serve-s3` gateway paths.
  The `system-tests` S3 suite now drives `ListBuckets`, `PutObject`, `HeadObject`, `GetObject`, `ListObjectsV2`, and `DeleteObject` against a spawned dedicated S3 listener and through spawned `cli-client serve-s3` gateways in both direct and forced-relay modes, and that smoke path fixed two wire-compatibility issues in the frontend itself: malformed S3 XML namespace attributes and missing bucket-root trailing-slash routing.
- 2026-07-06: multi-node S3 control-plane replication is now covered as a writable cluster path, not just a read-only fanout.
  The `system-tests` S3 suite now proves an access key created on node A can be revoked through node B's admin API, that the revocation fans back to node A with the peer node recorded as the latest source, and that node A's dedicated S3 listener subsequently rejects the revoked key.
- 2026-07-06: S3 runtime coverage now reaches beyond single-node listener behavior into real distributed and transport-backed paths.
  The `system-tests` S3 suite now proves S3 control-plane fanout from one spawned node to another strongly enough that the peer node's own dedicated S3 listener accepts the replicated bucket mapping and access key, and it also validates a spawned `cli-client serve-s3` gateway carrying signed S3 requests over the real `/s3/*` transport path.
- 2026-07-06: dedicated-listener runtime coverage now includes the remaining high-value S3 listing edge cases over real HTTP.
  The `system-tests` S3 suite now validates folder-marker plus `CommonPrefixes` coexistence, continuation-token pagination for `ListObjectsV2`, and delimiter-aware `?versions=` listings with marker-based pagination against a spawned `server-node` S3 listener.
- 2026-07-06: dedicated-listener runtime coverage now includes `CopyObject` and batched `DeleteObjects` flows over real HTTP.
  The `system-tests` S3 suite now validates overwrite and metadata-replacement copy semantics across buckets, plus mixed-success `DeleteObjects` responses, delete-marker creation, missing-version errors, and quiet-delete behavior against a spawned `server-node` S3 listener.
- 2026-07-06: dedicated-listener runtime coverage now includes presigned-request auth and S3-side bucket management over real HTTP.
  The `system-tests` S3 suite now validates presigned `PUT`/`GET`/`DELETE` flows plus signature tampering failures, and it exercises `allow_manage` bucket creation and deletion semantics, including non-empty-bucket rejection and XML `CreateBucketConfiguration` handling, against a spawned `server-node` S3 listener.
- 2026-07-06: dedicated-listener runtime coverage now includes versioned-object and delete-marker behavior over real HTTP.
  The `system-tests` S3 suite now validates enabled-bucket version headers, current-object deletes that produce delete markers, historical reads by `versionId`, and `?versions=` listings against a spawned `server-node` S3 listener.
- 2026-07-06: dedicated-listener runtime coverage now includes multipart upload flows over real HTTP.
  The `system-tests` S3 suite now drives `CreateMultipartUpload`, `UploadPart`, paged `ListParts`, `CompleteMultipartUpload`, final-object reads, and abort handling against a spawned `server-node` process with `BERRYKEEP_S3_BIND` enabled.
- 2026-07-06: `system-tests` now covers a real dedicated S3 listener socket end to end.
  The harness reserves `BERRYKEEP_S3_BIND` ports alongside the public and internal listener ports, and the new runtime test provisions S3 control-plane state through the admin API before exercising SigV4 list, `PUT`, `HEAD`, `GET`, prefix listing, and `DELETE` flows against the bound S3 listener on a spawned `server-node` process.
- 2026-07-06: relay-backed `serve-s3` gateway coverage now exercises both direct and rendezvous/relay forwarding paths.
  The `system-tests` S3 suite now spawns a real `cli-client serve-s3` gateway with a bootstrap whose direct public API endpoint has been deliberately blackholed, then proves signed bucket listing, small object traffic, and a multi-MiB object round-trip still succeed by falling back through the rendezvous/relay transport path.
- 2026-07-06: bootstrap bundles no longer collapse client direct endpoints to the local node when client auth is enabled.
  Client-credential replication is now treated as part of the working multi-node access model, and bootstrap responses can advertise cluster-wide direct endpoints again.
- 2026-07-06: cross-node client auth now has explicit regression coverage for both:
  - snapshot-style credential sync from a peer, and
  - normal post-enrollment credential fanout.
  Those tests prove a client credential issued on one node can authenticate against another node after replication, which is the prerequisite for cluster-wide bootstrap endpoint advertisement.
- 2026-07-06: bootstrap coverage now goes one step further than metadata inspection.
  A server-node integration test now issues a real bootstrap bundle, enrolls a client from it, syncs the issued credential to a second node, builds a `client-sdk` client from the bootstrap JSON, and successfully reaches the remote node through the production public transport surface (`/transport/ws` plus authenticated public API routes).
- 2026-07-06: the mandatory S3 admin UI path now has smoke coverage.
  The browser suite exercises the S3 page in both the mocked server-admin flow and a real `server-node` runtime, including bucket creation, access-key issuance, one-time secret display, and key revocation in the mocked path.

## Multi-node strategy

- Multi-node requirements, replication strategy, and rollout plan are documented in [multi-node-strategy.md](multi-node-strategy.md).

## Cross-platform filesystem integration strategy

- Cross-platform filesystem integration strategy, requirements, and phased plan are documented in [cross-platform-filesystem-integration-strategy.md](cross-platform-filesystem-integration-strategy.md).
- Windows CFAPI and Linux FUSE adapters now refresh remote namespace changes via server-driven `/store/index/changes/wait` long-poll notifications.
  - Configure `--remote-refresh-interval-ms` (default `3000`) as the fallback polling/retry cadence.
  - The shared `client-sdk` `RemoteSnapshotPoller` waits for server change notifications first, then refreshes snapshots and triggers adapter callbacks with `changed_paths`.
- Directory-marker deletes sent through `client-sdk` now recurse on the server side, so deleting `docs/` removes the full `docs/**` subtree.

## Linux FUSE mount

The Linux entrypoint is `berrykeep-os-integration`. The mountpoint directory must already exist, and in practice it should be empty before mounting.

Direct server mode:

```bash
mkdir -p /tmp/berrykeep-mount
cargo run -p os-integration -- \
	--server-base-url https://127.0.0.1:18080 \
	--server-ca-pem-file /path/to/berrykeep-public-ca.pem \
	--client-identity-file /path/to/berrykeep-client-identity.json \
  --mountpoint /tmp/berrykeep-mount
```

Notes:

- Regular server-node deployments now expect public TLS. Plain HTTP is only available for explicit local testing with `BERRYKEEP_ALLOW_INSECURE_PUBLIC_HTTP=true`.
- Live mounts now require client auth when the server protects `/store/*` APIs. In direct mode,
  pass `--client-identity-file`.
- In bootstrap mode, `berrykeep-os-integration` auto-loads a sibling
	`*.client-identity.json` file when present, for example
	`berrykeep-client-bootstrap.client-identity.json` next to
	`berrykeep-client-bootstrap.json`.
- On first startup, live mounts fail instead of presenting an empty namespace when `/store/index`
  cannot be fetched and no cached snapshot exists. Use `--allow-empty-initial-namespace` only for
  deliberate offline-first testing.
- `--remote-refresh-interval-ms` controls fallback polling/retry cadence for namespace updates in live modes.
- Snapshot mode is still available for debugging with `--snapshot-file`.

## Cross-platform status

- Cross-platform filesystem implementation status and platform notes live in [cross-platform-filesystem-integration-strategy.md](cross-platform-filesystem-integration-strategy.md).
- Short coding-session bootstrap context lives in [agent-context.md](agent-context.md).

## CI operations

- CI branch-protection alignment and nightly-lane triage steps are documented in [ci-runbook.md](ci-runbook.md).

## API semantics (current)

The env vars referenced in the tuning subsections below are current operational knobs. They are useful for local operations and controlled deployments, but they are not the first-release compatibility contract unless they are also listed in the runtime env contract section above.

### Versioning and commit

- Writes support `confirmed` and `provisional` version states via `PUT /store/{key}?state=...`.
- Version metadata is available via `GET /versions/{key}`.
- Version commit endpoints:
	- `POST /versions/{key}/commit/{version_id}`
	- `POST /versions/{key}/confirm/{version_id}` (compatibility alias)
- Metadata commit mode is configurable with `BERRYKEEP_METADATA_COMMIT_MODE`:
	- `local` (default): commit allowed locally.
	- `quorum`: commit requires cluster majority online.

### Read modes

- `GET /store/{key}` defaults to `read_mode=preferred`.
- Explicit read modes:
	- `read_mode=preferred` — deterministic preferred branch head.
	- `read_mode=confirmed_only` — latest **confirmed head** only.
	- `read_mode=provisional_allowed` — latest head regardless of state.
- Additional selectors:
	- `version=<version_id>` for exact historical reads.
	- `snapshot=<snapshot_id>` for snapshot time-travel reads.

### Object index and browsing

- `GET /store/index?prefix=<prefix>&depth=<n>` lists object keys as a virtual directory tree.
- Keys are treated as slash-delimited paths for browsing convenience.
- `depth` controls how many path segments are grouped under `prefix`.

### CLI status and browsing commands

- `berrykeep list --prefix <prefix> --depth <n>`
- `berrykeep health`
- `berrykeep cluster-status`
- `berrykeep nodes`
- `berrykeep replication-plan`
- `berrykeep serve-web` provides an interactive web UI for upload/download, key browsing, health checks, and replication-plan inspection.
	- Web backend routes and static assets are provided by `crates/web-ui-backend`.

### CLI connection flags

- `berrykeep`, `berrykeep-os-integration`, and `berrykeep-folder-agent` should all treat `--server-base-url` as the canonical direct-connection flag.
- `--bootstrap-file` is the canonical bootstrap-driven alternative across those clients.
- `--client-identity-file` and `--server-ca-pem-file` remain the canonical explicit auth and CA override flags for these direct/bootstrap flows, including Windows CFAPI; legacy `--server-ca-cert` is compatibility-only where it is still accepted.
- `berrykeep` still accepts legacy `--server-url` as a compatibility alias, but release-facing docs and automation should move to `--server-base-url`.

### Reconciliation and maintenance

- Cluster node membership endpoints:
	- `GET /cluster/nodes`
	- `PUT /cluster/nodes/{node_id}` with nested `reachability` and optional `capabilities`
	- `DELETE /cluster/nodes/{node_id}` permanently retires an offline identity;
      `204` means durable local application, followed by asynchronous peer propagation.
      Repeated removal succeeds; self/online removal returns `409`.
- Rich admin API (also available under `/api/v1`):
    - `GET /auth/cluster/nodes/{node_id}/retirement-preflight`
    - `POST /auth/cluster/nodes/{node_id}/retire` with `reason`, `confirm_node_id`,
      and UUID `idempotency_key`; returns `202` and propagation status.
    - `GET /auth/cluster/retirements` and `GET /auth/cluster/retirements/{retirement_id}`.
- Retirement persists independently of topology, propagates through authenticated
  peers, and overrides all distribution/replica/authorization paths. Startup peers
  synchronize membership before cluster activity; retired nodes keep local admin
  recovery access but cannot serve client data or rejoin with the same ID.
  See [Permanent Cluster Host Removal](cluster-host-retirement-proposal.md).

### Autonomous peer heartbeats

- Server nodes send periodic heartbeats to known peers by default.
- Configuration:
	- `BERRYKEEP_AUTONOMOUS_HEARTBEAT_ENABLED` (default: `true`)
	- `BERRYKEEP_AUTONOMOUS_HEARTBEAT_INTERVAL_SECS` (default: `15`)

### Autonomous replication on write

- Successful `PUT /store/{key}` writes can trigger an immediate asynchronous replication repair pass.
- Configuration:
	- `BERRYKEEP_AUTONOMOUS_REPLICATION_ON_PUT_ENABLED` (default: `true`)

### Periodic replication audit and repair

- Cluster-mode nodes run a background replication auditor and execute repair passes for under-replicated data by default.
- A node runs at most one local repair data-plane operation at a time. Manual work is prioritized and automatic work ages into priority. Local- and cluster-scope manual HTTP requests each have a one-request admission slot (same-scope duplicates receive `503 Service Unavailable`), so a cluster coordinator in its peer phase does not lock out a local operator repair. Peer local-scope requests wait at manual priority behind active work, bounded by the coordinator-assigned fair execution budget shared with availability synchronization and local execution. A peer request declines before execution if a local operator request is already admitted; execution is non-preemptive once any repair owns the executor, so later requests wait within their own deadline.
- Local bundle inspection is bounded to 60 seconds (or the configured execution deadline when shorter), so one stalled subject does not block later subjects in the same plan. Repeated inspection failures enter persistent backoff and max-retry deferral, then become retryable again after a cooldown derived from the inspection timeout, backoff, and retry limit. Completed transfer and retry-state changes are flushed once at normal completion or by cancellation cleanup after a timed-out run.
- Configuration:
	- `BERRYKEEP_REPLICATION_REPAIR_ENABLED` (default: `true`)
	- `BERRYKEEP_REPLICATION_AUDIT_INTERVAL_SECS` (default: `3600`)
	- `BERRYKEEP_REPLICATION_REPAIR_BATCH_SIZE` (default: `256`)
	- `BERRYKEEP_REPLICATION_REPAIR_MAX_RETRIES` (default: `3`)
	- `BERRYKEEP_REPLICATION_REPAIR_BACKOFF_SECS` (default: `30`)
	- `BERRYKEEP_REPLICATION_REPAIR_EXECUTION_TIMEOUT_SECS` (default: `1800`; bounds one node-local repair execution so a stalled storage or transport phase releases the executor and is retained as `timed_out`; peer coordinators wait at least this deadline plus 30 seconds)
	- `BERRYKEEP_REPLICATION_REPAIR_SUBJECT_INSPECTION_TIMEOUT_SECS` (default: `60`; bounds inspection of one local subject so later plan items can still make progress)
	- `BERRYKEEP_REPAIR_BUSY_THROTTLE_ENABLED` (default: `true`)
	- `BERRYKEEP_REPAIR_BUSY_INFLIGHT_THRESHOLD` (default: `32`)
	- `BERRYKEEP_REPAIR_BUSY_WAIT_MILLIS` (default: `100`)

### Startup replication repair

- On startup, the server can run a one-shot replication repair pass after a short delay to heal inconsistent states.
- Configuration:
	- `BERRYKEEP_STARTUP_REPAIR_ENABLED` (default: `true`)
	- `BERRYKEEP_STARTUP_REPAIR_DELAY_SECS` (default: `5`)

- When busy-throttle is enabled, each repair transfer waits while current in-flight request count is above the configured threshold.

- Rejoin reconciliation endpoints:
	- `GET /cluster/reconcile/export/provisional`
	- `POST /cluster/reconcile/{node_id}`
- Reconciliation is idempotent: repeated imports from the same source key/version are skipped via persisted replay markers.
- Maintenance cleanup endpoint:
	- `POST /maintenance/cleanup?retention_secs=<n>&dry_run=true|false`
	- Cleanup only removes unreferenced manifests/chunks after retention checks.

### Internal replication security

- Internal cluster traffic now uses a dedicated mTLS listener.
- Required server env:
	- `BERRYKEEP_INTERNAL_BIND`
	- `BERRYKEEP_INTERNAL_URL`
	- `BERRYKEEP_INTERNAL_TLS_CA_CERT`
	- `BERRYKEEP_INTERNAL_TLS_CERT`
	- `BERRYKEEP_INTERNAL_TLS_KEY`
- Peer node identity is derived from the client certificate SAN:
	- `urn:berrykeep:node:<uuid>`
- This internal listener is used for node-to-node replication, reconcile, and heartbeat traffic.

- Obsolete note: the old internal token lifecycle bullets below are no longer current. Internal node traffic now uses mTLS as described above.

### Client device authentication

- Public client auth is enabled by default.
- Unauthenticated public client APIs are only intended for explicit local testing with `BERRYKEEP_ALLOW_UNAUTHENTICATED_CLIENTS=true`; this is not part of the first-release runtime contract.
- Public admin and maintenance routes are fail-closed. Use the local admin password flow or set `BERRYKEEP_ADMIN_TOKEN` for automation-oriented environments; nodes without either configured reject admin requests instead of leaving the surface open.
- Admin can issue one-time pairing authorizations:
	- `POST /auth/pairing-tokens/issue`
	- header: `x-berrykeep-admin-token: <admin token>`
- Clients enroll with a pairing token and receive issued credential material:
	- `POST /auth/device/enroll`
- Client-enrollment and bootstrap-claim redemption JSON should use `device_label` as the canonical label field; bare `label` is compatibility-only for older pre-release callers.
- Admin can inspect and revoke enrolled client credentials:
	- `GET /auth/client-credentials`
	- `DELETE /auth/client-credentials/{device_id}?reason=<text>`
- When client auth is enabled, data-plane routes require:
	- signed proof-of-possession request headers derived from the enrolled client identity
	- the issued credential fingerprint bound to that identity

- Historical token lifecycle bullets:
	- `GET /cluster/internal-auth/tokens` — list configured node ids
	- `POST /cluster/internal-auth/tokens/rotate` — set/replace token for a node (`{"node_id":"<uuid>","token":"..."}`)
	- `DELETE /cluster/internal-auth/tokens/{node_id}` — revoke token for a node (local node token revocation is rejected)

- Protected endpoints:
	- `POST /cluster/replication/push/chunk/{hash}`
	- `POST /cluster/replication/push/manifest`
	- `POST /cluster/replication/drop`
