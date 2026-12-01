# Agent Working Context (Compressed)

Purpose: fast bootstrap for coding sessions without replaying full tool/chat history.

## Update Protocol

For non-trivial changes, run `just context-refresh` and update the relevant
section with what changed, why, quick validation, and source-of-truth files.
Distinguish proposed behavior from implemented behavior. Run `just context-check`
after updating this document.

## Repository snapshot

- Project: `berrykeep` (Rust workspace)
- Primary backend: `apps/server-node`
- Mobile: Android native shell + SAF provider under `apps/android-app`
- Cross-platform filesystem work:
  - Shared planner: `crates/sync-core`
  - Linux adapter: `crates/adapter-linux-fuse`
  - Windows adapter: `crates/adapter-windows-cfapi`

## Toolchain + CI policy

- Workspace toolchain pinned in `rust-toolchain.toml`: `nightly-2026-02-17`
- CI check lanes include:
  - Rust checks/lints/tests
  - Android debug build + artifact (`android-debug-apk`)
  - Generic static x86_64 Server Node build + artifact
    (`static-server-node-linux-amd64`), included in `Required CI`
  - Linux FUSE mount binary build + artifact (`linux-fuse-mount-binary-ubuntu`)
  - Windows CFAPI compile check lane
- Coverage gate excludes `crates/adapter-linux-fuse/` for current MVP stage.
- The system-test harness builds its OS integration artifact only on Linux and
  Windows, so portable cluster/client tests also build on macOS. Reproduce with
  `cargo +nightly -Z bindeps test --manifest-path tests/system-tests/Cargo.toml --lib`.
  Source of truth: `tests/system-tests/Cargo.toml` and `docs/ci-runbook.md`.

## Rust dependency security

- SQLite consumers share workspace `rusqlite` 0.42 and bundled SQLite through
  `libsqlite3-sys` 0.40; `tokio-rusqlite` 0.9 uses the same version.
- Turso dependencies share one workspace declaration with `mimalloc` enabled and
  unused full-text search disabled. Metadata and telemetry use ordinary SQL tables;
  enabling `fts` would reintroduce the Tantivy dependency tree.
- Audit both `Cargo.lock` and `tests/system-tests/Cargo.lock`; the system-test AWS
  SDK has its own transitive dependency graph. `deny.toml` documents the remaining
  `paste` maintenance advisory, which has no supported upstream replacement.
- Quick validation: `cargo audit --file Cargo.lock`,
  `cargo audit --file tests/system-tests/Cargo.lock`, and
  `cargo deny --locked --exclude system-tests check advisories licenses sources bans`.
- Refresh the generated Bazel graph with `bazel mod tidy --lockfile_mode=update`
  whenever workspace manifests or `Cargo.lock` change.
- Source of truth: workspace and crate `Cargo.toml` files, both Cargo lockfiles,
  `MODULE.bazel.lock`, `deny.toml`, and `.github/workflows/security.yml`.

## Current state (latest implemented)

### Client route priority

- Server nodes advertise a configurable client connection priority from `-20` through `20`.
- The node-local admin Hardware page and `BERRYKEEP_NODE_CONNECTION_PRIORITY` configure the
  server value; enrollment-based nodes persist it in their enrollment package.
- Rendezvous discovery carries the advertised value into client route scoring as a soft bias, so
  latency, failures, circuit breaking, transport preference, and failover remain active.
- The iOS and Android advanced settings contain an experimental per-node override editor. Overrides
  are stored in the connection bootstrap and take precedence over the advertised server value.

### Server + data plane

- Replication planner stabilized with low-churn semantics and tolerance controls.
- Upload idempotency behavior improved (unchanged payload can reuse existing version).
- Web/CLI browsing and snapshot/version flows expanded.
- Server binaries bound the final Tokio runtime drain to five seconds after
  service shutdown, so stalled blocking work cannot hold process exit indefinitely.
  The same bound applies before propagating service errors or panic payloads.
  The service future is boxed before entering the runtime wrapper to keep setup
  and runtime startup within the Windows main thread's default stack budget.
  Shutdown logs distinguish listener, network, persistence, and runtime teardown.
- Linux Server Node releases use one verified static musl binary per CPU ABI.
  The current portable variants are generic x86_64 and AArch64; client, FUSE,
  and rendezvous packaging remains distribution-specific.
- `berrykeep-server-node-map-tools` carries the optional GDAL and unzip
  dependencies, keeping them out of the core Server Node package.

### Cluster host retirement

- Admins can permanently remove an offline host on one surviving node. The admin
  UI confirms the full ID, reason, and potential data loss and displays propagation.
- Immutable retirement records and receipts persist through SQLite/Turso and merge
  by union over authenticated bounded peer exchange. Retirement overrides discovery,
  claims, snapshots, cleanup, enrollment, and still-valid peer certificates.
- Startup/reconnecting peers catch up before distribution. Retired local identities
  quarantine while preserving stored data and authenticated admin recovery reads.
  Unknown online software blocks creation; unknown offline peers warn and require
  upgrade/catch-up before admission. Self/online removal is rejected. Local client
  enrollment remains available while distribution waits for membership catch-up;
  propagation receipts do not imply that surviving data copies have been repaired.
- Sources: `membership.rs`, `membership_service.rs`, `membership_sync.rs`, `cluster.rs`
  in `server-node-sdk`, and `docs/cluster-host-retirement-proposal.md`. Tests include
  model/persistence/API/transport regressions, four-process retirement, and UI smoke.
  Quick checks: `cargo test --locked -p server-node-sdk --lib retirement`,
  `pnpm --dir web typecheck`, and `just context-check`.

### Rendezvous TLS lifecycle

- Live certificate or trust-root reloads replace relay wake tasks by client instance,
  so unchanged rendezvous URLs cannot retain expired credentials.
- Configured rendezvous WebSocket connections combine platform and configured private roots,
  including the public-CA or cluster-CA fallback, matching HTTP trust for mixed
  public/private services and private-only deployments. Direct connections retain
  their configured CA scope, with or without a stable node identity. Relay ticket
  URLs gain platform trust only when their origin matches the effective rendezvous
  configuration, including authenticated cluster-managed contact lists; other
  ticket URLs retain the configured CA scope.
- Public wake and tunnel connector APIs retain the supplied CA scope; only the
  configured rendezvous client opts into mixed trust.
- WebSocket TLS setup runs on blocking workers and shares a parsed platform-root
  snapshot refreshed every five minutes; private CA changes apply per connection.
  The web-service proxy reuses the exported transport helper instead of a separate cache.
  Usable snapshots expire after five minutes. Empty stores are retried after five
  seconds when platform roots are required; private CA fallback connections keep
  the five-minute empty-store backoff. OS reads run outside the shared cache lock;
  cache poisoning is recoverable. Successful publish generations prevent stalled
  reads from replacing newer snapshots, including intentional root withdrawals.
  Failed empty reads cannot supersede a usable concurrent read.
- Platform loader errors or zero usable roots emit a warning while a configured
  private CA remains usable. Ignored entries in a usable store are debug diagnostics.
- Quick validation: `cargo +stable test -p transport-sdk -p server-node-sdk --lib`.
- Source of truth: `crates/server-node-sdk/src/lib.rs`,
  `crates/transport-sdk/src/websocket_client.rs`,
  `crates/transport-sdk/src/platform_roots.rs`, and the node certificate renewal
  decision and global rendezvous operations documents.

### Android

- SAF `DocumentsProvider` implemented and build-compiling.
- Base server URL now persisted via shared preferences and reused by SAF path.
- Android CI build integrated and APK published as artifact.

### Linux FUSE

- `sync-core` provides deterministic reconciliation operations.
- `adapter-linux-fuse` now has:
  - operation mapping tests
  - runtime
  - mount entrypoint via `apps/os-integration`
  - snapshot mode (`--snapshot-file`)
  - live client-rights edge mode (`--server-base-url` or `--bootstrap-file`)
  - durable local mutation queue + cached remote snapshot for offline restart
  - content-hash-based placeholder identity and hydrated-object cache lookups
  - optional persisted hydrated-object cache, with `--offline-object-cache off` support for
    same-device server-node deployments
  - bounded in-memory range chunk cache even when persisted hydrated-object caching is disabled
  - server-driven `/store/index/changes/wait` refresh wakeups with polling fallback
  - recursive directory deletion through the shared `/store/delete` API when deleting directory-marker paths like `dir/`

### Windows CFAPI

- `adapter-windows-cfapi` now has:
  - operation mapping tests aligned with the Linux adapter contract
  - sync-root registration and placeholder creation runtime
  - fetch-data hydration callbacks backed by `server-node`
  - remote namespace refresh driven by server notifications with polling fallback
  - object-ID-based placeholder identity and reconciliation; revisions are CAS state and paths are mutable namespace properties
  - registration helper implementation in `crates/adapter-windows-cfapi/src/register.rs`

## Key files now authoritative

- `crates/sync-core/src/lib.rs`
- `crates/adapter-linux-fuse/src/lib.rs`
- `crates/adapter-linux-fuse/src/mount_main.rs`
- `crates/adapter-windows-cfapi/src/lib.rs`
- `crates/adapter-windows-cfapi/src/runtime.rs`
- `crates/adapter-windows-cfapi/src/register.rs`
- `apps/os-integration/src/main.rs`
- `apps/android-app/app/src/main/java/io/berrykeep/android/ui/MainViewModel.kt`
- `apps/android-app/app/src/main/java/io/berrykeep/android/data/DeviceAuthState.kt`
- `apps/android-app/app/src/main/java/io/berrykeep/android/data/BerryKeepPreferences.kt`
- `apps/android-app/app/src/main/java/io/berrykeep/android/saf/BerryKeepDocumentsProvider.kt`
- `apps/apple-file-provider/Sources/AppleCore/BerryKeepConnectionDraft.swift`
- `crates/client-sdk/src/bootstrap.rs`
- `crates/client-sdk/src/berrykeep_client.rs`
- `crates/server-node-sdk/src/lib.rs`
- `crates/transport-sdk/src/rendezvous.rs`
- `.github/workflows/check.yml`
- `.github/workflows/coverage.yml`
- `docs/cross-platform-filesystem-integration-strategy.md`
- `docs/apple-filesystem-integration-sketch.md`

## Quick validation commands

```bash
cargo check --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo test -p transport-sdk -p rendezvous-server -p client-sdk -p server-node-sdk
cd web && pnpm typecheck && pnpm build
cargo test -p sync-core
cargo test -p adapter-linux-fuse
cargo check -p adapter-linux-fuse
```

Linux mount smoke tests:

```bash
cargo run -p os-integration -- \
  --snapshot-file /tmp/snapshot.json \
  --mountpoint /tmp/berrykeep-mount

cargo run -p os-integration -- \
  --server-base-url https://127.0.0.1:18080 \
  --server-ca-pem-file /path/to/berrykeep-public-ca.pem \
  --client-identity-file /path/to/berrykeep-client-identity.json \
  --mountpoint /tmp/berrykeep-mount-live

cargo run -p os-integration -- \
  --server-base-url https://127.0.0.1:18080 \
  --server-ca-pem-file /path/to/berrykeep-public-ca.pem \
  --client-identity-file /path/to/berrykeep-client-identity.json \
  --offline-object-cache off \
  --mountpoint /tmp/berrykeep-mount-live
```

## Immediate next objective

- Continue expanding Windows CFAPI and Android alignment from the status and implementation notes in `docs/cross-platform-filesystem-integration-strategy.md`.
- Apple platform planning now lives in `docs/apple-filesystem-integration-sketch.md`:
  - Active track: File Provider on macOS and iOS/iPadOS
  - Initial bridge decision: static library + C ABI via `cbindgen` (not `UniFFI`)
  - Native Apple project files should live in-repo under `apps/apple-*`
  - Default native layout: one in-repo Apple project root with shared code plus macOS/iOS app and File Provider extension targets
  - Fallback only: `folder-agent + Finder Sync`
