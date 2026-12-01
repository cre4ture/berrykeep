# CI runbook

## Signed Windows Server Node releases

Pushing an annotated stable `vX.Y.Z` tag whose value matches
`[workspace.package].version` starts the `Release` workflow. It builds the
Windows Server Node MSI again from the tagged source without signing inputs.
A separate protected `release-signing` job downloads that single unsigned MSI,
signs it, optionally timestamps it, verifies the signer, creates the matching
signed stable manifest, then publishes the MSI, manifest, signed client
sideload assets, and `SHA256SUMS` on the matching GitHub Release page.

Configure these values before tagging:

- repository variable `BERRYKEEP_WINDOWS_SIGNING_CERTIFICATE_THUMBPRINT` -
  normalized SHA-1 thumbprint of the release certificate; this is public and
  is embedded in the MSI updater configuration before signing;
- environment secret `BERRYKEEP_WINDOWS_SIGNING_CERTIFICATE_B64` -
  base64-encoded PFX;
- environment secret `BERRYKEEP_WINDOWS_SIGNING_CERTIFICATE_PASSWORD` - PFX
  password;
- environment variable `BERRYKEEP_WINDOWS_TIMESTAMP_URL` - approved RFC-3161
  endpoint, required for public releases and optional for self-signed tests.

Keep the PFX and its password as *environment* secrets in `release-signing`,
not repository secrets. Require independent environment approval, prevent
self-approval, disallow administrator bypass, and limit the environment to
the protected default branch. Start a protected signing run through
`workflow_dispatch` from that branch. The signing job checks out the protected
default branch only for the minimal signing utilities; the MSI itself is always
built from the requested release tag. This also lets `workflow_dispatch` repair
a failed publication of an existing immutable tag without recreating it.

The unsigned release artifact has one-day retention and is never published.
Protect `.github/workflows/release.yml` and
`windows/server-node-installer/{Sign-Msi.ps1,New-ReleaseManifest.ps1}` with
code-owner review. Never reuse the self-signed Store/MSIX development
certificate for this release signing path.

## Test-only self-signed Server Node releases

For a controlled test, create a distinct self-signed Server Node certificate.
It produces an untrusted-publisher warning when the MSI is installed, so do
not use it for a public release. The updater still pins the exact certificate
thumbprint for the signed manifest and MSI.

Run this on a secure Windows machine, outside the repository:

```powershell
$certificate = New-SelfSignedCertificate `
  -Type CodeSigningCert `
  -Subject 'CN=BerryKeep Server Node Test Signing' `
  -CertStoreLocation 'Cert:\CurrentUser\My' `
  -KeyAlgorithm RSA `
  -KeyLength 3072 `
  -HashAlgorithm SHA256 `
  -KeyExportPolicy Exportable `
  -KeySpec Signature `
  -NotAfter (Get-Date).AddYears(1) `
  -FriendlyName 'BerryKeep Server Node Test Signing'

$pfxPassword = Read-Host -AsSecureString 'Choose a PFX password'
$pfxDirectory = 'C:\secure'
New-Item -ItemType Directory -Path $pfxDirectory -Force | Out-Null
$pfxPath = Join-Path $pfxDirectory 'berrykeep-server-node-test.pfx'
Export-PfxCertificate -Cert $certificate.PSPath -FilePath $pfxPath -Password $pfxPassword | Out-Null
$certificate.Thumbprint
[Convert]::ToBase64String([System.IO.File]::ReadAllBytes($pfxPath)) | Set-Clipboard
```

Configure the returned thumbprint as the repository variable
`BERRYKEEP_WINDOWS_SIGNING_CERTIFICATE_THUMBPRINT`. Base64-encode the PFX and
store it as the `release-signing` environment secret
`BERRYKEEP_WINDOWS_SIGNING_CERTIFICATE_B64`; store the password as
`BERRYKEEP_WINDOWS_SIGNING_CERTIFICATE_PASSWORD`. Leave
`BERRYKEEP_WINDOWS_TIMESTAMP_URL` unset for this test path. Do not commit the
PFX, password, or Base64 value. The final command copies the Base64 value to
the clipboard; paste it into GitHub immediately and clear the clipboard.

The normal `Win Server MSI` CI job remains intentionally unsigned and uploads
only a short-lived validation artifact. Never publish that artifact.

The validation job does not run on ordinary pushes or manual CI runs. Add the
`ci:windows-server-node-msi` label to a pull request to request it, or push a
stable `vX.Y.Z` release tag to run it automatically alongside the signed
release workflow.

## Signed Windows client sideload releases

The `Release` workflow also creates a Windows client test-release artifact.
It builds the MSIX from the requested immutable release tag with
`Build-StoreUploadPackage.ps1 -SkipSigning`, then passes the single unsigned
MSIX to a separate protected `windows-client-signing` job. That job checks out
the protected default branch only for `Sign-Msix.ps1` and
`New-MsixUploadPackage.ps1`, verifies the certificate and manifest publisher,
signs the MSIX without contacting a timestamp server, and creates an
`.msixupload` from the signed package.

Configure these values before a client-signed release:

- repository variable
  `BERRYKEEP_WINDOWS_CLIENT_SIGNING_CERTIFICATE_THUMBPRINT` - normalized
  SHA-1 thumbprint of the client PFX;
- environment secret
  `BERRYKEEP_WINDOWS_CLIENT_SIGNING_CERTIFICATE_B64` - base64-encoded PFX;
- environment secret
  `BERRYKEEP_WINDOWS_CLIENT_SIGNING_CERTIFICATE_PASSWORD` - PFX password.

Keep both secrets in the `windows-client-signing` environment, not
as repository secrets. Configure independent approval, prevent
self-approval/admin bypass, and limit the environment to the protected
default branch. Run a protected client signing release through
`workflow_dispatch` from that branch.
The certificate subject must exactly match the `Publisher` in
`windows/thumbnail-provider/AppxManifest.xml`; the signing helper refuses a
mismatch. Protect `.github/workflows/release.yml` and
`windows/thumbnail-provider/{Sign-Msix.ps1,New-MsixUploadPackage.ps1}` with
code-owner review.

The unsigned MSIX has one-day retention and is never published. The public
GitHub Release includes the signed client MSIX and its public certificate for
controlled sideload testing:

- `berrykeep-client-<version>.msix` for a controlled sideload test;
- `berrykeep-client-<version>.cer`, the public certificate to import into
  `LocalMachine\TrustedPeople` on that test machine;

The signed `release-windows-client` Actions artifact has fourteen-day
retention and additionally contains
`berrykeep-client-<version>.msixupload` for a later Partner Center upload.
The Store package remains an intentional Partner Center step; the Store
handles the final consumer-package signing.

## Android release builds on pull requests

Pull requests run the Android debug checks by default. To request the signed
internal release APKs, add the `ci:android-release` label to the pull request.
The label triggers a workflow run immediately and remains effective for later
pushes to the pull request while it is present.

The Android Server Node release APK is intentionally excluded from ordinary
`main` pushes and manual CI runs. It is built only for a pull request bearing
that label or for an explicit stable `vX.Y.Z` release tag.

This requires the repository secrets `BERRYKEEP_ANDROID_INTERNAL_RELEASE_STORE_B64`
and the corresponding release-signing credentials. For pull requests from
forks, GitHub does not expose these secrets to the standard `pull_request`
workflow, so the release legs remain unavailable there by design.

## iOS release archive builds on pull requests

Pull requests run the `ios-build` simulator test suite by default but skip the
`Release` archive, signing/export, and artifact-upload steps. To request them,
add the `ci:ios-release` label to the pull request. The label triggers a
workflow run immediately and remains effective for later pushes to the pull
request while it is present.

Ordinary `main` pushes, tag pushes, and manual `workflow_dispatch` runs always
build the `Release` archive, matching the Android release-variant behavior.
The `ios-build` job still reports `success` on a pull request without the
label: the skipped steps are not failures, so the `Required CI` aggregate
check (which depends on `ios-build`) is unaffected.

## Required checks (branch protection alignment)

The web smoke matrix uses Ubuntu 24.04 because the locked Playwright version
supports that browser host. Update the runner and Playwright together; a moving
`ubuntu-latest` image can fail browser installation before any smoke test runs.

For branch `main`, require these stable aggregate status checks:

- `Required CI`
- `Required coverage`
- `Required system tests`

The aggregate jobs are the branch-protection contract. `Required CI` covers
`workspace-check`, `rustfmt`, `clippy`, `unit-tests`, `ios-build`, and the
generic static x86_64 Server Node build;
`Required coverage` covers the coverage lane; and `Required system tests`
covers every operating-system entry in the system-test matrix plus the
Linux-only QUIC network-namespace test. The aggregate jobs always report a
terminal result and accept an intentionally skipped dependency. This keeps
branch protection stable when a future impact gate skips a lane that cannot
be affected by the pull request.

Do not require the implementation job names directly. Matrix expansion and
future job-level impact conditions may change those names or skip those jobs,
while the three aggregate names above remain stable. `Bazel unit` remains
advisory until the native Bazel suite has parity with the required Cargo unit
test lane and its workflow reports a result for every pull request.

Optional (recommended separately):

- `cargo-audit`
- `cargo-deny`

Why: CI lanes are intentionally split between stable and nightly. Requiring
exactly these aggregate checks prevents accidental bypass (missing nightly
lane) or false blocking (obsolete, matrix-expanded, or intentionally skipped
implementation checks).

## Pull request cache policy

Pull request jobs restore the shared Rust caches but do not write them:

- sccache keeps `SCCACHE_GHA_ENABLED=true` and sets
  `SCCACHE_GHA_RW_MODE=READ_ONLY` for pull requests, so compiler artifacts
  already cached on `main` remain available;
- every `Swatinem/rust-cache` path, including the shared Android composite
  action, uses `save-if: ${{ github.event_name != 'pull_request' }}`.
- the Focal ARM64 package build restores its mounted on-disk sccache with
  `actions/cache/restore`, then runs `actions/cache/save` only for trusted
  non-pull-request events.
- the checksum-pinned Zig toolchain used for static Server Node builds is
  restored on pull requests and saved only by trusted non-pull-request events.

GitHub scopes pull request cache writes to the pull request merge ref. Those
entries are not reusable by `main` or unrelated pull requests, so allowing
them to accumulate only increases cache churn and eviction pressure. Trusted
non-pull-request runs keep write access: pushes to `main`, scheduled runs,
manual dispatches, and release workflows continue to seed reusable caches.

## Local required-check reproduction

From the repo root, the closest local equivalent to the required branch-protection set is:

```bash
just ci-required
```

That expands to these exact required-check reproductions:

```bash
cargo fmt --all -- --check
cargo +stable check --workspace
cargo +stable clippy --workspace --all-targets -- -D warnings
cargo +stable test --workspace
./scripts/build-static-server-node.sh \
	--target x86_64-unknown-linux-musl \
	--variant-id x86_64-generic \
	--run-smoke always
cargo +stable llvm-cov \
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
cd web && pnpm test:e2e:client-ui
cd web && pnpm test:e2e:server-admin
cd web && pnpm test:e2e:server-admin-rust
cd web && pnpm test:e2e:server-admin-setup-rust
cargo +nightly -Z bindeps test --manifest-path tests/system-tests/Cargo.toml --lib
# Linux only:
cargo +nightly -Z bindeps test --manifest-path tests/system-tests/Cargo.toml \
	--test quic_network -- --test-threads=1 --nocapture
```

Pass or fail rule:

- Each command must exit `0`.
- The static Server Node command must verify a static x86_64 ELF, execute its
  `--version` smoke test, and emit an archive plus checksum below
  `target/static-server-node/`.
- `coverage` must stay at or above the `--fail-under-lines 68` floor.
- `unit-tests` already excludes `tests/system-tests` implicitly because the workspace root excludes that crate; nightly system coverage belongs only to the `system-tests` lane.
- On Linux, `unit-tests` now also covers the packaged config-app handoff regression through `apps/config-app/tests/package_handoff.rs`, because that integration test is part of the normal `cargo test --workspace` run on `ubuntu-latest`.
- The `ios-build` lane is macOS-only. Reproduce it locally with:

```bash
just ci-ios
```

- On macOS, `just ci-required-macos` reproduces the full required set including the iOS lane.

Server Node HTTP and TLS listeners give in-flight requests five seconds to
finish after a shutdown signal, then close the remaining connections. The
`http_listeners_bound_shutdown_with_stalled_requests` SDK unit test holds
requests open on the public, S3, and local-status HTTP listeners to verify
that they cannot block process teardown indefinitely.

## Portable Server Node artifacts and packages

The `Static Server Node (x86_64)` job runs on every normal CI invocation and
is part of `Required CI`. It builds `x86_64-unknown-linux-musl`, rejects an ELF
interpreter or `DT_NEEDED` entry, executes the binary, and uploads
`static-server-node-linux-amd64` with checksums and build metadata.

The `Server Node Debian packages` workflow builds
`aarch64-unknown-linux-musl` and `x86_64-unknown-linux-musl` once each with
Zig on an x86_64 runner. It validates both static artifacts and runs the
AArch64 `--version` smoke test under QEMU. Its `Focal A64`, `Trixie A64`,
`Focal AMD64`, `Trixie AMD64`, and `Noble AMD64` package matrix entries each
verify the matching artifact inside the target distribution container and use
`build-local-debs.sh --server-node-only --static-server-node-artifact` to
assemble only the portable `berrykeep-server-node` package. They do not compile
or execute a target binary in the distribution container.

On pull requests, add the `ci:debian-packages` label to run the Focal/Trixie
ARM64 and Focal/Trixie/Noble AMD64 Server Node matrices, plus the existing
AMD64 binary-package handoff. `Linux binaries` builds the AMD64 non-server
bundle, and `Debian packages` combines it with the static Server Node to
produce the complete AMD64 package set. The Server Node matrix produces only
`berrykeep-server-node` for each target suite.

For a local static build, install the web workspace dependencies and ELF tools,
then run:

```bash
cd web && pnpm install --frozen-lockfile && cd ..
just static-server-node-x86-64
```

See [Portable Static Server-Node Package Strategy](portable-server-node-package-strategy.md)
for the supported CPU ABI matrix and the remaining repository migration work.

## iOS CI artifacts

The `ios-build` lane runs on `macos-latest` and covers:

- `cargo test -p ios-app`
- `swift test` in `apps/apple-file-provider`
- `xcodebuild test` for the `BerryKeepIosProject` scheme on a dynamically selected iPhone simulator, with an explicit boot-and-wait step to avoid flaky first-launch failures on macOS runners
- a `Release` archive for `BerryKeepIosApp`, on pushes/tags/manual runs or on a
  pull request labeled `ci:ios-release` (see
  [iOS release archive builds on pull requests](#ios-release-archive-builds-on-pull-requests))

Signed archives use manual signing with the imported certificate and select
the installed app and File Provider profiles separately by product name.
`apps/apple-file-provider/scripts/archive-ios-app.sh` owns these archive
settings; its tests also resolve the actual Xcode build settings without
requiring signing credentials.

The `BerryKeepIosProject` XCTest bundle is intentionally unhosted: it links only the shared Apple modules and no longer depends on launching `BerryKeepIosApp` in the simulator.

Artifact behavior:

- When Apple signing secrets are not configured, CI uploads an unsigned `Release` `.xcarchive` for inspection.
- When Apple signing secrets are configured, CI also exports a downloadable `.ipa` for manual device installation with `Release` performance characteristics.
- When TestFlight upload is explicitly enabled, the signed `app-store-connect` IPA is also uploaded to App Store Connect. Apple processes the build asynchronously; assign the processed build to a TestFlight group in App Store Connect before external testers can install it.

Configure these repository secrets for signed iOS artifacts:

- `IRONMESH_IOS_SIGNING_CERT_B64` — base64-encoded `.p12` signing certificate
- `IRONMESH_IOS_SIGNING_CERT_PASSWORD` — password for that `.p12`
- `IRONMESH_IOS_APP_PROFILE_B64` — base64-encoded provisioning profile for `dev.berrykeep.apple.iosapp`
- `IRONMESH_IOS_EXTENSION_PROFILE_B64` — base64-encoded provisioning profile for `dev.berrykeep.apple.iosapp.fileprovider`

To enable CI uploads to TestFlight, create an App Store Connect API key with the
Developer, App Manager, Admin, or Account Holder role, then configure these
repository secrets (the private key is the downloaded `.p8` file, base64-encoded
without changing its contents):

- `IRONMESH_APP_STORE_CONNECT_API_KEY_ID` — App Store Connect API key ID
- `IRONMESH_APP_STORE_CONNECT_API_ISSUER_ID` — App Store Connect issuer ID
- `IRONMESH_APP_STORE_CONNECT_API_PRIVATE_KEY_B64` — base64-encoded API-key `.p8`

Also configure these repository variables:

- `IRONMESH_IOS_EXPORT_METHOD` — set to `app-store-connect`
- `IRONMESH_IOS_TESTFLIGHT_UPLOAD_ENABLED` — set to `true`

The workflow also accepts the legacy `app-store` export value for older Xcode
installations, but `app-store-connect` is the current Xcode spelling.

For this export method, use an Apple Distribution certificate and App Store
provisioning profiles for both the host app and its File Provider extension;
development and ad-hoc profiles cannot be uploaded to TestFlight.

The workflow only uploads after a signed export, and a requested release build
fails early when this explicit switch is on but its signing or App Store Connect
credentials are missing. Do not set the switch for repositories where
pull-request builds should never appear in TestFlight; a PR additionally needs
the `ci:ios-release` label to reach the upload step.

Both provisioning profiles must grant the App Group `group.dev.berrykeep.apple.shared`
and the resolved Keychain Sharing group
`<AppIdentifierPrefix>dev.berrykeep.apple.shared-keychain`. The source entitlement uses
`$(AppIdentifierPrefix)`; Xcode expands that build-setting placeholder to the signing
team/app-identifier prefix in the built plist and entitlement. Regenerate the profiles
after enabling either capability. Any future signed macOS host and extension profiles
must grant the same pair of shared-access entitlements.

Integration note: PR #93 changes the final iOS File Provider bundle identifier from
`dev.berrykeep.apple.iosfileprovider` to `dev.berrykeep.apple.iosapp.fileprovider` and
overlaps `project.yml`, the generated `project.pbxproj`, and this signing setup. After
both changes land, replace the extension profile with one for the nested PR #93 bundle
identifier that grants both shared-access capabilities above. Whichever PR lands second
must reconcile the generated project and preserve `BerryKeepSharedAccess.entitlements`
for both the iOS host and extension configurations.

Optional repository variable:

- `IRONMESH_IOS_EXPORT_METHOD` — defaults to `development`; set to `ad-hoc` when you want shareable sideload builds for registered devices.

Useful per-lane shortcuts:

- `just ci-stable`
- `just coverage`
- `just ci-web-smoke`
- `just test-system-nightly`
- `just test-quic-network` (Linux only)

## GitHub Actions cache scope

Pull-request workflows restore `Swatinem/rust-cache` entries from the default
branch but do not publish new archive entries into the pull request's isolated
merge-ref scope. Trusted `push`, `schedule`, and `workflow_dispatch` runs still
refresh those archives. This prevents short-lived pull-request archives from
evicting reusable default-branch cache entries.

The `Cache cleanup` workflow runs when a pull request closes and repeatedly
deletes batches of the largest entries under its exact
`refs/pull/<number>/merge` scope. The cleanup is intentionally capped at 800
entries: the built-in `GITHUB_TOKEN` has a 1,000-request-per-hour REST API
limit, and each cache needs an individual delete request. Deletes are spaced
one second apart to stay below GitHub's secondary mutation limits. The final
log reports any entries left after the bounded cleanup.

This reclaims entries written by legacy or misconfigured cache clients while
leaving API capacity for other workflows. Pull-request cache writers should
still use restore-only mode so that the bounded cleanup normally removes every
remaining entry. The cleanup job never checks out or executes pull-request code
and has only `actions: write` plus `contents: read` permission.

## Nightly lane fails, stable lanes pass

This usually means the failure is isolated to `tests/system-tests` and/or nightly `bindeps` behavior.

### 1) Reproduce locally with the same command

```bash
cargo +nightly -Z bindeps test --manifest-path tests/system-tests/Cargo.toml --lib
```

The OS integration binary artifact is built only on Linux and Windows, matching
its platform-specific tests. Portable tests can therefore be reproduced on macOS
without building the Linux FUSE adapter.

Server-child shutdown failures include bounded stdout/stderr log tails. Use the
last shutdown phase marker to distinguish listener or network cleanup from the
server binary's final runtime drain.

For a single test:

```bash
cargo +nightly -Z bindeps test --manifest-path tests/system-tests/Cargo.toml --lib -- tests::<name> --exact --nocapture
```

For the Linux-only NAT, firewall, and QUIC route tests:

```bash
sudo apt-get install iproute2 nftables
sysctl kernel.unprivileged_userns_clone
sysctl kernel.apparmor_restrict_unprivileged_userns  # Ubuntu 24.04+
just test-quic-network
```

`kernel.unprivileged_userns_clone` must be `1`. On Ubuntu 24.04 and newer,
`kernel.apparmor_restrict_unprivileged_userns` must be `0`. The test uses
Patchbay network namespaces and therefore requires `nft`, `tc`, and
unprivileged user namespaces; it does not require root at runtime.

The serial test suite starts the real Rendezvous service, Server Node, and
BerryKeep Client CLI in separate Patchbay network namespaces. It covers:

- IPv4 EIM/APDF (`Nat::Home`) on both peers, without an additional firewall,
  and requires Iroh to migrate the pooled Direct QUIC connection from relay to
  a direct hole-punched path;
- the Patchbay `Hotel` profile (symmetric NAT and UDP blocked), with the Iroh
  relay enabled, and requires a relay-assisted Direct QUIC path;
- the same blocked-UDP profile with the Iroh relay disabled, and requires the
  BerryKeep relay tunnel to remain usable;
- a fault endpoint placed before a healthy rendezvous endpoint. The client
  must race both Iroh relay-ticket requests and establish relay-assisted Direct
  QUIC through the healthy endpoint without exhausting the three-second budget.

The CLI exercises the same client SDK and managed routing implementation used
by app shells, so no phone simulator is needed for these transport assertions.
Client-SDK tests separately hold every configured Iroh ticket endpoint open
beyond the three-second budget and verify that Direct-only continuation or
failure remains bounded. The blocked-UDP scenario without Iroh relay separately
verifies the BerryKeep relay fallback.
The Home-NAT case also runs the Rendezvous relay's UDP QUIC Address Discovery
(QAD) endpoint. Without QAD, peers behind separate NATs cannot learn their
public UDP mappings and Iroh correctly remains on its packet-forwarding relay.

### 2) Verify stable lanes are still healthy

```bash
cargo +stable check --workspace
cargo +stable clippy --workspace --all-targets -- -D warnings
cargo +stable test --workspace
```

### 3) Common root causes

- Nightly toolchain drift (new nightly behavior/regression).
- `bindeps`/artifact path changes.
- Timing-sensitive system test behavior.
- Environment assumptions in system tests (ports, startup timing).
- Missing Linux network-namespace prerequisites (`nft`, `tc`, or user namespaces).

### 4) Fast mitigation options

- Temporarily pin nightly to the last known good date in `rust-toolchain.toml`.
- Re-run failed system test with `--nocapture` and increase polling retries if truly timing-related.
- Keep stable lanes unchanged while fixing only the nightly/system-test path.

### 5) If branch protection blocks urgent merge

- Do **not** remove required checks globally.
- Use a small targeted fix PR for nightly lane only.
- Revert only the offending nightly/system-test change if needed, then follow up with a proper fix.

## Linux Rendezvous release publication

`Release` also calls the reusable `Linux Rendezvous release` workflow and gates
public publication on its signed static x86_64 MUSL artifact. Signing reuses the
protected `apt-repository` environment and its pinned archive key. Pull requests
exercise unsigned builds and packaging regression tests without publication.
For an existing immutable tag, dispatch `rendezvous-release.yml` from `main`
with its `tag` input to append only the Linux assets. See
[Linux Rendezvous release artifacts](linux-rendezvous-release.md) for signing
inputs, provenance checks, repair behavior, and deployment verification.

## Advisory security checks

`cargo-audit` and `cargo-deny` are currently advisory-only for branch protection.

Run them before a release candidate or tag cut:

```bash
cargo audit
cargo deny --exclude system-tests check advisories licenses sources bans
```

Why advisory-only today:

- the protected merge contract is the six required checks above,
- the security workflow runs on push, pull request, schedule, and manual dispatch,
- `deny.toml` already contains one explicit advisory ignore for the optional Turso path, so release sign-off still needs human triage rather than blind pass or fail.

Release rule:

- New `cargo-audit` or `cargo-deny` findings require an explicit release decision in the checklist.
- Existing ignored findings must stay documented in `deny.toml` with a concrete rationale.

## Manual release validation

These are the minimum manual flows that should be exercised before a release candidate is signed off.

### 1. Local 4-node cluster smoke

```bash
scripts/local-cluster.sh start
scripts/local-cluster.sh status
curl --fail --silent --show-error --cacert data/local-cluster/tls/ca.pem https://127.0.0.1:18080/health >/dev/null
scripts/local-cluster.sh stop
```

Pass or fail rule:

- `status` shows all expected nodes as running.
- the HTTPS `/health` check succeeds with the generated local CA.
- `stop` leaves no stray node processes behind.

### 2. Direct client enroll and CRUD smoke

Issue a bootstrap from the local-cluster helper, enroll once, then round-trip one object:

```bash
scripts/local-cluster.sh start
scripts/local-cluster.sh bootstrap manual-cli 600 1 /tmp/berrykeep-client-bootstrap.json
cargo run -p cli-client -- \
	--bootstrap-file /tmp/berrykeep-client-bootstrap.json \
	--client-identity-file /tmp/berrykeep-client-bootstrap.client-identity.json \
	enroll \
	--label manual-cli
cargo run -p cli-client -- \
	--bootstrap-file /tmp/berrykeep-client-bootstrap.json \
	--client-identity-file /tmp/berrykeep-client-bootstrap.client-identity.json \
	put notes/manual.txt "hello manual release"
cargo run -p cli-client -- \
	--bootstrap-file /tmp/berrykeep-client-bootstrap.json \
	--client-identity-file /tmp/berrykeep-client-bootstrap.client-identity.json \
	get notes/manual.txt
scripts/local-cluster.sh stop
```

Pass or fail rule:

- `enroll` writes the client identity file successfully.
- `get notes/manual.txt` returns `hello manual release`.

### 3. Embedded rendezvous relay client path

Run the guide in [docs/manual-rendezvous-relay-test.md](manual-rendezvous-relay-test.md).

Pass or fail rule:

- both nodes complete zero-touch setup,
- one client identity enrolls successfully,
- the relay-forced bootstrap on node B can read the object written through node A.

### 4. Linux FUSE live mount

Reuse the bootstrap issued in the direct-enroll flow:

```bash
mkdir -p /tmp/berrykeep-mount
cargo run -p os-integration -- \
	--bootstrap-file /tmp/berrykeep-client-bootstrap.json \
	--mountpoint /tmp/berrykeep-mount
```

In another shell, verify one existing object is visible and one new write round-trips:

```bash
cat /tmp/berrykeep-mount/notes/manual.txt
printf 'hello from fuse\n' >/tmp/berrykeep-mount/notes/fuse.txt
cargo run -p cli-client -- \
	--bootstrap-file /tmp/berrykeep-client-bootstrap.json \
	--client-identity-file /tmp/berrykeep-client-bootstrap.client-identity.json \
	get notes/fuse.txt
```

Pass or fail rule:

- the mount comes up without authentication errors,
- `/tmp/berrykeep-mount/notes/manual.txt` is readable,
- the CLI read-back returns `hello from fuse`.

### 5. Folder-agent restart or resume

```bash
mkdir -p /tmp/berrykeep-folder-agent-root
cargo run -p berrykeep-folder-agent -- \
	--root-dir /tmp/berrykeep-folder-agent-root \
	--bootstrap-file /tmp/berrykeep-client-bootstrap.json \
	--client-identity-file /tmp/berrykeep-client-bootstrap.client-identity.json \
	--remote-refresh-interval-ms 500 \
	--local-scan-interval-ms 500
```

Stop the agent, make one remote change with the CLI and one local change in the root directory, then restart the same command.

Pass or fail rule:

- a remote file changed while the agent is stopped appears locally after restart,
- a local file created while the agent is stopped uploads after restart,
- no manual state cleanup is needed between runs.

### 6. Packaged Windows sync-root restart

Run the guide in [docs/manual-windows-sync-root-restart-test.md](manual-windows-sync-root-restart-test.md).

Release rule:

- Record one successful packaged Windows run that proves sync-root reconnection after restart or update before release sign-off.
