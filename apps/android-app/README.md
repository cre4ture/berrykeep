# BerryKeep Android (initial MVP)

This is the BerryKeep Android app.

## Features (MVP)

- Enroll with a connection-bootstrap claim or import a connection-bootstrap bundle
- Connect through the Rust `client-sdk` using the routes advertised by that bundle
- Upload/download via the Rust `client-sdk` bridge
- Open the client Web UI in a browser-powered Custom Tab when available, with fallback to an in-app `WebView`
- Configure multiple folder-sync profiles (remote prefix <-> local folder)
- Continuous foreground folder sync with a periodic WorkManager one-shot as a recovery fallback;
  manual "Sync Now" wakes the continuous run instead of starting a competing reconciliation
- Missing Android folder grants pause only the affected SAF profiles. In **Sync**, use
  **Grant folder access** and select the original folder to resume; cancelling or selecting a
  different folder preserves the existing profile and its sync identity.
- Regranting requires the original tree URI and document provider because native startup state
  and modification history use that URI as their identity.
- Optional Rust-backed title latency monitor with configurable period; compact `D` (direct) or `R` (relay) result in the app bar
- App-bar diagnostic export that writes retained Android application events (including sanitized embedded WebView/JavaScript failures), current connection state, and Rust tracing output to a user-selected text file
- Connection diagnostics and exports mark a route active only when its latest use has
  a confirmed success within two seconds, with no subsequent failure or active cooldown.
  Attempt timestamps alone do not establish connectivity; historical successes do not
  keep the overview available after every previously healthy route has failed.

## Open in Android Studio

Open this folder as a project:

- `apps/android-app`

Android Studio will sync Gradle and let you run the `app` module.

Rust JNI integration is wired into the app Gradle build:

- `preBuild` runs `cargo ndk ... build` for Android ABIs
- generated `.so` files are packaged from the variant-specific
  `app/build/generated/rustJniLibs/debug` or `app/build/generated/rustJniLibs/release` directory
- JNI load name is `android_app` (`System.loadLibrary("android_app")`)

Prerequisites for native bridge builds:

- Rust toolchain installed
- `cargo-ndk` installed (`cargo install cargo-ndk`)
- Android NDK available in the Android SDK setup

## UI frame stability benchmark

The `macrobenchmark` module measures `FrameTimingMetric` while repeatedly
scrolling the onboarding screen for eight one-second polling windows. This
keeps frames flowing while the foreground status monitors run, so a periodic
main-thread stall is visible in `frameDurationCpuMs` and `frameOverrunMs`.

Run it on an API 31+ physical device with stable thermal and power conditions:

```bash
./gradlew :macrobenchmark:connectedBenchmarkAndroidTest
```

Gradle writes the benchmark JSON and Perfetto traces below
`macrobenchmark/build/outputs/connected_android_test_additional_output/`.
The regular CI job compiles the benchmark source, but intentionally does not
publish emulator timing as a performance signal; emulator measurements share
host resources and are not representative of phone UI performance.

## Internal release signing

`assembleRelease` uses a dedicated internal release key when these environment variables are set:

- `BERRYKEEP_ANDROID_INTERNAL_RELEASE_STORE_FILE`
- `BERRYKEEP_ANDROID_INTERNAL_RELEASE_STORE_PASSWORD`
- `BERRYKEEP_ANDROID_INTERNAL_RELEASE_KEY_ALIAS`
- `BERRYKEEP_ANDROID_INTERNAL_RELEASE_KEY_PASSWORD`

In GitHub Actions, store the keystore itself as base64 in `BERRYKEEP_ANDROID_INTERNAL_RELEASE_STORE_B64`, decode it to a file, then export `BERRYKEEP_ANDROID_INTERNAL_RELEASE_STORE_FILE` for Gradle before running `:app:assembleRelease`.

## Rust bridge notes

- JNI bridge class: `io.berrykeep.android.data.RustClientBridge`
- Rust exports implemented in: `apps/android-app/src/lib.rs`
- `BerryKeepApplication` initializes the process-wide Rust bridges with the
  Android application context before Iroh can construct its system DNS resolver.
- Native SAF and preferences callbacks consume pending Java exceptions before detaching a
  worker from the JVM, returning the Java error details through Rust instead of killing the app.
  Best-effort input stream cleanup preserves primary read errors and completed fingerprints
  even when closing the stream throws a second Java exception.
  Write, flush, commit, and abort failures retain their original Java type and message.
- Native connection diagnostics feed a process-wide Kotlin `StateFlow`; the UI observes that
  in-memory source directly. Durable connection-status snapshots are conflated on an IO worker and
  flushed when the app moves to the background, rather than re-reading and rewriting JSON on every
  UI polling tick.
- Current Rust-backed operations in repository:
  - `putObject`, `putObjectBytes`
  - `getObject`, `getObjectBytes` (latest-only path; snapshot/version still uses HTTP fallback)
  - `startWebUi` (starts embedded local web UI server and returns localhost URL)
