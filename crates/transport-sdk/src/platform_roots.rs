use anyhow::Result;
use rustls::RootCertStore;
use std::sync::Mutex;
use std::time::{Duration, Instant};

const PLATFORM_ROOT_CACHE_TTL: Duration = Duration::from_secs(5 * 60);
const REQUIRED_ROOT_RETRY_DELAY: Duration = Duration::from_secs(5);

static PLATFORM_ROOTS: PlatformRootCache = PlatformRootCache {
    roots: Mutex::new(None),
};

#[derive(Default)]
struct PlatformRootCache {
    roots: Mutex<Option<CachedPlatformRoots>>,
}

struct CachedPlatformRoots {
    roots: RootCertStore,
    loaded_at: Instant,
    generation: u64,
    load_failed: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PlatformRootRequirement {
    Required,
    PrivateCaFallback,
}

impl CachedPlatformRoots {
    fn is_fresh_for(&self, now: Instant, requirement: PlatformRootRequirement) -> bool {
        let ttl = if self.roots.is_empty() && requirement == PlatformRootRequirement::Required {
            REQUIRED_ROOT_RETRY_DELAY
        } else {
            PLATFORM_ROOT_CACHE_TTL
        };
        now < self.loaded_at + ttl
    }
}

impl PlatformRootCache {
    fn load(
        &self,
        load_native_certs: impl FnOnce() -> rustls_native_certs::CertificateResult,
    ) -> Result<RootCertStore> {
        self.load_with_clock(Instant::now, load_native_certs)
    }

    #[cfg(test)]
    fn load_at(
        &self,
        now: Instant,
        load_native_certs: impl FnOnce() -> rustls_native_certs::CertificateResult,
    ) -> Result<RootCertStore> {
        self.load_with_clock(|| now, load_native_certs)
    }

    fn load_with_clock(
        &self,
        clock: impl Fn() -> Instant,
        load_native_certs: impl FnOnce() -> rustls_native_certs::CertificateResult,
    ) -> Result<RootCertStore> {
        self.load_for(clock, PlatformRootRequirement::Required, load_native_certs)
    }

    fn load_for(
        &self,
        clock: impl Fn() -> Instant,
        requirement: PlatformRootRequirement,
        load_native_certs: impl FnOnce() -> rustls_native_certs::CertificateResult,
    ) -> Result<RootCertStore> {
        let now = clock();
        let observed_generation = {
            let cached = self
                .roots
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(entry) = cached.as_ref()
                && entry.is_fresh_for(now, requirement)
            {
                return Ok(entry.roots.clone());
            }
            cached.as_ref().map_or(0, |entry| entry.generation)
        };

        // OS and logging calls must not hold the shared cache lock. Another
        // connection can make progress even if one platform-store read stalls.
        let native = load_native_certs();
        let native_store_failed = !native.errors.is_empty();
        let roots = parse_native_roots(native);
        let load_failed = roots.is_empty() && native_store_failed;
        let loaded_at = clock();
        let mut cached = self
            .roots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(entry) = cached.as_ref()
            && (entry.generation != observed_generation
                || (entry.is_fresh_for(loaded_at, requirement)
                    && (!entry.load_failed || roots.is_empty())))
        {
            return Ok(entry.roots.clone());
        }
        // Successful publications advance the generation, including a clean
        // empty store that withdraws all roots. Failed empty reads only update
        // retry timing, so they cannot supersede a usable concurrent read.
        // A newer successful snapshot always wins, even after it expires.
        *cached = Some(CachedPlatformRoots {
            roots: roots.clone(),
            loaded_at,
            generation: if load_failed {
                observed_generation
            } else {
                observed_generation.wrapping_add(1)
            },
            load_failed,
        });
        Ok(roots)
    }
}

/// Returns platform trust roots from the shared process cache.
///
/// Usable snapshots expire after five minutes, including partially loaded stores.
/// Empty stores are retried after five seconds so callers that require platform
/// roots recover promptly. A successful newer snapshot supersedes older reads;
/// a failed empty read does not supersede a usable concurrent read.
/// Loading and refreshing perform blocking OS I/O outside the cache lock, so
/// async callers should call this from a blocking worker.
pub fn platform_root_certificates() -> Result<RootCertStore> {
    PLATFORM_ROOTS.load(rustls_native_certs::load_native_certs)
}

pub(crate) fn platform_root_certificates_with_private_ca_fallback() -> Result<RootCertStore> {
    PLATFORM_ROOTS.load_for(
        Instant::now,
        PlatformRootRequirement::PrivateCaFallback,
        rustls_native_certs::load_native_certs,
    )
}

pub(crate) fn parse_native_roots(native: rustls_native_certs::CertificateResult) -> RootCertStore {
    let mut roots = RootCertStore::empty();
    let (certificates_added, certificates_ignored) = roots.add_parsable_certificates(native.certs);
    let native_store_errors = native.errors.len();
    if certificates_added == 0 || native_store_errors > 0 {
        tracing::warn!(
            certificates_added,
            certificates_ignored,
            native_store_errors,
            "platform TLS trust roots are incomplete"
        );
    } else if certificates_ignored > 0 {
        tracing::debug!(
            certificates_added,
            certificates_ignored,
            "ignored unsupported platform TLS trust roots"
        );
    }
    roots
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair};
    use rustls::pki_types::CertificateDer;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn native_certificates(
        cert: CertificateDer<'static>,
    ) -> rustls_native_certs::CertificateResult {
        let mut result = rustls_native_certs::CertificateResult::default();
        result.certs.push(cert);
        result
    }

    fn test_ca() -> CertificateDer<'static> {
        let mut params = CertificateParams::new(Vec::new()).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params
            .self_signed(&KeyPair::generate().unwrap())
            .unwrap()
            .der()
            .clone()
    }

    fn failed_native_certificates() -> rustls_native_certs::CertificateResult {
        let mut result = rustls_native_certs::CertificateResult::default();
        result.errors.push(rustls_native_certs::Error {
            context: "test unavailable platform store",
            kind: rustls_native_certs::ErrorKind::Io {
                inner: std::io::Error::new(std::io::ErrorKind::NotFound, "bundle being replaced"),
                path: "test-platform-store.pem".into(),
            },
        });
        result
    }

    #[test]
    fn required_platform_roots_retry_empty_stores_without_the_full_cache_delay() {
        let cache = PlatformRootCache::default();
        let now = Instant::now();
        cache.load_at(now, failed_native_certificates).unwrap();
        let recovered = cache
            .load_at(now + REQUIRED_ROOT_RETRY_DELAY, || {
                native_certificates(test_ca())
            })
            .unwrap();
        assert!(
            !recovered.is_empty(),
            "required platform roots must recover promptly"
        );
    }

    #[test]
    fn usable_platform_roots_win_a_race_with_a_failed_empty_load() {
        let cache = PlatformRootCache::default();
        let now = Instant::now();
        let roots = cache
            .load_at(now, || {
                cache.load_at(now, failed_native_certificates).unwrap();
                native_certificates(test_ca())
            })
            .unwrap();
        assert!(
            !roots.is_empty(),
            "a failed racing read must not discard usable roots"
        );
        assert!(
            !cache
                .load_at(now, || panic!("usable roots must be cached"))
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn private_ca_fallback_keeps_backoff_without_delaying_required_roots() {
        let cache = PlatformRootCache::default();
        let now = Instant::now();
        cache
            .load_for(
                || now,
                PlatformRootRequirement::PrivateCaFallback,
                failed_native_certificates,
            )
            .unwrap();
        cache
            .load_for(
                || now + PLATFORM_ROOT_CACHE_TTL - Duration::from_nanos(1),
                PlatformRootRequirement::PrivateCaFallback,
                || panic!("private CA fallback should retain the full empty-store backoff"),
            )
            .unwrap();
        let required = cache
            .load_at(now + REQUIRED_ROOT_RETRY_DELAY, || {
                native_certificates(test_ca())
            })
            .unwrap();
        assert!(
            !required.is_empty(),
            "fallback callers must not delay required root recovery"
        );
    }

    #[test]
    fn failed_platform_read_cannot_replace_a_racing_usable_snapshot() {
        let cache = PlatformRootCache::default();
        let now = Instant::now();
        let roots = cache
            .load_at(now, || {
                cache
                    .load_at(now, || native_certificates(test_ca()))
                    .unwrap();
                failed_native_certificates()
            })
            .unwrap();
        assert!(
            !roots.is_empty(),
            "a failed read must reuse a newer successful snapshot"
        );
    }

    #[test]
    fn successful_empty_snapshot_preserves_root_withdrawal_during_a_race() {
        let cache = PlatformRootCache::default();
        let now = Instant::now();
        let roots = cache
            .load_at(now, || {
                cache
                    .load_at(now, rustls_native_certs::CertificateResult::default)
                    .unwrap();
                native_certificates(test_ca())
            })
            .unwrap();
        assert!(
            roots.is_empty(),
            "a successful newer withdrawal must remain authoritative"
        );
    }

    #[test]
    fn concurrent_connections_share_cached_platform_roots() {
        let cache = PlatformRootCache::default();
        let loads = AtomicUsize::new(0);
        let cert = test_ca();
        std::thread::scope(|scope| {
            let tasks: Vec<_> = (0..4)
                .map(|_| {
                    scope.spawn(|| {
                        cache
                            .load(|| {
                                loads.fetch_add(1, Ordering::SeqCst);
                                native_certificates(cert.clone())
                            })
                            .unwrap()
                    })
                })
                .collect();
            for task in tasks {
                assert_eq!(task.join().unwrap().len(), 1);
            }
        });
        assert!((1..=4).contains(&loads.load(Ordering::SeqCst)));
        assert_eq!(
            cache
                .load(|| panic!("a published snapshot must be reused"))
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn unavailable_platform_store_can_recover_after_retry_delay() {
        let cache = PlatformRootCache::default();
        let now = Instant::now();
        assert!(
            cache
                .load_at(now, rustls_native_certs::CertificateResult::default)
                .unwrap()
                .is_empty()
        );
        let roots = cache
            .load_at(now + PLATFORM_ROOT_CACHE_TTL, || {
                native_certificates(test_ca())
            })
            .unwrap();
        assert_eq!(roots.len(), 1);
        assert_eq!(
            cache
                .load(|| panic!("a recovered usable store should be cached"))
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn platform_cache_backs_off_unavailable_store_reads() {
        let cache = PlatformRootCache::default();
        let now = Instant::now();
        assert!(
            cache
                .load_at(now, rustls_native_certs::CertificateResult::default)
                .unwrap()
                .is_empty()
        );
        assert!(
            cache
                .load_at(
                    now + REQUIRED_ROOT_RETRY_DELAY - Duration::from_nanos(1),
                    || panic!("a cached failure must not repeat its scan or warning")
                )
                .unwrap()
                .is_empty(),
            "an unavailable store should not be rescanned on every connection"
        );
    }

    #[test]
    fn platform_cache_recovers_after_loader_panics() {
        let cache = PlatformRootCache::default();
        assert!(
            std::panic::catch_unwind(|| cache.load(|| panic!("test OS loader panic"))).is_err()
        );
        assert_eq!(
            cache.load(|| native_certificates(test_ca())).unwrap().len(),
            1
        );
    }

    #[test]
    fn partial_platform_store_recovers_after_retry_delay() {
        let cache = PlatformRootCache::default();
        let now = Instant::now();
        let mut partial = native_certificates(test_ca());
        partial.errors.push(rustls_native_certs::Error {
            context: "test partially readable platform store",
            kind: rustls_native_certs::ErrorKind::Io {
                inner: std::io::Error::new(std::io::ErrorKind::NotFound, "bundle being replaced"),
                path: "test-platform-store.pem".into(),
            },
        });
        let initial = cache.load_at(now, || partial).unwrap();
        assert_eq!(initial.len(), 1, "readable roots must remain usable");
        cache
            .load_at(
                now + PLATFORM_ROOT_CACHE_TTL - Duration::from_nanos(1),
                || panic!("partial stores must also respect the retry delay"),
            )
            .unwrap();

        let repaired_ca = test_ca();
        let repaired = parse_native_roots(native_certificates(repaired_ca.clone()));
        let healed = cache
            .load_at(now + PLATFORM_ROOT_CACHE_TTL, || {
                native_certificates(repaired_ca)
            })
            .unwrap();
        assert!(
            healed.roots[0].subject_public_key_info == repaired.roots[0].subject_public_key_info,
            "the partial snapshot must be replaced after the retry delay"
        );
        cache
            .load_at(
                now + PLATFORM_ROOT_CACHE_TTL * 2 - Duration::from_nanos(1),
                || panic!("a healthy repaired snapshot should remain cached within its TTL"),
            )
            .unwrap();
    }

    #[test]
    fn platform_cache_slow_load_does_not_block_other_connections() {
        let cache = std::sync::Arc::new(PlatformRootCache::default());
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let slow_cache = cache.clone();
        let slow = std::thread::spawn(move || {
            slow_cache.load(|| {
                started_tx.send(()).unwrap();
                release_rx.recv_timeout(Duration::from_secs(15)).unwrap();
                native_certificates(test_ca())
            })
        });
        started_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let fast = std::thread::spawn(move || {
            ready_tx
                .send(cache.load(|| native_certificates(test_ca())))
                .unwrap();
        });
        let ready = ready_rx.recv_timeout(Duration::from_secs(5));
        release_tx.send(()).unwrap();
        let slow_roots = slow.join().unwrap().unwrap();
        fast.join().unwrap();
        let fast_roots = ready
            .expect("one blocked OS read must not stall other connections")
            .unwrap();
        assert!(
            slow_roots.roots[0].subject_public_key_info
                == fast_roots.roots[0].subject_public_key_info,
            "a late load must reuse the already published fresh snapshot"
        );
    }

    #[test]
    fn platform_cache_refreshes_complete_stores_and_observes_root_removal() {
        let cache = PlatformRootCache::default();
        let now = Instant::now();
        let initial = cache
            .load_at(now, || native_certificates(test_ca()))
            .unwrap();
        let replacement = cache
            .load_at(now + PLATFORM_ROOT_CACHE_TTL, || {
                native_certificates(test_ca())
            })
            .unwrap();
        assert!(
            initial.roots[0].subject_public_key_info
                != replacement.roots[0].subject_public_key_info,
            "a complete platform snapshot must refresh after its TTL"
        );
        let removed = cache
            .load_at(
                now + PLATFORM_ROOT_CACHE_TTL * 2,
                rustls_native_certs::CertificateResult::default,
            )
            .unwrap();
        assert!(
            removed.is_empty(),
            "withdrawn platform roots must not remain trusted indefinitely"
        );
    }

    #[test]
    fn platform_cache_late_load_cannot_replace_a_newer_expired_snapshot() {
        let cache = PlatformRootCache::default();
        let now = Instant::now();
        let finished_at = now + PLATFORM_ROOT_CACHE_TTL * 2;
        let clock_reads = AtomicUsize::new(0);
        let replacement_ca = test_ca();
        let replacement = parse_native_roots(native_certificates(replacement_ca.clone()));
        let late = cache
            .load_with_clock(
                || {
                    if clock_reads.fetch_add(1, Ordering::SeqCst) == 0 {
                        now
                    } else {
                        finished_at
                    }
                },
                || {
                    // A second connection publishes while the first OS read
                    // stalls. Its newer snapshot expires before that read ends.
                    cache
                        .load_at(now, || native_certificates(replacement_ca))
                        .unwrap();
                    native_certificates(test_ca())
                },
            )
            .unwrap();
        assert!(
            late.roots[0].subject_public_key_info == replacement.roots[0].subject_public_key_info,
            "a late OS read must not republish roots older than the cached snapshot"
        );
        let refreshed = cache
            .load_at(finished_at, rustls_native_certs::CertificateResult::default)
            .unwrap();
        assert!(
            refreshed.is_empty(),
            "discarding a late load must not extend the newer snapshot's expiry"
        );
    }
}
