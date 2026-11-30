use anyhow::Result;
use rustls::RootCertStore;
use std::sync::Mutex;
use std::time::{Duration, Instant};

const UNAVAILABLE_STORE_RETRY_DELAY: Duration = Duration::from_secs(5 * 60);

static PLATFORM_ROOTS: PlatformRootCache = PlatformRootCache {
    roots: Mutex::new(None),
};

#[derive(Default)]
struct PlatformRootCache {
    roots: Mutex<Option<CachedPlatformRoots>>,
}

struct CachedPlatformRoots {
    roots: RootCertStore,
    retry_at: Option<Instant>,
}

impl PlatformRootCache {
    fn load(
        &self,
        load_native_certs: impl FnOnce() -> rustls_native_certs::CertificateResult,
    ) -> Result<RootCertStore> {
        self.load_at(Instant::now(), load_native_certs)
    }

    fn load_at(
        &self,
        now: Instant,
        load_native_certs: impl FnOnce() -> rustls_native_certs::CertificateResult,
    ) -> Result<RootCertStore> {
        // Entries are assigned only after a complete load. A loader or logging
        // panic leaves the previous snapshot intact, so poisoning is recoverable.
        let mut cached = self
            .roots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(entry) = cached.as_ref()
            && entry.retry_at.is_none_or(|retry_at| now < retry_at)
        {
            return Ok(entry.roots.clone());
        }
        let native = load_native_certs();
        let native_store_incomplete = !native.errors.is_empty();
        let roots = parse_native_roots(native);
        // A missing platform bundle is normal on private-only minimal images.
        // Bound repeated scans and warnings while still detecting later repairs.
        let retry_at = (roots.is_empty() || native_store_incomplete)
            .then_some(now + UNAVAILABLE_STORE_RETRY_DELAY);
        *cached = Some(CachedPlatformRoots {
            roots: roots.clone(),
            retry_at,
        });
        Ok(roots)
    }
}

/// Returns platform trust roots from the shared process cache.
///
/// Unavailable or partially loaded stores are retried after five minutes while
/// their readable roots remain usable. An empty snapshot allows callers to
/// retain their configured private CA fallback.
/// The first load and retry can perform blocking OS I/O; async callers should
/// call this from a blocking worker. Restart to reload an already complete store.
pub fn platform_root_certificates() -> Result<RootCertStore> {
    PLATFORM_ROOTS.load(rustls_native_certs::load_native_certs)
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

    #[test]
    fn concurrent_connections_load_platform_roots_once() {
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
        assert_eq!(loads.load(Ordering::SeqCst), 1);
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
            .load_at(now + UNAVAILABLE_STORE_RETRY_DELAY, || {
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
                    now + UNAVAILABLE_STORE_RETRY_DELAY - Duration::from_nanos(1),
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
                now + UNAVAILABLE_STORE_RETRY_DELAY - Duration::from_nanos(1),
                || panic!("partial stores must also respect the retry delay"),
            )
            .unwrap();

        let repaired_ca = test_ca();
        let repaired = parse_native_roots(native_certificates(repaired_ca.clone()));
        let healed = cache
            .load_at(now + UNAVAILABLE_STORE_RETRY_DELAY, || {
                native_certificates(repaired_ca)
            })
            .unwrap();
        assert!(
            healed.roots[0].subject_public_key_info == repaired.roots[0].subject_public_key_info,
            "the partial snapshot must be replaced after the retry delay"
        );
        cache
            .load_at(now + UNAVAILABLE_STORE_RETRY_DELAY * 2, || {
                panic!("a healthy repaired snapshot should remain cached")
            })
            .unwrap();
    }
}
