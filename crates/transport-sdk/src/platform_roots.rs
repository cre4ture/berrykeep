use anyhow::{Result, anyhow};
use rustls::RootCertStore;
use std::sync::Mutex;

static PLATFORM_ROOTS: PlatformRootCache = PlatformRootCache {
    roots: Mutex::new(None),
};

#[derive(Default)]
struct PlatformRootCache {
    roots: Mutex<Option<RootCertStore>>,
}

impl PlatformRootCache {
    fn load(
        &self,
        load_native_certs: impl FnOnce() -> rustls_native_certs::CertificateResult,
    ) -> Result<RootCertStore> {
        let mut cached = self
            .roots
            .lock()
            .map_err(|_| anyhow!("platform trust root cache lock poisoned"))?;
        if let Some(roots) = cached.as_ref() {
            return Ok(roots.clone());
        }
        let roots = parse_native_roots(load_native_certs());
        // Retry unavailable stores on the next connection. A usable snapshot is
        // shared for the process lifetime, independently of private CA rotation.
        if !roots.is_empty() {
            *cached = Some(roots.clone());
        }
        Ok(roots)
    }
}

pub(crate) fn platform_root_certificates() -> Result<RootCertStore> {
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
            "platform websocket trust roots are incomplete"
        );
    } else if certificates_ignored > 0 {
        tracing::debug!(
            certificates_added,
            certificates_ignored,
            "ignored unsupported platform websocket trust roots"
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
    fn unavailable_platform_store_can_recover_on_next_connection() {
        let cache = PlatformRootCache::default();
        assert!(
            cache
                .load(rustls_native_certs::CertificateResult::default)
                .unwrap()
                .is_empty()
        );
        let roots = cache.load(|| native_certificates(test_ca())).unwrap();
        assert_eq!(roots.len(), 1);
        assert_eq!(
            cache
                .load(|| panic!("a recovered usable store should be cached"))
                .unwrap()
                .len(),
            1
        );
    }
}
