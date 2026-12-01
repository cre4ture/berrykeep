//! Nonblocking admission covers queued, executing and finalizing FETCH_DATA.
//! An exclusive file handle alone cannot exclude an already queued callback.
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock, Weak};

#[derive(Default)]
pub(crate) struct NamespaceFetches(Mutex<State>);
#[derive(Default)]
struct State {
    readers: HashMap<u64, usize>,
    blocked: HashSet<u64>,
}
pub(crate) struct FetchAdmission {
    registry: Arc<NamespaceFetches>,
    id: u64,
    exclusive: bool,
}
impl FetchAdmission {
    pub(crate) fn covers_fetch(&self, registry: &Arc<NamespaceFetches>, id: u64) -> bool {
        !self.exclusive && self.id == id && Arc::ptr_eq(&self.registry, registry)
    }
}
impl Drop for FetchAdmission {
    fn drop(&mut self) {
        let mut state = self.registry.0.lock().unwrap_or_else(|e| e.into_inner());
        if self.exclusive {
            state.blocked.remove(&self.id);
        } else if let Some(count) = state.readers.get_mut(&self.id) {
            *count -= 1;
            if *count == 0 {
                state.readers.remove(&self.id);
            }
        }
    }
}
impl NamespaceFetches {
    pub(crate) fn for_root(root: &Path) -> Arc<Self> {
        static ROOTS: OnceLock<Mutex<HashMap<String, Weak<NamespaceFetches>>>> = OnceLock::new();
        let mut roots = ROOTS
            .get_or_init(Mutex::default)
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let key = crate::path_operations::canonical_key(root);
        if let Some(registry) = roots.get(&key).and_then(Weak::upgrade) {
            return registry;
        }
        roots.retain(|_, registry| registry.strong_count() != 0);
        let registry = Arc::new(Self::default());
        roots.insert(key, Arc::downgrade(&registry));
        registry
    }
    pub(crate) fn admit(self: &Arc<Self>, id: u64) -> Option<FetchAdmission> {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.blocked.contains(&id) {
            return None;
        }
        *state.readers.entry(id).or_default() += 1;
        Some(FetchAdmission {
            registry: self.clone(),
            id,
            exclusive: false,
        })
    }
    pub(crate) fn exclude(self: &Arc<Self>, id: u64) -> Option<FetchAdmission> {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.blocked.contains(&id) || state.readers.contains_key(&id) {
            return None;
        }
        state.blocked.insert(id);
        Some(FetchAdmission {
            registry: self.clone(),
            id,
            exclusive: true,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn queued_and_finalizing_fetches_exclude_effect_without_blocking_ingress() {
        let root = Path::new(r"C:\fetch-admission-test");
        let registry = NamespaceFetches::for_root(root);
        let executor = NamespaceFetches::for_root(Path::new(r"\\?\c:\FETCH-admission-test"));
        assert!(Arc::ptr_eq(&registry, &executor));
        let queued = registry.admit(42).unwrap();
        let finalizing = registry.admit(42).unwrap();
        assert!(executor.exclude(42).is_none());
        drop(queued);
        assert!(executor.exclude(42).is_none());
        drop(finalizing);
        let mutation = executor.exclude(42).unwrap();
        assert!(registry.admit(42).is_none());
        assert!(registry.admit(43).is_some());
        drop(mutation);
        assert!(registry.admit(42).is_some());
    }
}
