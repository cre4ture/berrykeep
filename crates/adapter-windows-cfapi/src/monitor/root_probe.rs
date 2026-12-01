//! Root-registration evidence is lazy and scoped to one observation, never history.
use std::{cell::OnceCell, path::Path};

pub(crate) struct RootProbeContext<'a> {
    root: &'a Path,
    lookup: &'a dyn Fn(&Path) -> Option<bool>,
    registered: OnceCell<Option<bool>>,
}

fn root_registration(root: &Path) -> Option<bool> {
    crate::sync_root_identity::load_registered_sync_root_context(root)
        .ok()
        .map(|context| context.is_some())
}

impl<'a> RootProbeContext<'a> {
    pub(crate) fn new(root: &'a Path) -> Self {
        Self::with_lookup(root, &root_registration)
    }

    fn with_lookup(root: &'a Path, lookup: &'a dyn Fn(&Path) -> Option<bool>) -> Self {
        Self {
            root,
            lookup,
            registered: OnceCell::new(),
        }
    }

    pub(crate) fn ordinary_failure(
        &self,
        error: &anyhow::Error,
        attribute_placeholder: bool,
    ) -> bool {
        let registered = if !attribute_placeholder
            && super::error_chain_has_win32_hresult(
                error,
                windows_sys::Win32::Foundation::ERROR_INVALID_FUNCTION,
            ) {
            *self.registered.get_or_init(|| (self.lookup)(self.root))
        } else {
            None
        };
        super::probe_error_is_ordinary(error, attribute_placeholder, registered)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use windows_sys::Win32::Foundation::ERROR_INVALID_FUNCTION;

    fn invalid_function() -> anyhow::Error {
        crate::helpers::hresult_nonneg(
            (0x80070000u32 | ERROR_INVALID_FUNCTION) as i32,
            "injected ordinary file probe",
        )
        .unwrap_err()
    }

    #[test]
    fn root_probe_is_lazy_once_per_observation_and_refreshes_the_next_walk() {
        let calls = Cell::new(0);
        let registered = Cell::new(Some(false));
        let lookup = |_: &std::path::Path| {
            calls.set(calls.get() + 1);
            registered.get()
        };
        let context = RootProbeContext::with_lookup(std::path::Path::new("root"), &lookup);
        assert_eq!(calls.get(), 0);
        assert!(!context.ordinary_failure(&invalid_function(), true));
        assert_eq!(
            calls.get(),
            0,
            "positive hints must stay fail-closed without lookup"
        );
        for _ in 0..512 {
            assert!(context.ordinary_failure(&invalid_function(), false));
        }
        assert_eq!(calls.get(), 1);
        registered.set(Some(true));
        assert!(context.ordinary_failure(&invalid_function(), false));
        let next = RootProbeContext::with_lookup(std::path::Path::new("root"), &lookup);
        assert!(!next.ordinary_failure(&invalid_function(), false));
        assert_eq!(calls.get(), 2);
    }

    #[test]
    fn failed_root_lookup_remains_unknown_for_only_this_observation() {
        let calls = Cell::new(0);
        let lookup = |_: &std::path::Path| {
            calls.set(calls.get() + 1);
            if calls.get() == 1 { None } else { Some(false) }
        };
        let context = RootProbeContext::with_lookup(std::path::Path::new("root"), &lookup);
        for _ in 0..128 {
            assert!(!context.ordinary_failure(&invalid_function(), false));
        }
        assert_eq!(
            calls.get(),
            1,
            "failed root inspection must not repeat per file"
        );
        let next = RootProbeContext::with_lookup(std::path::Path::new("root"), &lookup);
        assert!(next.ordinary_failure(&invalid_function(), false));
        assert_eq!(calls.get(), 2);
    }

    #[test]
    fn root_context_never_caches_negative_file_classification_or_hydrates_cold_entries() {
        use crate::placeholder_metadata::{
            record_uploaded_object_state,
            tests::{create_clean_provider_placeholder, registered_test_sync_root},
        };
        let (root, provider) = registered_test_sync_root("root-probe-fresh-files");
        let path = root.root_path.join("entry");
        std::fs::write(&path, []).unwrap();
        let probes = RootProbeContext::new(&root.root_path);
        let inspect = |relative: &str| {
            super::super::snapshot_entry_with_placeholder_state_and_context(
                &root.root_path,
                relative,
                &root.root_path.join(relative),
                false,
                Ok(0),
                &probes,
            )
        };
        let ordinary = inspect("entry");
        assert!(!ordinary.is_placeholder);
        assert!(ordinary.placeholder_inspection_error.is_none());
        record_uploaded_object_state(&root.root_path, "entry", provider, "converted", "r1", None)
            .unwrap();
        let converted = inspect("entry");
        assert!(
            converted.is_placeholder,
            "same observation must probe an ordinary file again after in-place CFAPI conversion"
        );
        assert_eq!(
            converted.placeholder_object_id.as_deref(),
            Some("converted")
        );
        create_clean_provider_placeholder(&root.root_path, provider, "cold", "r2", "cold", 1);
        for _ in 0..2 {
            let cold = inspect("cold");
            assert!(cold.is_placeholder);
            assert!(cold.materialized_file.is_none());
            let state = cold.placeholder_state.unwrap();
            assert!(state.is_partial);
            assert_eq!(state.on_disk_data_size, 0);
            assert_eq!(state.modified_data_size, 0);
        }
    }
}
