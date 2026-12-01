//! One owner per physical ancestor. A writable-sharing node is valid only
//! while its exact named directory origin remains held and independently proven.
use super::*;
use std::collections::HashMap;
use std::ops::Index;

#[derive(Debug)]
struct ParentNode {
    file: File,
    physical: (u32, u64),
    name: String,
}
#[derive(Debug)]
struct Boundary {
    index: usize,
    pin: File,
}
#[derive(Debug)]
pub(super) struct ParentSet {
    nodes: Vec<ParentNode>,
    #[cfg(test)]
    root_path: PathBuf,
    physical: HashMap<(u32, u64), usize>,
    pub(super) root: usize,
    boundary: Option<Boundary>,
    pub(super) origin: Option<anchor::DirectoryOrigin>,
}
impl Index<usize> for ParentSet {
    type Output = File;
    fn index(&self, index: usize) -> &File {
        &self.nodes[index].file
    }
}
impl ParentSet {
    pub(super) fn acquire(root: &Path) -> GuardResult<Self> {
        let (files, root_index) = open_root(root)?;
        let mut parents = Self {
            nodes: vec![],
            #[cfg(test)]
            root_path: root.to_owned(),
            physical: HashMap::new(),
            root: 0,
            boundary: None,
            origin: None,
        };
        for (index, file) in files.into_iter().enumerate() {
            let node = parents.insert(file, None)?;
            if index == root_index {
                parents.root = node;
            }
        }
        Ok(parents)
    }
    fn insert(&mut self, file: File, expected: Option<&str>) -> GuardResult<usize> {
        check_reparse(&file, true)?;
        let physical = local_file_identity(&file).map_err(NamespacePathError::Retry)?;
        let name = final_handle_name(&file)?;
        if expected.is_some_and(|expected| expected != name) {
            return Err(conflict("parent exact spelling or ancestry changed"));
        }
        if let Some(index) = self.physical.get(&physical) {
            if self.nodes[*index].name != name {
                return Err(conflict(
                    "physical ancestor reached through a different namespace binding",
                ));
            }
            return Ok(*index);
        }
        let index = self.nodes.len();
        self.physical.insert(physical, index);
        self.nodes.push(ParentNode {
            file,
            physical,
            name,
        });
        Ok(index)
    }
    pub(super) fn open_parent(&mut self, path: &str) -> GuardResult<(usize, String)> {
        let mut parent = self.root;
        let mut prefix = String::new();
        let mut components = path.split('/').peekable();
        while let Some(component) = components.next() {
            if components.peek().is_none() {
                return Ok((parent, component.into()));
            }
            if !prefix.is_empty() {
                prefix.push('\\');
            }
            prefix.push_str(component);
            let expected = format!(
                "{}\\{}",
                self.nodes[self.root].name.trim_end_matches('\\'),
                prefix
            );
            let file = open_relative(
                &self[parent],
                component,
                FILE_READ_ATTRIBUTES,
                FILE_SHARE_READ,
                true,
            )?;
            parent = self.insert(file, Some(&expected))?;
        }
        Err(conflict("empty namespace path"))
    }
    pub(super) fn identity(&self, index: usize) -> (u32, u64) {
        self.nodes[index].physical
    }
    pub(super) fn name(&self, index: usize) -> &str {
        &self.nodes[index].name
    }
    pub(super) fn validate(&self) -> GuardResult<()> {
        for node in &self.nodes {
            check_reparse(&node.file, true)?;
            if local_file_identity(&node.file).map_err(NamespacePathError::Retry)? != node.physical
                || final_handle_name(&node.file)? != node.name
            {
                return Err(conflict("held ancestor identity or spelling changed"));
            }
        }
        if let Some(boundary) = &self.boundary
            && !self
                .origin
                .as_ref()
                .is_some_and(|origin| origin.parent == boundary.index && origin.is_live())
        {
            return Err(conflict("weak parent has no live owned directory anchor"));
        }
        if let Some(origin) = &self.origin {
            origin.validate(self)?;
        }
        Ok(())
    }
    pub(super) fn with_origin<T>(
        &mut self,
        operation: impl FnOnce(&mut anchor::DirectoryOrigin, &Self) -> GuardResult<T>,
    ) -> GuardResult<T> {
        self.validate()?;
        // Moving the Rust owner does not close its native capability. Restore
        // it on every Result path before another ancestry check can run.
        let mut origin = self
            .origin
            .take()
            .ok_or_else(|| conflict("directory origin not prepared"))?;
        let result = operation(&mut origin, self);
        self.origin = Some(origin);
        result
    }
    pub(super) fn allow_rename(&mut self) -> GuardResult<()> {
        self.validate()?;
        if self.boundary.is_some() {
            return Ok(());
        }
        let origin = self
            .origin
            .as_ref()
            .filter(|origin| origin.is_live())
            .ok_or_else(|| conflict("write-sharing requires a live named directory origin"))?;
        let index = origin.parent;
        // Pin the original object while every ancestor is strong. The named
        // overlap uses the held final name, never a remote/configured spelling.
        // Old B remains live until the new capability has passed both proofs.
        let pin = super::super::open_read_attributes_file(Path::new(&self.nodes[index].name))
            .map_err(|e| {
                NamespacePathError::Retry(
                    anyhow::Error::new(e)
                        .context("pinning held target directory before sharing transition"),
                )
            })?;
        self.check_overlap(index, &pin)?;
        #[cfg(test)]
        run_hook(&self.root_path, ParentTransition::BeforeWeak);
        let weak = open_named_parent(&self.nodes[index].name, FILE_SHARE_READ | FILE_SHARE_WRITE)?;
        #[cfg(test)]
        run_hook(&self.root_path, ParentTransition::AfterWeak);
        self.check_overlap(index, &weak)?;
        self.nodes[index].file = weak;
        self.boundary = Some(Boundary { index, pin });
        self.validate()
    }
    fn check_overlap(&self, index: usize, file: &File) -> GuardResult<()> {
        check_reparse(file, true)?;
        if local_file_identity(file).map_err(NamespacePathError::Retry)?
            != self.nodes[index].physical
            || final_handle_name(file)? != self.nodes[index].name
        {
            return Err(conflict(
                "parent changed during overlapping capability handoff",
            ));
        }
        Ok(())
    }
    pub(super) fn strengthen(&mut self) -> GuardResult<()> {
        self.validate()?;
        if let Some(boundary) = &self.boundary {
            self.check_overlap(boundary.index, &boundary.pin)?;
            // Weak B still denies DELETE, its exact live anchor prevents an
            // in-place redirect, and all above-B components remain strong.
            #[cfg(test)]
            run_hook(&self.root_path, ParentTransition::BeforeStrong);
            let strong = open_named_parent(&self.nodes[boundary.index].name, FILE_SHARE_READ)?;
            #[cfg(test)]
            run_hook(&self.root_path, ParentTransition::AfterStrong);
            self.check_overlap(boundary.index, &strong)?;
            self.nodes[boundary.index].file = strong;
            self.boundary = None;
        }
        self.validate()
    }
    pub(super) fn is_weak(&self, index: usize) -> bool {
        self.boundary
            .as_ref()
            .is_some_and(|boundary| boundary.index == index)
    }
}
fn open_named_parent(name: &str, sharing: u32) -> GuardResult<File> {
    let name = crate::helpers::utf16_verbatim_path(Path::new(name));
    let raw = unsafe {
        CreateFileW(
            name.as_ptr(),
            FILE_READ_ATTRIBUTES | FILE_TRAVERSE | SYNCHRONIZE,
            sharing,
            std::ptr::null(),
            OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
            std::ptr::null_mut(),
        )
    };
    if raw == INVALID_HANDLE_VALUE {
        return Err(NamespacePathError::Retry(
            anyhow::Error::new(std::io::Error::last_os_error()).context(format!(
                "opening overlapping held-name directory capability sharing={sharing}"
            )),
        ));
    }
    Ok(unsafe { File::from_raw_handle(raw.cast()) })
}
fn conflict(reason: impl Into<String>) -> NamespacePathError {
    NamespacePathError::Conflict(reason.into())
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum ParentTransition {
    BeforeWeak,
    AfterWeak,
    BeforeStrong,
    AfterStrong,
}
#[cfg(test)]
type Hooks = HashMap<(String, ParentTransition), Box<dyn FnOnce() + Send>>;
#[cfg(test)]
static HOOKS: std::sync::LazyLock<std::sync::Mutex<Hooks>> =
    std::sync::LazyLock::new(Default::default);
#[cfg(test)]
fn run_hook(root: &Path, stage: ParentTransition) {
    let hook = HOOKS
        .lock()
        .unwrap()
        .remove(&(crate::path_operations::canonical_key(root), stage));
    if let Some(hook) = hook {
        hook();
    }
}
#[cfg(test)]
impl NamespacePathGuard {
    pub(crate) fn parent_transition_once(
        root: &Path,
        stage: ParentTransition,
        hook: impl FnOnce() + Send + 'static,
    ) {
        assert!(
            HOOKS
                .lock()
                .unwrap()
                .insert(
                    (crate::path_operations::canonical_key(root), stage),
                    Box::new(hook)
                )
                .is_none()
        );
    }
}
