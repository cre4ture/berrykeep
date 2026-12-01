//! Keep immutable object selection identical across metadata, retries and staging.
use super::*;
use std::path::PathBuf;

#[derive(Clone, Copy)]
pub(super) struct ObjectReadSource<'a> {
    pub key: &'a str,
    pub snapshot: Option<&'a str>,
    pub version: Option<&'a str>,
    pub object_id: Option<&'a str>,
}

impl ObjectReadSource<'_> {
    pub fn validate(self) -> Result<()> {
        if let Some(id) = self.object_id {
            if id.trim().is_empty() || self.version.is_none_or(|version| version.trim().is_empty())
            {
                bail!("bound downloads require a nonempty object ID and version");
            }
            if self.snapshot.is_some() {
                bail!("bound object-version downloads cannot also select a snapshot");
            }
        }
        Ok(())
    }

    pub fn url(self, client: &BerryKeepClient) -> Result<Url> {
        self.validate()?;
        let mut url = client.store_key_url(self.key)?;
        append_optional_query(&mut url, "snapshot", self.snapshot);
        append_optional_query(&mut url, "version", self.version);
        append_optional_query(&mut url, "object_id", self.object_id);
        Ok(url)
    }

    pub fn staged_paths(self, root: &Path) -> Result<(PathBuf, PathBuf, PathBuf)> {
        self.validate()?;
        let Some(id) = self.object_id else {
            return Ok(staged_download_paths(
                root,
                self.key,
                self.snapshot,
                self.version,
            ));
        };
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"berrykeep-bound-object-download-v1");
        for field in [self.key, id, self.version.unwrap_or_default()] {
            hasher.update(&u64::try_from(field.len())?.to_le_bytes());
            hasher.update(field.as_bytes());
        }
        let stem = hasher.finalize().to_hex();
        Ok((
            root.join(format!("{stem}.bin")),
            root.join(format!("{stem}.part")),
            root.join(format!("{stem}.json")),
        ))
    }
}
