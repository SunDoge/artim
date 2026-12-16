use super::{FileRecord, IoSnafu, Metadata, MetadataSnafu, Repository, Result};
use serde::{Serialize, de::DeserializeOwned};
use snafu::ResultExt;
use std::{fs::File, path::Path};

fn object(value: impl Serialize) -> Result<Metadata> {
    serde_json::to_value(value)
        .and_then(serde_json::from_value)
        .context(MetadataSnafu)
}

fn input(path: &Path) -> Result<File> {
    File::open(path).context(IoSnafu {
        operation: "open input file",
        path,
    })
}

impl Repository {
    /// Initialize only if the index is absent. Never replace an invalid index.
    pub fn open_or_init(root: impl AsRef<Path>) -> Result<Self> {
        let root = root.as_ref();
        let path = root.join("index.sqlite");
        if path.try_exists().context(IoSnafu {
            operation: "inspect local index",
            path,
        })? {
            Self::open(root)
        } else {
            Self::init(root)
        }
    }

    /// Stream a file into the repository without storing its original filename.
    pub fn add_file(
        &mut self,
        path: impl AsRef<Path>,
        metadata: impl Serialize,
    ) -> Result<FileRecord> {
        self.add(input(path.as_ref())?, None, object(metadata)?)
    }

    /// Import an in-memory buffer with a serializable metadata object.
    pub fn add_bytes(
        &mut self,
        bytes: impl AsRef<[u8]>,
        metadata: impl Serialize,
    ) -> Result<FileRecord> {
        self.add(bytes.as_ref(), None, object(metadata)?)
    }

    /// Merge a JSON object into existing metadata. Null removes a field.
    pub fn patch_metadata(&mut self, id: &str, patch: impl Serialize) -> Result<FileRecord> {
        self.update(id, None, None, object(patch)?)
    }

    /// Change the display name. An empty string clears it.
    pub fn rename(&mut self, id: &str, name: &str) -> Result<FileRecord> {
        self.update(id, None, Some(name), Metadata::new())
    }

    /// Replace only the bytes, keeping the identity, name and metadata.
    pub fn replace_file(&mut self, id: &str, path: impl AsRef<Path>) -> Result<FileRecord> {
        self.update(id, Some(&mut input(path.as_ref())?), None, Metadata::new())
    }
}

impl FileRecord {
    /// Deserialize application-specific metadata without cloning the JSON tree.
    pub fn metadata_as<T: DeserializeOwned>(&self) -> Result<T> {
        T::deserialize(&self.metadata).context(super::DecodeMetadataSnafu { id: &self.id })
    }
}
