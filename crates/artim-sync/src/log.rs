//! Format 4. Each manifest is an ordered list of immutable change segments.
//! A fresh checkout needs only the latest manifest. A warm one reuses its prefix.
use super::*;
use crate::protocol::{FileRef, MAX_SEGMENT_BYTES, load_verified, snapshot_key};
use serde::Deserialize;
use std::collections::BTreeMap;

const TARGET: usize = 4 << 20;

#[derive(Default, Serialize, Deserialize)]
struct Manifest {
    sequence: u64,
    parent: Option<FileRef>,
    segments: Vec<FileRef>,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "lowercase")]
enum Change {
    Put(FileRecord),
    Artifact(Artifact),
    #[serde(rename = "delete_artifact")]
    DeleteArtifact {
        id: String,
    },
    Delete {
        id: String,
    },
}

fn segment_key(part: &FileRef) -> String {
    format!("segments/{}.jsonl", part.digest.path())
}

async fn cached(
    source: &dyn ReadStore,
    cache: &LocalStore,
    key: &str,
    r: &FileRef,
) -> Result<Vec<u8>> {
    if !cache.exists(key).await? {
        let raw = load_verified(source, key, r).await?;
        cache.put_immutable(key, &raw).await?;
    }
    Ok(load_verified(cache, key, r).await?)
}

async fn manifest(
    source: &dyn ReadStore,
    cache: &LocalStore,
    r: &FileRef,
    sequence: u64,
) -> Result<Manifest> {
    let key = snapshot_key(r);
    let raw = cached(source, cache, &key, r).await?;
    let m: Manifest = serde_json::from_slice(&raw).context(JsonSnafu { key })?;
    ensure!(
        m.sequence == sequence && m.parent.is_some() == (sequence > 1),
        DivergedSnafu
    );
    Ok(m)
}

#[derive(Default)]
pub(super) struct View {
    head: Option<Head>,
    segments: Vec<FileRef>,
    pub rows: BTreeMap<String, FileRecord>,
    pub artifacts: BTreeMap<String, Artifact>,
}

impl View {
    pub async fn local(cache: &LocalStore) -> Result<Self> {
        let mut view = Self::default();
        if let Some((raw, _)) = cache.get_versioned(HEAD).await? {
            view.advance(cache, cache, Head::decode(&raw)?).await?;
        }
        Ok(view)
    }

    pub fn matches(&self, inventory: &Inventory) -> bool {
        let rows = &inventory.files;
        self.artifacts.len() == inventory.artifacts.len()
            && inventory
                .artifacts
                .iter()
                .all(|a| self.artifacts.get(&a.id) == Some(a))
            && self.rows.len() == rows.len()
            && rows.iter().all(|r| self.rows.get(&r.id) == Some(r))
    }

    pub async fn advance(
        &mut self,
        source: &dyn ReadStore,
        cache: &LocalStore,
        head: Head,
    ) -> Result<()> {
        if self.head.as_ref() == Some(&head) {
            return Ok(());
        }
        let next = manifest(source, cache, &head.snapshot, head.sequence).await?;
        if let Some(base) = &self.head {
            ensure!(
                next.sequence > base.sequence && next.segments.starts_with(&self.segments),
                DivergedSnafu
            );
            let mut parent = next.parent.clone();
            for sequence in (base.sequence + 1..next.sequence).rev() {
                let r = parent.context(DivergedSnafu)?;
                parent = manifest(source, cache, &r, sequence).await?.parent;
            }
            ensure!(parent.as_ref() == Some(&base.snapshot), DivergedSnafu);
        }
        let mut pending = stream::iter(next.segments[self.segments.len()..].iter().map(
            |part| async move {
                let key = segment_key(part);
                ensure!(
                    part.size > 0 && part.size <= MAX_SEGMENT_BYTES as u64,
                    InvalidSnafu { id: &key }
                );
                let raw = cached(source, cache, &key, part).await?;
                ensure!(raw.ends_with(b"\n"), InvalidSnafu { id: &key });
                Ok::<_, Error>((key, raw))
            },
        ))
        .buffered(4);
        while let Some((key, raw)) = pending.try_next().await? {
            for line in raw[..raw.len() - 1].split(|b| *b == b'\n') {
                match serde_json::from_slice(line).context(JsonSnafu { key: &key })? {
                    Change::Put(row) => {
                        row.validate()?;
                        self.rows.insert(row.id.clone(), row);
                    }
                    Change::Artifact(item) => {
                        item.validate()?;
                        self.artifacts.insert(item.id.clone(), item);
                    }
                    Change::DeleteArtifact { id } => {
                        ensure!(self.artifacts.remove(&id).is_some(), InvalidSnafu { id });
                    }
                    Change::Delete { id } => {
                        ensure!(self.rows.remove(&id).is_some(), InvalidSnafu { id });
                    }
                }
            }
        }
        drop(pending);
        self.head = Some(head);
        self.segments = next.segments;
        Ok(())
    }

    pub async fn append(
        mut self,
        cache: &LocalStore,
        out: &LocalStore,
        inventory: &Inventory,
    ) -> Result<FileDelta> {
        let mut files = BTreeMap::new();
        let mut buf = Vec::new();
        let puts = inventory
            .files
            .iter()
            .filter(|&row| self.rows.remove(&row.id).as_ref() != Some(row))
            .collect::<Vec<_>>();
        let deletes = self.rows.into_keys().map(|id| Change::Delete { id });
        let artifacts = inventory
            .artifacts
            .iter()
            .filter(|a| self.artifacts.remove(&a.id).as_ref() != Some(a))
            .cloned()
            .map(Change::Artifact)
            .collect::<Vec<_>>();
        let dropped = self
            .artifacts
            .into_keys()
            .map(|id| Change::DeleteArtifact { id });
        for change in puts
            .into_iter()
            .cloned()
            .map(Change::Put)
            .chain(deletes)
            .chain(artifacts)
            .chain(dropped)
        {
            let mut line = serde_json::to_vec(&change).context(JsonSnafu { key: "file change" })?;
            line.push(b'\n');
            ensure!(line.len() <= MAX_SEGMENT_BYTES, TooLargeSnafu);
            if !buf.is_empty() && buf.len() + line.len() > TARGET {
                self.segments
                    .push(stage(cache, out, &mut files, &buf, segment_key).await?);
                buf.clear();
            }
            buf.extend(line);
        }
        if !buf.is_empty() {
            self.segments
                .push(stage(cache, out, &mut files, &buf, segment_key).await?);
        } else if let Some(head) = &self.head {
            return FileDelta::new(head.clone(), self.head, files);
        }
        let sequence = self
            .head
            .as_ref()
            .map_or(Some(1), |h| h.sequence.checked_add(1))
            .context(DivergedSnafu)?;
        let snapshot = Manifest {
            sequence,
            parent: self.head.as_ref().map(|h| h.snapshot.clone()),
            segments: self.segments,
        };
        let bytes = serde_json::to_vec(&snapshot).context(JsonSnafu { key: "snapshot" })?;
        let reference = stage(cache, out, &mut files, &bytes, snapshot_key).await?;
        FileDelta::new(Head::new(sequence, reference), self.head, files)
    }
}

async fn stage(
    cache: &LocalStore,
    out: &LocalStore,
    files: &mut BTreeMap<String, FileRef>,
    bytes: &[u8],
    key: fn(&FileRef) -> String,
) -> Result<FileRef> {
    let r = FileRef::new(bytes);
    let key = key(&r);
    cache.put_immutable(&key, bytes).await?;
    out.put_immutable(&key, bytes).await?;
    files.insert(key, r.clone());
    Ok(r)
}
