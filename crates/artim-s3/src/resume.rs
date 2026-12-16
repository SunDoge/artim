//! Persist only S3 upload IDs, part receipts and checksums. The published
//! object is still one ordinary, content-addressed blob.
use super::*;
use futures_util::{StreamExt, stream::FuturesUnordered};
use object_store::multipart::PartId;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Serialize, Deserialize)]
struct Checkpoint {
    upload: String,
    part_size: usize,
    parts: BTreeMap<usize, Receipt>,
}

#[derive(Serialize, Deserialize)]
struct Receipt {
    checksum: artim_core::Digest,
    etag: String,
}

impl Checkpoint {
    async fn save(&self, state: &LocalStore, name: &str) -> Result<(), StoreError> {
        let bytes =
            serde_json::to_vec(self).map_err(|e| remote(name, "encode S3 checkpoint", e))?;
        state.put_mutable(name, &bytes).await
    }
}

impl S3Store {
    pub(super) async fn resume_upload(
        &self,
        state: &LocalStore,
        key: &str,
        reader: &mut ByteReader<'_>,
        expected: &FileRef,
        part_size: usize,
    ) -> Result<(), StoreError> {
        let path = self.path(key)?;
        let name = format!("parts/{}.json", expected.digest);
        let mut checkpoint: Checkpoint = match state.get_versioned(&name).await? {
            Some((bytes, _)) => serde_json::from_slice(&bytes)
                .map_err(|e| remote(&name, "read S3 checkpoint", e))?,
            None => {
                let upload = self
                    .store
                    .create_multipart_opts(
                        &path,
                        PutMultipartOptions {
                            attributes: attributes(key, true),
                            ..Default::default()
                        },
                    )
                    .await
                    .map_err(|e| remote(key, "start S3 multipart upload", e))?;
                let initial = Checkpoint {
                    upload,
                    part_size,
                    parts: BTreeMap::new(),
                };
                initial.save(state, &name).await?;
                initial
            }
        };
        if checkpoint.part_size != part_size {
            return Err(StoreError::Integrity { key: key.into() });
        }
        let upload = checkpoint.upload.clone();
        let count = expected.size.div_ceil(part_size as u64) as usize;
        let mut hasher = Hasher::new(expected.digest.algorithm());
        let mut inflight = FuturesUnordered::new();
        let mut index = 0;
        while index < count || !inflight.is_empty() {
            while index < count && inflight.len() < 2 {
                let remaining = expected.size - index as u64 * part_size as u64;
                let mut bytes = vec![0; remaining.min(part_size as u64) as usize];
                reader
                    .read_exact(&mut bytes)
                    .await
                    .map_err(|e| remote(key, "read S3 part", e))?;
                hasher.update(&bytes);
                let checksum = artim_core::blake3(&bytes);
                let i = index;
                index += 1;
                if checkpoint
                    .parts
                    .get(&i)
                    .is_some_and(|p| p.checksum == checksum)
                {
                    continue;
                }
                let put = self.store.put_part(&path, &upload, i, bytes.into());
                inflight.push(async move { (i, checksum, put.await) });
            }
            if let Some((i, checksum, result)) = inflight.next().await {
                let part = match result {
                    Ok(part) => part,
                    Err(e) => return discard_expired(state, &name, key, e).await,
                };
                checkpoint.parts.insert(
                    i,
                    Receipt {
                        checksum,
                        etag: part.content_id,
                    },
                );
                checkpoint.save(state, &name).await?;
            }
        }
        let extra = reader
            .read(&mut [0])
            .await
            .map_err(|e| remote(key, "check S3 source length", e))?;
        if extra != 0 || hasher.finish() != expected.digest || checkpoint.parts.len() != count {
            let _ = self.store.abort_multipart(&path, &upload).await;
            state.delete(&name).await?;
            return Err(StoreError::Integrity { key: key.into() });
        }
        let parts = checkpoint
            .parts
            .into_values()
            .map(|p| PartId { content_id: p.etag })
            .collect();
        if let Err(e) = self.store.complete_multipart(&path, &upload, parts).await {
            return discard_expired(state, &name, key, e).await;
        }
        state.delete(&name).await
    }
}

async fn discard_expired(
    state: &LocalStore,
    name: &str,
    key: &str,
    error: object_store::Error,
) -> Result<(), StoreError> {
    if matches!(error, object_store::Error::NotFound { .. }) {
        state.delete(name).await?;
        return Err(remote(
            key,
            "S3 upload expired, retry to start a new upload",
            error,
        ));
    }
    Err(remote(
        key,
        "S3 multipart upload failed, retry to resume",
        error,
    ))
}
