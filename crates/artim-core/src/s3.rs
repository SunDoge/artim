use crate::{
    digest::Hasher,
    registry::FileRef,
    store::{ByteReader, Error as StoreError, ObjectStore, ReadStore, hash_reader},
};
use async_trait::async_trait;
use futures_util::TryStreamExt;
use object_store::{
    Attribute, Attributes, ObjectStore as _, ObjectStoreExt, PutMultipartOptions, PutPayload,
    WriteMultipart,
    aws::{AmazonS3, AmazonS3Builder},
    path::Path,
};
use snafu::{OptionExt, ResultExt, Snafu, ensure};
use std::io;
use tokio::io::AsyncReadExt;
use tokio_util::io::StreamReader;

const PART_SIZE: usize = 16 * 1024 * 1024;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("expected an S3 target of the form s3://bucket[/prefix]"))]
    InvalidTarget,
    #[snafu(display("invalid S3 registry prefix {prefix:?}: {source}"))]
    InvalidPrefix {
        prefix: String,
        source: object_store::path::Error,
    },
    #[snafu(display("could not configure S3 bucket {bucket:?}: {source}"))]
    Build {
        bucket: String,
        source: object_store::Error,
    },
}

#[derive(Debug)]
pub struct S3Store {
    store: AmazonS3,
    prefix: Path,
}

impl S3Store {
    /// Uses standard AWS environment configuration. Endpoint overrides can use
    /// AWS_ENDPOINT_URL. Plain HTTP must be opted in through AWS_ALLOW_HTTP.
    pub fn from_env(target: &str) -> Result<Self, Error> {
        let target = target.strip_prefix("s3://").context(InvalidTargetSnafu)?;
        let (bucket, prefix) = target.split_once('/').unwrap_or((target, ""));
        ensure!(
            !bucket.is_empty()
                && bucket.bytes().all(|byte| {
                    byte.is_ascii_lowercase()
                        || byte.is_ascii_digit()
                        || matches!(byte, b'.' | b'-')
                }),
            InvalidTargetSnafu
        );
        Ok(Self {
            prefix: Path::parse(prefix).context(InvalidPrefixSnafu { prefix })?,
            store: AmazonS3Builder::from_env()
                .with_bucket_name(bucket)
                .build()
                .context(BuildSnafu { bucket })?,
        })
    }

    fn path(&self, key: &str) -> Result<Path, StoreError> {
        let key_path = Path::parse(key).map_err(|source| remote(key, "parse S3 key", source))?;
        Ok(self.prefix.parts().chain(key_path.parts()).collect())
    }

    async fn put(&self, key: &str, bytes: &[u8], immutable: bool) -> Result<(), StoreError> {
        let path = self.path(key)?;
        let attributes = attributes(key, immutable);
        if bytes.len() <= PART_SIZE {
            self.store
                .put_opts(&path, PutPayload::from(bytes.to_vec()), attributes.into())
                .await
                .map_err(|source| remote(key, "PUT S3 object", source))?;
        } else {
            let upload = self
                .store
                .put_multipart_opts(
                    &path,
                    PutMultipartOptions {
                        attributes,
                        ..Default::default()
                    },
                )
                .await
                .map_err(|source| remote(key, "start S3 multipart upload", source))?;
            let mut upload = WriteMultipart::new_with_chunk_size(upload, PART_SIZE);
            for part in bytes.chunks(PART_SIZE) {
                if let Err(source) = upload.wait_for_capacity(2).await {
                    let _ = upload.abort().await;
                    return Err(remote(key, "upload S3 object part", source));
                }
                upload.write(part);
            }
            upload
                .finish()
                .await
                .map_err(|source| remote(key, "finish S3 multipart upload", source))?;
        }
        Ok(())
    }
}

#[async_trait]
impl ReadStore for S3Store {
    async fn get(&self, key: &str) -> Result<Vec<u8>, StoreError> {
        let response = self
            .store
            .get(&self.path(key)?)
            .await
            .map_err(|source| remote(key, "GET S3 object", source))?;
        let bytes = response
            .bytes()
            .await
            .map_err(|source| remote(key, "read S3 object body", source))?;
        Ok(bytes.into())
    }

    async fn open(&self, key: &str) -> Result<Box<ByteReader<'static>>, StoreError> {
        let response = self
            .store
            .get(&self.path(key)?)
            .await
            .map_err(|source| remote(key, "GET S3 object", source))?;
        Ok(Box::new(StreamReader::new(
            response.into_stream().map_err(io::Error::other),
        )))
    }

    async fn exists(&self, key: &str) -> Result<bool, StoreError> {
        match self.store.head(&self.path(key)?).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(source) => Err(remote(key, "HEAD S3 object", source)),
        }
    }
}

#[async_trait]
impl ObjectStore for S3Store {
    async fn put_immutable(&self, key: &str, bytes: &[u8]) -> Result<(), StoreError> {
        // The registry serializes publication through an external single writer.
        if self.exists(key).await? {
            if self.get(key).await? != bytes {
                return Err(StoreError::ImmutableConflict { path: key.into() });
            }
            return Ok(());
        }
        self.put(key, bytes, true).await
    }

    async fn put_immutable_stream(
        &self,
        key: &str,
        reader: &mut ByteReader<'_>,
        expected: &FileRef,
    ) -> Result<(), StoreError> {
        if self.exists(key).await? {
            let mut existing = self.open(key).await?;
            let reference = hash_reader(&mut existing, expected.digest.algorithm())
                .await
                .map_err(|source| remote(key, "verifying existing S3 object", source))?;
            if &reference != expected {
                return Err(StoreError::ImmutableConflict { path: key.into() });
            }
            return Ok(());
        }

        if expected.size <= PART_SIZE as u64 {
            let mut bytes = Vec::new();
            reader
                .take(expected.size + 1)
                .read_to_end(&mut bytes)
                .await
                .map_err(|source| remote(key, "reading upload source", source))?;
            if bytes.len() as u64 != expected.size || !expected.digest.matches(&bytes) {
                return Err(StoreError::Integrity { key: key.into() });
            }
            return self.put(key, &bytes, true).await;
        }

        // S3 allows at most 10,000 parts per object.
        let part_size = (PART_SIZE as u64).max(expected.size.div_ceil(10_000)) as usize;
        let upload = self
            .store
            .put_multipart_opts(
                &self.path(key)?,
                PutMultipartOptions {
                    attributes: attributes(key, true),
                    ..Default::default()
                },
            )
            .await
            .map_err(|source| remote(key, "start S3 multipart upload", source))?;
        let mut upload = WriteMultipart::new_with_chunk_size(upload, part_size);
        if let Err(error) = stream_parts(key, reader, expected, &mut upload).await {
            let _ = upload.abort().await;
            return Err(error);
        }
        upload
            .finish()
            .await
            .map_err(|source| remote(key, "finish S3 multipart upload", source))?;
        Ok(())
    }

    async fn put_mutable(&self, key: &str, bytes: &[u8]) -> Result<(), StoreError> {
        self.put(key, bytes, false).await
    }
}

async fn stream_parts(
    key: &str,
    reader: &mut ByteReader<'_>,
    expected: &FileRef,
    upload: &mut WriteMultipart,
) -> Result<(), StoreError> {
    let mut reader = reader.take(expected.size.saturating_add(1));
    let mut buffer = vec![0; 1024 * 1024];
    let mut total = 0;
    let mut hasher = Hasher::new(expected.digest.algorithm());
    loop {
        let count = reader
            .read(&mut buffer)
            .await
            .map_err(|source| remote(key, "reading multipart upload source", source))?;
        if count == 0 {
            break;
        }
        total += count as u64;
        if total > expected.size {
            return Err(StoreError::Integrity { key: key.into() });
        }
        upload
            .wait_for_capacity(2)
            .await
            .map_err(|source| remote(key, "upload S3 object part", source))?;
        let chunk = &buffer[..count];
        hasher.update(chunk);
        upload.write(chunk);
    }
    if total != expected.size || hasher.finish() != expected.digest {
        return Err(StoreError::Integrity { key: key.into() });
    }
    Ok(())
}

fn attributes(key: &str, immutable: bool) -> Attributes {
    let mut attributes = Attributes::new();
    let cache = if immutable {
        "max-age=31536000, immutable"
    } else {
        "no-cache"
    };
    attributes.insert(Attribute::CacheControl, cache.into());
    if key.ends_with(".jsonl") {
        attributes.insert(Attribute::ContentType, "application/x-ndjson".into());
    }
    attributes
}

fn remote(
    key: &str,
    operation: &'static str,
    source: impl std::error::Error + Send + Sync + 'static,
) -> StoreError {
    StoreError::Remote {
        source: Box::new(source),
        operation,
        key: key.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Algorithm, blake3};
    use object_store::memory::InMemory;

    #[tokio::test]
    async fn multipart_stream_verifies_before_completion() {
        let store = InMemory::new();
        let path = Path::from("blob");
        let size = 2 * PART_SIZE as u64 + 31;
        let reference = hash_reader(&mut tokio::io::repeat(17).take(size), Algorithm::Blake3)
            .await
            .unwrap();

        let mut upload = WriteMultipart::new_with_chunk_size(
            store.put_multipart(&path).await.unwrap(),
            PART_SIZE,
        );
        let wrong = FileRef {
            digest: blake3(b"wrong"),
            size,
        };
        let mut input = tokio::io::repeat(17).take(size);
        assert!(matches!(
            stream_parts("blob", &mut input, &wrong, &mut upload).await,
            Err(StoreError::Integrity { .. })
        ));
        upload.abort().await.unwrap();
        assert!(matches!(
            store.head(&path).await,
            Err(object_store::Error::NotFound { .. })
        ));

        let mut upload = WriteMultipart::new_with_chunk_size(
            store.put_multipart(&path).await.unwrap(),
            PART_SIZE,
        );
        let mut input = tokio::io::repeat(17).take(size);
        stream_parts("blob", &mut input, &reference, &mut upload)
            .await
            .unwrap();
        upload.finish().await.unwrap();
        let response = store.get(&path).await.unwrap();
        let mut reader = StreamReader::new(response.into_stream().map_err(io::Error::other));
        assert_eq!(
            hash_reader(&mut reader, Algorithm::Blake3).await.unwrap(),
            reference
        );
    }
}
