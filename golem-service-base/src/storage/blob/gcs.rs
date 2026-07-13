// Copyright 2024-2026 Golem Cloud
//
// Licensed under the Golem Source License v1.1 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://license.golem.cloud/LICENSE
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use crate::config::GcsBlobStorageConfig;
use crate::storage::blob::s3::{S3BlobStorage, refusal_of};
use crate::storage::blob::{
    BLOB_STREAM_CHUNK_SIZE, BlobMetadata, BlobNameError, BlobRangeError, BlobRangeStream,
    BlobRefusedError, BlobStorageBackend, BlobStorageNamespace, ExistsResult, ListedBlob,
    NormalizedBlobPath, PutIfAbsent, join_blob_key, namespace_segments, validate_range,
};
use anyhow::{Error, anyhow};
use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use golem_common::model::Timestamp;
use golem_common::retries::with_retries_customized;
use object_store::gcp::{GoogleCloudStorage, GoogleCloudStorageBuilder};
use object_store::path::Path as ObjectPath;
use object_store::{
    GetOptions, ObjectMeta, ObjectStore, ObjectStoreExt, PutMode, PutPayload, RetryError,
};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use tracing::info;

/// The status of an answer that says that the range of a read is not in the object.
const RANGE_NOT_SATISFIABLE: u16 = 416;

/// The status of an answer that says that another request on the same object ran at the same time.
const CONFLICT: u16 = 409;

/// The size of the largest object that GCS keeps: 5 TiB. No offset of a read is past it, so the
/// backend puts no larger offset in a request.
const MAX_OBJECT_SIZE: u64 = 5 * 1024 * 1024 * 1024 * 1024;

type StoreResult<T> = Result<T, object_store::Error>;

/// Keeps blobs in Google Cloud Storage.
///
/// The layout of the keys is the layout of [`S3BlobStorage`], and so are the rules of a key: GCS
/// accepts at most 1024 bytes of UTF-8 in an object name, as S3 does.
#[derive(Debug)]
pub struct GcsBlobStorage {
    /// The client of each bucket. A client of `object_store` is bound to one bucket.
    stores: HashMap<String, Arc<GoogleCloudStorage>>,
    config: GcsBlobStorageConfig,
}

/// Gives the status of the answer of the service that `error` holds, and the code in its body.
fn answer_of(error: &object_store::Error) -> Option<(u16, Option<&str>)> {
    let first: &(dyn std::error::Error + 'static) = error;
    let retry_error = std::iter::successors(Some(first), |error| error.source())
        .find_map(|error| error.downcast_ref::<RetryError>())?;
    let code = retry_error
        .body()
        .and_then(|body| body.split_once("<Code>"))
        .and_then(|(_, rest)| rest.split_once("</Code>"))
        .map(|(code, _)| code);
    Some((retry_error.status()?.as_u16(), code))
}

fn has_status(error: &object_store::Error, expected: u16) -> bool {
    answer_of(error).is_some_and(|(status, _)| status == expected)
}

/// Tells if the error says that the bucket holds no object at the key. A bucket that does not
/// exist also gives a 404, and that is a refusal and not a missing object.
fn is_missing_object(error: &object_store::Error) -> bool {
    matches!(error, object_store::Error::NotFound { .. })
        && answer_of(error).is_none_or(|(_, code)| code != Some("NoSuchBucket"))
}

/// Tells if the error of a conditional write says that the key already has an object.
/// `object_store` gives the same error for a [`CONFLICT`], which says nothing about the object.
fn is_already_there(error: &object_store::Error) -> bool {
    matches!(error, object_store::Error::AlreadyExists { .. }) && !has_status(error, CONFLICT)
}

/// Tells if one more attempt of the same request can pass. An answer of the service follows the
/// rule of the S3 backend ([`refusal_of`]), and a failure without an answer can always pass.
fn is_retriable(error: &object_store::Error) -> bool {
    match answer_of(error) {
        Some((CONFLICT, _)) => true,
        Some((status, code)) => refusal_of(status, code).is_none(),
        None => matches!(
            error,
            object_store::Error::Generic { .. } | object_store::Error::JoinError { .. }
        ),
    }
}

/// Gives the text that the retry loop records for an error. A missing object, an object that is
/// already there and a range that is not in the object are answers and not failures.
fn error_as_loggable(error: &object_store::Error) -> Option<String> {
    let is_answer = is_missing_object(error)
        || is_already_there(error)
        || has_status(error, RANGE_NOT_SATISFIABLE);
    (!is_answer).then(|| error.to_string())
}

/// Gives the error of a read. An answer that refuses the executor gets a [`BlobRefusedError`] as
/// its context.
fn read_error(error: object_store::Error) -> Error {
    let refusal = answer_of(&error)
        .filter(|(status, _)| *status != RANGE_NOT_SATISFIABLE)
        .and_then(|(status, code)| refusal_of(status, code));
    let error = Error::new(error);
    match refusal {
        Some(refusal) => error.context(BlobRefusedError { refusal }),
        None => error,
    }
}

/// Gives the answer of a read, or `None` when the bucket holds no object at the key.
fn found<T>(result: StoreResult<T>) -> Result<Option<T>, Error> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(error) if is_missing_object(&error) => Ok(None),
        Err(error) => Err(read_error(error)),
    }
}

fn last_modified_of(meta: &ObjectMeta) -> Timestamp {
    Timestamp::from(meta.last_modified.timestamp_millis().max(0) as u64)
}

/// Cuts a chunk into pieces of at most [`BLOB_STREAM_CHUNK_SIZE`] bytes. The pieces share the
/// buffer of the chunk.
fn bounded_pieces(mut chunk: Bytes) -> impl Iterator<Item = Bytes> {
    std::iter::from_fn(move || {
        (!chunk.is_empty()).then(|| chunk.split_to(chunk.len().min(BLOB_STREAM_CHUNK_SIZE)))
    })
}

impl GcsBlobStorage {
    pub async fn new(config: GcsBlobStorageConfig) -> Result<Self, Error> {
        let stores = [
            &config.compilation_cache_bucket,
            &config.custom_data_bucket,
            &config.oplog_payload_bucket,
            &config.initial_agent_files_bucket,
            &config.components_bucket,
            &config.filesystem_snapshots_bucket,
        ]
        .into_iter()
        .chain(&config.compressed_oplog_buckets)
        .collect::<HashSet<_>>()
        .into_iter()
        .map(|bucket| {
            Ok((
                bucket.clone(),
                Arc::new(Self::build_store(&config, bucket)?),
            ))
        })
        .collect::<Result<HashMap<_, _>, Error>>()?;

        Ok(Self { stores, config })
    }

    fn build_store(
        config: &GcsBlobStorageConfig,
        bucket: &str,
    ) -> Result<GoogleCloudStorage, Error> {
        // The batch endpoint of the JSON API is not on every service that answers the GCS XML API,
        // so the backend deletes each object with a request of its own.
        let mut builder = GoogleCloudStorageBuilder::new()
            .with_bucket_name(bucket)
            .with_disable_bulk_delete(true);

        let skip_auth = config.skip_auth.unwrap_or_else(|| {
            // Emulator-style endpoints are typically unauthenticated.
            config.endpoint_url.is_some()
                && config.credentials_json.is_none()
                && config.credentials_path.is_none()
        });

        if let Some(credentials_json) = &config.credentials_json {
            builder = builder.with_service_account_key(credentials_json);
        } else if let Some(credentials_path) = &config.credentials_path {
            builder =
                builder.with_service_account_path(credentials_path.to_string_lossy().into_owned());
        } else if skip_auth {
            // object_store recognizes this JSON shape for unauthenticated emulators
            // (fake-gcs-server, etc.). Fields mirror object_store's FAKE_KEY test fixture.
            let mut emulator_key = serde_json::json!({
                "private_key": "private_key",
                "private_key_id": "private_key_id",
                "client_email": "client_email",
                "disable_oauth": true
            });
            if let Some(endpoint_url) = &config.endpoint_url {
                emulator_key["gcs_base_url"] = serde_json::Value::String(endpoint_url.clone());
            }
            builder = builder.with_service_account_key(emulator_key.to_string());
        }

        if let Some(endpoint_url) = &config.endpoint_url {
            info!(
                "The GCS endpoint URL for blob storage is {} (bucket={bucket})",
                endpoint_url
            );
            builder = builder.with_base_url(endpoint_url);
        }

        if skip_auth {
            builder = builder.with_skip_signature(true);
        }

        builder
            .build()
            .map_err(|err| anyhow!("Failed to build GCS client for bucket {bucket}: {err}"))
    }

    fn bucket_of(&self, namespace: &BlobStorageNamespace) -> &String {
        match namespace {
            BlobStorageNamespace::CompilationCache { .. } => &self.config.compilation_cache_bucket,
            BlobStorageNamespace::CustomStorage { .. } => &self.config.custom_data_bucket,
            BlobStorageNamespace::OplogPayload { .. } => &self.config.oplog_payload_bucket,
            BlobStorageNamespace::CompressedOplog { level, .. } => {
                &self.config.compressed_oplog_buckets[*level]
            }
            BlobStorageNamespace::InitialAgentFiles { .. } => {
                &self.config.initial_agent_files_bucket
            }
            BlobStorageNamespace::Components { .. } => &self.config.components_bucket,
            BlobStorageNamespace::FilesystemSnapshots { .. } => {
                &self.config.filesystem_snapshots_bucket
            }
        }
    }

    /// Gives the bucket of the namespace and the client of that bucket.
    fn store_of(
        &self,
        namespace: &BlobStorageNamespace,
    ) -> Result<(&str, Arc<GoogleCloudStorage>), Error> {
        let bucket = self.bucket_of(namespace);
        let store = self
            .stores
            .get(bucket)
            .ok_or_else(|| anyhow!("No GCS client configured for bucket {bucket}"))?;
        Ok((bucket, Arc::clone(store)))
    }

    /// Gives the key prefix of the namespace, which is also the key of its root directory. The
    /// layout is the one of the S3 backend, with and without `namespace_prefixes`.
    fn root_of(&self, namespace: &BlobStorageNamespace) -> Result<ObjectPath, BlobNameError> {
        let namespace_prefix = if self.config.namespace_prefixes {
            namespace_segments(namespace).join("/")
        } else {
            S3BlobStorage::bucket_prefix_of(namespace)
        };
        Self::object_path(join_blob_key(&self.config.object_prefix, &namespace_prefix))
    }

    /// Gives the object key of the path in the namespace. The key of a root path is the key
    /// prefix of the namespace.
    fn key_of(
        &self,
        namespace: &BlobStorageNamespace,
        path: &NormalizedBlobPath,
    ) -> Result<ObjectPath, BlobNameError> {
        let root = self.root_of(namespace)?;
        Self::object_path(format!("{root}/{}", path.text()?))
    }

    /// Gives the key of the object that records the directory at `key`. The marker key is longer
    /// than `key`, so it can break the rule of the length when `key` does not.
    fn dir_marker_key_of(key: &ObjectPath) -> Result<ObjectPath, BlobNameError> {
        let marker = S3BlobStorage::dir_marker_key_of(key.as_ref())?;
        Self::parsed_path(marker)
    }

    fn object_path(key: String) -> Result<ObjectPath, BlobNameError> {
        Self::parsed_path(S3BlobStorage::checked_key(key)?)
    }

    fn parsed_path(key: String) -> Result<ObjectPath, BlobNameError> {
        ObjectPath::parse(&key).map_err(|_| BlobNameError::NotAnObjectKey { key })
    }

    /// Sends a request with the retries of the configuration.
    async fn request<In, R>(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        op_id: String,
        input: &In,
        action: impl for<'a> Fn(&'a In) -> Pin<Box<dyn Future<Output = StoreResult<R>> + Send + 'a>>,
    ) -> StoreResult<R> {
        with_retries_customized(
            target_label,
            op_label,
            Some(op_id),
            &self.config.retries,
            input,
            action,
            is_retriable,
            error_as_loggable,
            false,
        )
        .await
    }

    /// Lists every object below the directory at `key`, at any depth.
    async fn list_objects(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: &BlobStorageNamespace,
        key: &ObjectPath,
    ) -> Result<Vec<ObjectMeta>, Error> {
        let (bucket, store) = self.store_of(namespace)?;
        let objects: Vec<ObjectMeta> = self
            .request(
                target_label,
                op_label,
                format!("{bucket} - {key}"),
                &(store, key),
                |(store, key)| Box::pin(async move { store.list(Some(key)).try_collect().await }),
            )
            .await
            .map_err(read_error)?;

        // Other GCS tools write an object whose key ends with `/` for a directory, and
        // `object_store` gives that key without the `/`. So the object of the directory itself has
        // the key of a blob at the path of the directory, which is not below the directory.
        Ok(objects
            .into_iter()
            .filter(|object| object.location != *key)
            .collect())
    }

    async fn prefix_has_objects(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: &BlobStorageNamespace,
        key: &ObjectPath,
    ) -> Result<bool, Error> {
        let (bucket, store) = self.store_of(namespace)?;
        self.request(
            target_label,
            op_label,
            format!("{bucket} - {key}"),
            &(store, key),
            |(store, key)| {
                Box::pin(async move { Ok(store.list(Some(key)).try_next().await?.is_some()) })
            },
        )
        .await
        .map_err(read_error)
    }

    async fn head_object(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: &BlobStorageNamespace,
        key: &ObjectPath,
    ) -> Result<Option<ObjectMeta>, Error> {
        let (bucket, store) = self.store_of(namespace)?;
        found(
            self.request(
                target_label,
                op_label,
                format!("{bucket} - {key}"),
                &(store, key),
                |(store, key)| Box::pin(async move { store.head(key).await }),
            )
            .await,
        )
    }

    /// Gives the marker object of the directory at `key`, or `None`. A key that is too long for a
    /// marker has none.
    async fn head_dir_marker(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: &BlobStorageNamespace,
        key: &ObjectPath,
    ) -> Result<Option<ObjectMeta>, Error> {
        match Self::dir_marker_key_of(key) {
            Ok(marker) => {
                self.head_object(target_label, op_label, namespace, &marker)
                    .await
            }
            Err(_) => Ok(None),
        }
    }

    async fn put_object(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: &BlobStorageNamespace,
        key: &ObjectPath,
        data: Bytes,
        mode: PutMode,
    ) -> Result<PutIfAbsent, Error> {
        let (bucket, store) = self.store_of(namespace)?;
        let result = self
            .request(
                target_label,
                op_label,
                format!("{bucket} - {key}"),
                &(store, key, PutPayload::from(data), mode),
                |(store, key, payload, mode)| {
                    Box::pin(async move {
                        store
                            .put_opts(key, payload.clone(), mode.clone().into())
                            .await
                    })
                },
            )
            .await;
        match result {
            Ok(_) => Ok(PutIfAbsent::Written),
            Err(error) if is_already_there(&error) => Ok(PutIfAbsent::AlreadyExists),
            Err(error) => Err(error.into()),
        }
    }

    /// Deletes the objects. A key that has no object changes nothing.
    async fn delete_objects(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: &BlobStorageNamespace,
        keys: Vec<ObjectPath>,
    ) -> Result<(), Error> {
        let (bucket, store) = self.store_of(namespace)?;
        let op_id = match keys.as_slice() {
            [key] => format!("{bucket} - {key}"),
            keys => format!("{bucket} - {} objects", keys.len()),
        };
        self.request(
            target_label,
            op_label,
            op_id,
            &(store, keys),
            |(store, keys)| {
                Box::pin(async move {
                    store
                        .delete_stream(
                            futures::stream::iter(keys.clone().into_iter().map(Ok)).boxed(),
                        )
                        .map(|deleted| match deleted {
                            Err(error) if !is_missing_object(&error) => Err(error),
                            _ => Ok(()),
                        })
                        .try_collect()
                        .await
                })
            },
        )
        .await
        .map_err(Error::from)
    }
}

#[async_trait]
impl BlobStorageBackend for GcsBlobStorage {
    async fn get_raw_at(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: BlobStorageNamespace,
        path: &NormalizedBlobPath<'_>,
    ) -> Result<Option<Vec<u8>>, Error> {
        let key = self.key_of(&namespace, path)?;
        let (bucket, store) = self.store_of(&namespace)?;
        let result = self
            .request(
                target_label,
                op_label,
                format!("{bucket} - {key}"),
                &(store, key),
                |(store, key)| Box::pin(async move { store.get(key).await?.bytes().await }),
            )
            .await;
        Ok(found(result)?.map(Vec::from))
    }

    async fn get_stream_at(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: BlobStorageNamespace,
        path: &NormalizedBlobPath<'_>,
    ) -> Result<Option<BoxStream<'static, Result<Bytes, Error>>>, Error> {
        let key = self.key_of(&namespace, path)?;
        let (bucket, store) = self.store_of(&namespace)?;
        let result = self
            .request(
                target_label,
                op_label,
                format!("{bucket} - {key}"),
                &(store, key),
                |(store, key)| Box::pin(async move { store.get(key).await }),
            )
            .await;
        Ok(found(result)?.map(|object| object.into_stream().map_err(Error::from).boxed()))
    }

    async fn get_range_stream_at(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: BlobStorageNamespace,
        path: &NormalizedBlobPath<'_>,
        offset: u64,
        length: u64,
    ) -> Result<Option<BlobRangeStream>, Error> {
        let key = self.key_of(&namespace, path)?;
        if length == 0 {
            return self
                .head_object(target_label, op_label, &namespace, &key)
                .await?
                .map(|object| {
                    validate_range(offset, length, object.size)?;
                    Ok(BlobRangeStream {
                        total_size: object.size,
                        stream: futures::stream::empty().boxed(),
                    })
                })
                .transpose();
        }
        let end = offset
            .checked_add(length)
            .ok_or_else(|| anyhow!("Blob range overflow"))?;
        let (bucket, store) = self.store_of(&namespace)?;
        let opened = self
            .request(
                target_label,
                op_label,
                format!("{bucket} - {key}"),
                &(store, key, offset..end),
                |(store, key, range)| {
                    Box::pin(async move {
                        store
                            .get_opts(key, GetOptions::new().with_range(Some(range.clone())))
                            .await
                    })
                },
            )
            .await;
        found(opened)?
            .map(|object| {
                // GCS cuts a range at the end of the object, so the size decides.
                let total_size = object.meta.size;
                validate_range(offset, length, total_size)?;
                let stream = object
                    .into_stream()
                    .map_ok(|chunk| futures::stream::iter(bounded_pieces(chunk).map(Ok)))
                    .try_flatten()
                    .map_err(|error: object_store::Error| Error::from(error))
                    .boxed();
                Ok(BlobRangeStream { total_size, stream })
            })
            .transpose()
    }

    async fn get_raw_slice_at(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: BlobStorageNamespace,
        path: &NormalizedBlobPath<'_>,
        start: u64,
        end: u64,
    ) -> Result<Option<Vec<u8>>, Error> {
        let key = self.key_of(&namespace, path)?;
        let (bucket, store) = self.store_of(&namespace)?;
        let range = start.min(MAX_OBJECT_SIZE)..end.min(MAX_OBJECT_SIZE) + 1;
        let result = self
            .request(
                target_label,
                op_label,
                format!("{bucket} - {key}"),
                &(store, key, range),
                |(store, key, range)| {
                    Box::pin(async move {
                        let object = store
                            .get_opts(key, GetOptions::new().with_range(Some(range.clone())))
                            .await?;
                        // GCS cuts a range at the end of the object, and such a range has a byte
                        // that is not in the blob.
                        if object.range == *range {
                            object.bytes().await.map(Some)
                        } else {
                            Ok(None)
                        }
                    })
                },
            )
            .await;
        match result {
            Err(error) if has_status(&error, RANGE_NOT_SATISFIABLE) => {
                Err(BlobRangeError { start, end }.into())
            }
            result => match found(result)? {
                Some(Some(bytes)) => Ok(Some(bytes.into())),
                Some(None) => Err(BlobRangeError { start, end }.into()),
                None => Ok(None),
            },
        }
    }

    async fn get_metadata_at(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: BlobStorageNamespace,
        path: &NormalizedBlobPath<'_>,
    ) -> Result<Option<BlobMetadata>, Error> {
        let key = self.key_of(&namespace, path)?;
        if let Some(object) = self
            .head_object(target_label, op_label, &namespace, &key)
            .await?
        {
            return Ok(Some(BlobMetadata {
                last_modified_at: last_modified_of(&object),
                size: object.size,
            }));
        }
        Ok(self
            .head_dir_marker(target_label, op_label, &namespace, &key)
            .await?
            .map(|marker| BlobMetadata {
                last_modified_at: last_modified_of(&marker),
                size: 0,
            }))
    }

    async fn put_raw_at(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: BlobStorageNamespace,
        path: &NormalizedBlobPath<'_>,
        data: &[u8],
    ) -> Result<(), Error> {
        let key = self.key_of(&namespace, path)?;
        let data = Bytes::copy_from_slice(data);
        self.put_object(
            target_label,
            op_label,
            &namespace,
            &key,
            data,
            PutMode::Overwrite,
        )
        .await
        .map(|_| ())
    }

    async fn put_raw_if_absent_at(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: BlobStorageNamespace,
        path: &NormalizedBlobPath<'_>,
        data: &[u8],
    ) -> Result<PutIfAbsent, Error> {
        let key = self.key_of(&namespace, path)?;
        let data = Bytes::copy_from_slice(data);
        self.put_object(
            target_label,
            op_label,
            &namespace,
            &key,
            data,
            PutMode::Create,
        )
        .await
    }

    async fn delete_at(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: BlobStorageNamespace,
        path: &NormalizedBlobPath<'_>,
    ) -> Result<(), Error> {
        let key = self.key_of(&namespace, path)?;
        self.delete_objects(target_label, op_label, &namespace, vec![key])
            .await
    }

    async fn delete_many_at(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: BlobStorageNamespace,
        paths: &[NormalizedBlobPath<'_>],
    ) -> Result<(), Error> {
        let keys = paths
            .iter()
            .map(|path| self.key_of(&namespace, path))
            .collect::<Result<Vec<_>, _>>()?;
        self.delete_objects(target_label, op_label, &namespace, keys)
            .await
    }

    async fn create_dir_at(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: BlobStorageNamespace,
        path: &NormalizedBlobPath<'_>,
    ) -> Result<(), Error> {
        let marker = Self::dir_marker_key_of(&self.key_of(&namespace, path)?)?;
        self.put_object(
            target_label,
            op_label,
            &namespace,
            &marker,
            Bytes::new(),
            PutMode::Overwrite,
        )
        .await
        .map(|_| ())
    }

    async fn list_dir_at(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: BlobStorageNamespace,
        path: &NormalizedBlobPath<'_>,
    ) -> Result<Vec<PathBuf>, Error> {
        let root = self.root_of(&namespace)?;
        let key = self.key_of(&namespace, path)?;

        // A blob and a directory can hold one path, and then GCS has the key of the blob and the
        // marker of the directory. The set gives the path one time.
        let mut listed = HashSet::new();
        Ok(self
            .list_objects(target_label, op_label, &namespace, &key)
            .await?
            .iter()
            .filter_map(|object| {
                S3BlobStorage::listed_path(root.as_ref(), key.as_ref(), object.location.as_ref())
            })
            .filter(|path| listed.insert(path.clone()))
            .collect())
    }

    async fn list_blobs_below_at(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: BlobStorageNamespace,
        path: &NormalizedBlobPath<'_>,
    ) -> Result<Box<[ListedBlob]>, Error> {
        let root = self.root_of(&namespace)?;
        let key = self.key_of(&namespace, path)?;
        self.list_objects(target_label, op_label, &namespace, &key)
            .await?
            .iter()
            .filter(|object| !S3BlobStorage::is_dir_marker(object.location.as_ref()))
            .map(|object| {
                let key = object.location.as_ref();
                let path = key
                    .strip_prefix(root.as_ref())
                    .and_then(|path| path.strip_prefix('/'))
                    .ok_or_else(|| anyhow!("GCS listed the key {key} outside {root}"))?;
                Ok(ListedBlob {
                    path: Path::new(path).into(),
                    size: object.size,
                })
            })
            .collect()
    }

    async fn delete_dir_at(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: BlobStorageNamespace,
        path: &NormalizedBlobPath<'_>,
    ) -> Result<Option<u64>, Error> {
        let key = self.key_of(&namespace, path)?;
        let objects: Vec<ObjectMeta> = self
            .list_objects(target_label, op_label, &namespace, &key)
            .await?;
        if objects.is_empty() {
            return Ok(None);
        }
        let bytes = objects.iter().map(|object| object.size).sum();
        let keys = objects.into_iter().map(|object| object.location).collect();
        self.delete_objects(target_label, op_label, &namespace, keys)
            .await?;
        Ok(Some(bytes))
    }

    async fn exists_at(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: BlobStorageNamespace,
        path: &NormalizedBlobPath<'_>,
    ) -> Result<ExistsResult, Error> {
        let key = self.key_of(&namespace, path)?;
        if self
            .head_object(target_label, op_label, &namespace, &key)
            .await?
            .is_some()
        {
            return Ok(ExistsResult::File);
        }
        // A marker of the directory is below the prefix too, so the listing finds both a created
        // directory and a directory that only holds blobs.
        if self
            .prefix_has_objects(target_label, op_label, &namespace, &key)
            .await?
        {
            Ok(ExistsResult::Directory)
        } else {
            Ok(ExistsResult::DoesNotExist)
        }
    }

    async fn has_blob_at(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: BlobStorageNamespace,
        path: &NormalizedBlobPath<'_>,
    ) -> Result<bool, Error> {
        let key = self.key_of(&namespace, path)?;
        Ok(self
            .head_object(target_label, op_label, &namespace, &key)
            .await?
            .is_some())
    }

    /// Copies the blob on the side of GCS when both ends are in one bucket. `object_store` has no
    /// copy between two buckets, so such a copy reads the blob and writes it.
    async fn copy_between_at(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        from_namespace: BlobStorageNamespace,
        from: &NormalizedBlobPath<'_>,
        to_namespace: BlobStorageNamespace,
        to: &NormalizedBlobPath<'_>,
    ) -> Result<bool, Error> {
        let from_key = self.key_of(&from_namespace, from)?;
        let to_key = self.key_of(&to_namespace, to)?;
        let (from_bucket, store) = self.store_of(&from_namespace)?;

        if from_bucket != self.bucket_of(&to_namespace) {
            let Some(data) = self
                .get_raw_at(target_label, op_label, from_namespace, from)
                .await?
            else {
                return Ok(false);
            };
            return self
                .put_object(
                    target_label,
                    op_label,
                    &to_namespace,
                    &to_key,
                    data.into(),
                    PutMode::Overwrite,
                )
                .await
                .map(|_| true);
        }

        let result = self
            .request(
                target_label,
                op_label,
                format!("{from_bucket} - {from_key} -> {to_key}"),
                &(store, from_key, to_key),
                |(store, from_key, to_key)| {
                    Box::pin(async move { store.copy(from_key, to_key).await })
                },
            )
            .await;
        match result {
            Ok(()) => Ok(true),
            Err(error) if is_missing_object(&error) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }
}
