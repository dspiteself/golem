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
use crate::replayable_stream::ErasedReplayableStream;
use crate::storage::blob::{
    BlobMetadata, BlobStorage, BlobStorageNamespace, ExistsResult, blob_path_to_string,
    validate_relative_blob_path,
};
use anyhow::{Error, anyhow};
use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use golem_common::model::Timestamp;
use golem_common::retries::with_retries_customized;
use object_store::gcp::{GoogleCloudStorage, GoogleCloudStorageBuilder};
use object_store::path::Path as ObjectPath;
use object_store::{GetOptions, ObjectMeta, ObjectStore, ObjectStoreExt, PutPayload};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tracing::info;

#[derive(Debug)]
pub struct GcsBlobStorage {
    stores: HashMap<String, Arc<GoogleCloudStorage>>,
    config: GcsBlobStorageConfig,
}

impl GcsBlobStorage {
    pub async fn new(config: GcsBlobStorageConfig) -> Result<Self, Error> {
        let mut bucket_names = vec![
            config.compilation_cache_bucket.clone(),
            config.custom_data_bucket.clone(),
            config.oplog_payload_bucket.clone(),
            config.initial_agent_files_bucket.clone(),
            config.components_bucket.clone(),
        ];
        bucket_names.extend(config.compressed_oplog_buckets.iter().cloned());
        bucket_names.sort();
        bucket_names.dedup();

        let mut stores = HashMap::with_capacity(bucket_names.len());
        for bucket in bucket_names {
            let store = Self::build_store(&config, &bucket)?;
            stores.insert(bucket, Arc::new(store));
        }

        Ok(Self { stores, config })
    }

    fn build_store(
        config: &GcsBlobStorageConfig,
        bucket: &str,
    ) -> Result<GoogleCloudStorage, Error> {
        let mut builder = GoogleCloudStorageBuilder::new().with_bucket_name(bucket);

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

    fn store_for(&self, bucket: &str) -> Result<Arc<GoogleCloudStorage>, Error> {
        self.stores
            .get(bucket)
            .cloned()
            .ok_or_else(|| anyhow!("No GCS client configured for bucket {bucket}"))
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
        }
    }

    fn prefix_of(&self, namespace: &BlobStorageNamespace) -> PathBuf {
        match namespace {
            BlobStorageNamespace::CompilationCache { environment_id }
            | BlobStorageNamespace::CustomStorage { environment_id }
            | BlobStorageNamespace::InitialAgentFiles { environment_id }
            | BlobStorageNamespace::Components { environment_id } => {
                let environment_id_string = environment_id.to_string();
                if self.config.object_prefix.is_empty() {
                    Path::new(&environment_id_string).to_path_buf()
                } else {
                    Path::new(&self.config.object_prefix)
                        .join(environment_id_string)
                        .to_path_buf()
                }
            }
            BlobStorageNamespace::OplogPayload {
                environment_id,
                agent_id,
                agent_mode,
            } => {
                let environment_id_string = environment_id.to_string();
                let agent_id_string = agent_id.to_string();
                let mode = super::agent_mode_prefix(*agent_mode);
                if self.config.object_prefix.is_empty() {
                    Path::new(mode)
                        .join(environment_id_string)
                        .join(agent_id_string)
                        .to_path_buf()
                } else {
                    Path::new(&self.config.object_prefix)
                        .join(mode)
                        .join(environment_id_string)
                        .join(agent_id_string)
                        .to_path_buf()
                }
            }
            BlobStorageNamespace::CompressedOplog {
                environment_id,
                component_id,
                agent_mode,
                ..
            } => {
                let environment_id_string = environment_id.to_string();
                let component_id_string = component_id.to_string();
                let mode = super::agent_mode_prefix(*agent_mode);
                if self.config.object_prefix.is_empty() {
                    Path::new(mode)
                        .join(environment_id_string)
                        .join(component_id_string)
                        .to_path_buf()
                } else {
                    Path::new(&self.config.object_prefix)
                        .join(mode)
                        .join(environment_id_string)
                        .join(component_id_string)
                        .to_path_buf()
                }
            }
        }
    }

    fn object_path(path: &Path) -> Result<ObjectPath, Error> {
        let key = blob_path_to_string(path)?;
        ObjectPath::parse(&key).map_err(|err| anyhow!("Invalid GCS object path {key:?}: {err}"))
    }

    fn is_not_found(error: &object_store::Error) -> bool {
        matches!(error, object_store::Error::NotFound { .. })
    }

    fn is_retriable(error: &object_store::Error) -> bool {
        !Self::is_not_found(error)
    }

    fn error_as_loggable(error: &object_store::Error) -> Option<String> {
        if Self::is_not_found(error) {
            None
        } else {
            Some(error.to_string())
        }
    }

    fn metadata_from_object_meta(meta: &ObjectMeta) -> BlobMetadata {
        BlobMetadata {
            size: meta.size,
            last_modified_at: Timestamp::from(meta.last_modified.timestamp_millis().max(0) as u64),
        }
    }

    async fn list_objects(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        bucket: &str,
        prefix: &Path,
    ) -> Result<Vec<ObjectMeta>, Error> {
        let store = self.store_for(bucket)?;
        let prefix_str = blob_path_to_string(prefix)?;
        let prefix_with_slash = if prefix_str.is_empty() {
            None
        } else if prefix_str.ends_with('/') {
            Some(ObjectPath::parse(&prefix_str)?)
        } else {
            Some(ObjectPath::parse(format!("{prefix_str}/"))?)
        };

        with_retries_customized(
            target_label,
            op_label,
            Some(format!("{bucket} - {prefix_str}")),
            &self.config.retries,
            &(store, prefix_with_slash),
            |(store, prefix)| {
                Box::pin(async move {
                    let mut stream = store.list(prefix.as_ref());
                    let mut result = Vec::new();
                    while let Some(item) = stream.next().await {
                        result.push(item?);
                    }
                    Ok(result)
                })
            },
            Self::is_retriable,
            Self::error_as_loggable,
            false,
        )
        .await
        .map_err(Error::from)
    }

    async fn prefix_has_objects(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        bucket: &str,
        prefix: &Path,
    ) -> Result<bool, Error> {
        let store = self.store_for(bucket)?;
        let prefix_str = blob_path_to_string(prefix)?;
        let prefix_path = if prefix_str.is_empty() {
            None
        } else if prefix_str.ends_with('/') {
            Some(ObjectPath::parse(&prefix_str)?)
        } else {
            Some(ObjectPath::parse(format!("{prefix_str}/"))?)
        };

        with_retries_customized(
            target_label,
            op_label,
            Some(format!("{bucket} - {prefix_str}")),
            &self.config.retries,
            &(store, prefix_path),
            |(store, prefix)| {
                Box::pin(async move {
                    let mut stream = store.list(prefix.as_ref());
                    match stream.next().await {
                        Some(Ok(_)) => Ok(true),
                        Some(Err(err)) => Err(err),
                        None => Ok(false),
                    }
                })
            },
            Self::is_retriable,
            Self::error_as_loggable,
            false,
        )
        .await
        .map_err(Error::from)
    }

    async fn head_object(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        bucket: &str,
        key: &ObjectPath,
        op_id: String,
    ) -> Result<Option<ObjectMeta>, Error> {
        let store = self.store_for(bucket)?;
        let result = with_retries_customized(
            target_label,
            op_label,
            Some(op_id),
            &self.config.retries,
            &(store, key.clone()),
            |(store, key)| Box::pin(async move { store.head(key).await }),
            Self::is_retriable,
            Self::error_as_loggable,
            false,
        )
        .await;

        match result {
            Ok(meta) => Ok(Some(meta)),
            Err(err) if Self::is_not_found(&err) => Ok(None),
            Err(err) => Err(err.into()),
        }
    }
}

#[async_trait]
impl BlobStorage for GcsBlobStorage {
    async fn get_raw(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: BlobStorageNamespace,
        path: &Path,
    ) -> Result<Option<Vec<u8>>, Error> {
        validate_relative_blob_path(path)?;
        let bucket = self.bucket_of(&namespace).clone();
        let key = Self::object_path(&self.prefix_of(&namespace).join(path))?;
        let store = self.store_for(&bucket)?;

        let result = with_retries_customized(
            target_label,
            op_label,
            Some(format!("{bucket} - {key}")),
            &self.config.retries,
            &(store, key),
            |(store, key)| {
                Box::pin(async move {
                    let result = store.get(key).await?;
                    let bytes = result.bytes().await?;
                    Ok(bytes)
                })
            },
            Self::is_retriable,
            Self::error_as_loggable,
            false,
        )
        .await;

        match result {
            Ok(bytes) => Ok(Some(bytes.to_vec())),
            Err(err) if Self::is_not_found(&err) => Ok(None),
            Err(err) => Err(err.into()),
        }
    }

    async fn get_stream(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: BlobStorageNamespace,
        path: &Path,
    ) -> Result<Option<BoxStream<'static, Result<Bytes, Error>>>, Error> {
        validate_relative_blob_path(path)?;
        let bucket = self.bucket_of(&namespace).clone();
        let key = Self::object_path(&self.prefix_of(&namespace).join(path))?;
        let store = self.store_for(&bucket)?;

        let result = with_retries_customized(
            target_label,
            op_label,
            Some(format!("{bucket} - {key}")),
            &self.config.retries,
            &(store, key),
            |(store, key)| Box::pin(async move { store.get(key).await }),
            Self::is_retriable,
            Self::error_as_loggable,
            false,
        )
        .await;

        match result {
            Ok(get_result) => {
                let stream = get_result
                    .into_stream()
                    .map(|item| item.map_err(Error::from));
                Ok(Some(Box::pin(stream)))
            }
            Err(err) if Self::is_not_found(&err) => Ok(None),
            Err(err) => Err(err.into()),
        }
    }

    async fn get_raw_slice(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: BlobStorageNamespace,
        path: &Path,
        start: u64,
        end: u64,
    ) -> Result<Option<Vec<u8>>, Error> {
        validate_relative_blob_path(path)?;
        let bucket = self.bucket_of(&namespace).clone();
        let key = Self::object_path(&self.prefix_of(&namespace).join(path))?;
        let store = self.store_for(&bucket)?;

        // GCS range end is inclusive; BlobStorage end is exclusive (same as S3 range end).
        let inclusive_end = end.saturating_sub(1);
        if start > inclusive_end {
            return Ok(Some(Vec::new()));
        }

        let result = with_retries_customized(
            target_label,
            op_label,
            Some(format!("{bucket} - {key}")),
            &self.config.retries,
            &(store, key, start, inclusive_end),
            |(store, key, start, inclusive_end)| {
                Box::pin(async move {
                    let result = store
                        .get_opts(
                            key,
                            GetOptions::new().with_range(Some(*start..(*inclusive_end + 1))),
                        )
                        .await?;
                    let bytes = result.bytes().await?;
                    Ok(bytes)
                })
            },
            Self::is_retriable,
            Self::error_as_loggable,
            false,
        )
        .await;

        match result {
            Ok(bytes) => Ok(Some(bytes.to_vec())),
            Err(err) if Self::is_not_found(&err) => Ok(None),
            Err(err) => Err(err.into()),
        }
    }

    async fn get_metadata(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: BlobStorageNamespace,
        path: &Path,
    ) -> Result<Option<BlobMetadata>, Error> {
        validate_relative_blob_path(path)?;
        let bucket = self.bucket_of(&namespace).clone();
        let key_path = self.prefix_of(&namespace).join(path);
        let key = Self::object_path(&key_path)?;
        let op_id = format!("{bucket} - {key}");

        if let Some(meta) = self
            .head_object(target_label, op_label, &bucket, &key, op_id.clone())
            .await?
        {
            return Ok(Some(Self::metadata_from_object_meta(&meta)));
        }

        let marker = Self::object_path(&key_path.join("__dir_marker"))?;
        if let Some(meta) = self
            .head_object(target_label, op_label, &bucket, &marker, op_id)
            .await?
        {
            return Ok(Some(BlobMetadata {
                size: 0,
                last_modified_at: Timestamp::from(
                    meta.last_modified.timestamp_millis().max(0) as u64
                ),
            }));
        }

        Ok(None)
    }

    async fn put_raw(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: BlobStorageNamespace,
        path: &Path,
        data: &[u8],
    ) -> Result<(), Error> {
        validate_relative_blob_path(path)?;
        let bucket = self.bucket_of(&namespace).clone();
        let key = Self::object_path(&self.prefix_of(&namespace).join(path))?;
        let store = self.store_for(&bucket)?;
        let payload = PutPayload::from(Bytes::copy_from_slice(data));

        with_retries_customized(
            target_label,
            op_label,
            Some(format!("{bucket} - {key}")),
            &self.config.retries,
            &(store, key, payload),
            |(store, key, payload)| {
                Box::pin(async move {
                    store.put(key, payload.clone()).await?;
                    Ok(())
                })
            },
            Self::is_retriable,
            Self::error_as_loggable,
            false,
        )
        .await
        .map_err(Error::from)
    }

    async fn put_stream(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: BlobStorageNamespace,
        path: &Path,
        stream: &dyn ErasedReplayableStream<Item = Result<Vec<u8>, Error>, Error = Error>,
    ) -> Result<(), Error> {
        validate_relative_blob_path(path)?;
        let bucket = self.bucket_of(&namespace).clone();
        let key = Self::object_path(&self.prefix_of(&namespace).join(path))?;
        let store = self.store_for(&bucket)?;

        // Collect into a single payload so retries can re-send the full body.
        // The stream is replayable; length is known for progress/metrics.
        let _length = stream.length_erased().await?;
        let mut chunks = stream.make_stream_erased().await?;
        let mut data = Vec::new();
        while let Some(chunk) = chunks.next().await {
            data.extend(chunk?);
        }
        let payload = PutPayload::from(Bytes::from(data));

        with_retries_customized(
            target_label,
            op_label,
            Some(format!("{bucket} - {key}")),
            &self.config.retries,
            &(store, key, payload),
            |(store, key, payload)| {
                Box::pin(async move {
                    store.put(key, payload.clone()).await?;
                    Ok(())
                })
            },
            Self::is_retriable,
            Self::error_as_loggable,
            false,
        )
        .await
        .map_err(Error::from)
    }

    async fn delete(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: BlobStorageNamespace,
        path: &Path,
    ) -> Result<(), Error> {
        validate_relative_blob_path(path)?;
        let bucket = self.bucket_of(&namespace).clone();
        let key = Self::object_path(&self.prefix_of(&namespace).join(path))?;
        let store = self.store_for(&bucket)?;

        let result = with_retries_customized(
            target_label,
            op_label,
            Some(format!("{bucket} - {key}")),
            &self.config.retries,
            &(store, key),
            |(store, key)| Box::pin(async move { store.delete(key).await }),
            Self::is_retriable,
            Self::error_as_loggable,
            false,
        )
        .await;

        match result {
            Ok(()) => Ok(()),
            // Match S3: deleting a missing key is not an error.
            Err(err) if Self::is_not_found(&err) => Ok(()),
            Err(err) => Err(err.into()),
        }
    }

    async fn delete_many(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: BlobStorageNamespace,
        paths: &[PathBuf],
    ) -> Result<(), Error> {
        for path in paths {
            validate_relative_blob_path(path)?;
        }
        let bucket = self.bucket_of(&namespace).clone();
        let prefix = self.prefix_of(&namespace);
        let store = self.store_for(&bucket)?;

        let keys = paths
            .iter()
            .map(|path| Self::object_path(&prefix.join(path)))
            .collect::<Result<Vec<_>, _>>()?;

        with_retries_customized(
            target_label,
            op_label,
            Some(format!("{bucket} - batch delete {}", keys.len())),
            &self.config.retries,
            &(store, keys),
            |(store, keys)| {
                let store = Arc::clone(store);
                let keys = keys.clone();
                Box::pin(async move {
                    for key in keys {
                        match store.delete(&key).await {
                            Ok(()) => {}
                            Err(err) if Self::is_not_found(&err) => {}
                            Err(err) => return Err(err),
                        }
                    }
                    Ok(())
                })
            },
            Self::is_retriable,
            Self::error_as_loggable,
            false,
        )
        .await
        .map_err(Error::from)
    }

    async fn create_dir(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: BlobStorageNamespace,
        path: &Path,
    ) -> Result<(), Error> {
        validate_relative_blob_path(path)?;
        let bucket = self.bucket_of(&namespace).clone();
        let marker =
            Self::object_path(&self.prefix_of(&namespace).join(path).join("__dir_marker"))?;
        let store = self.store_for(&bucket)?;
        let payload = PutPayload::from(Bytes::new());

        with_retries_customized(
            target_label,
            op_label,
            Some(format!("{bucket} - {marker}")),
            &self.config.retries,
            &(store, marker, payload),
            |(store, marker, payload)| {
                Box::pin(async move {
                    store.put(marker, payload.clone()).await?;
                    Ok(())
                })
            },
            Self::is_retriable,
            Self::error_as_loggable,
            false,
        )
        .await
        .map_err(Error::from)
    }

    async fn list_dir(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: BlobStorageNamespace,
        path: &Path,
    ) -> Result<Vec<PathBuf>, Error> {
        validate_relative_blob_path(path)?;
        let bucket = self.bucket_of(&namespace);
        let namespace_root = self.prefix_of(&namespace);
        let key = namespace_root.join(path);

        Ok(self
            .list_objects(target_label, op_label, bucket, &key)
            .await?
            .into_iter()
            .map(|obj| PathBuf::from(obj.location.as_ref()))
            .filter_map(|path| {
                let is_dir_marker =
                    path.file_name().and_then(|s| s.to_str()) == Some("__dir_marker");
                let is_nested = path.parent() != Some(&key);
                if is_nested {
                    if is_dir_marker {
                        path.parent().map(|p| p.to_path_buf())
                    } else {
                        None
                    }
                } else if is_dir_marker {
                    None
                } else {
                    Some(path)
                }
            })
            .filter_map(|path| {
                path.strip_prefix(&namespace_root)
                    .ok()
                    .map(|p| p.to_path_buf())
            })
            .collect::<Vec<_>>())
    }

    async fn delete_dir(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: BlobStorageNamespace,
        path: &Path,
    ) -> Result<bool, Error> {
        validate_relative_blob_path(path)?;
        let bucket = self.bucket_of(&namespace).clone();
        let key = self.prefix_of(&namespace).join(path);
        let store = self.store_for(&bucket)?;

        let objects = self
            .list_objects(target_label, op_label, &bucket, &key)
            .await?;
        let has_entries = !objects.is_empty();

        if has_entries {
            let keys = objects
                .into_iter()
                .map(|obj| obj.location)
                .collect::<Vec<_>>();

            with_retries_customized(
                target_label,
                op_label,
                Some(format!("{bucket} - delete_dir {key:?}")),
                &self.config.retries,
                &(store, keys),
                |(store, keys)| {
                    let store = Arc::clone(store);
                    let keys = keys.clone();
                    Box::pin(async move {
                        for key in keys {
                            match store.delete(&key).await {
                                Ok(()) => {}
                                Err(err) if Self::is_not_found(&err) => {}
                                Err(err) => return Err(err),
                            }
                        }
                        Ok(())
                    })
                },
                Self::is_retriable,
                Self::error_as_loggable,
                false,
            )
            .await
            .map_err(Error::from)?;
        }

        Ok(has_entries)
    }

    async fn exists(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: BlobStorageNamespace,
        path: &Path,
    ) -> Result<ExistsResult, Error> {
        validate_relative_blob_path(path)?;
        let bucket = self.bucket_of(&namespace).clone();
        let key_path = self.prefix_of(&namespace).join(path);
        let key = Self::object_path(&key_path)?;
        let op_id = format!("{bucket} - {key}");

        if self
            .head_object(target_label, op_label, &bucket, &key, op_id.clone())
            .await?
            .is_some()
        {
            return Ok(ExistsResult::File);
        }

        let marker = Self::object_path(&key_path.join("__dir_marker"))?;
        if self
            .head_object(target_label, op_label, &bucket, &marker, op_id)
            .await?
            .is_some()
        {
            return Ok(ExistsResult::Directory);
        }

        if self
            .prefix_has_objects(target_label, op_label, &bucket, &key_path)
            .await?
        {
            Ok(ExistsResult::Directory)
        } else {
            Ok(ExistsResult::DoesNotExist)
        }
    }

    async fn copy(
        &self,
        target_label: &'static str,
        op_label: &'static str,
        namespace: BlobStorageNamespace,
        from: &Path,
        to: &Path,
    ) -> Result<(), Error> {
        validate_relative_blob_path(from)?;
        validate_relative_blob_path(to)?;
        let bucket = self.bucket_of(&namespace).clone();
        let from_key = Self::object_path(&self.prefix_of(&namespace).join(from))?;
        let to_key = Self::object_path(&self.prefix_of(&namespace).join(to))?;
        let store = self.store_for(&bucket)?;

        with_retries_customized(
            target_label,
            op_label,
            Some(format!("{bucket} - {from_key} -> {to_key}")),
            &self.config.retries,
            &(store, from_key, to_key),
            |(store, from_key, to_key)| {
                Box::pin(async move {
                    store.copy(from_key, to_key).await?;
                    Ok(())
                })
            },
            Self::is_retriable,
            Self::error_as_loggable,
            false,
        )
        .await
        .map_err(Error::from)
    }
}
