use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use dashmap::DashMap;
use tracing::{debug, info};

use crate::storage::{ListResult, StorageBackend, StorageObject, StoreError, BucketType};

pub struct TieredBackend {
    cache: Arc<dyn StorageBackend>,
    storage: Arc<dyn StorageBackend>,
    // Maps bucket name to its type
    bucket_types: DashMap<String, BucketType>,
}

impl TieredBackend {
    pub fn new(cache: Arc<dyn StorageBackend>, storage: Arc<dyn StorageBackend>) -> Self {
        Self {
            cache,
            storage,
            bucket_types: DashMap::new(),
        }
    }

    /// Populates bucket_types by scanning underlying backends.
    /// Critical for persistence after restarts.
    pub async fn hydrate(&self) {
        // Scan storage backend - anything here is a Storage type
        let storage_buckets = self.storage.list_buckets().await;
        for (name, _) in storage_buckets {
            info!("TieredBackend: Hydrating discovered storage bucket: {}", name);
            self.bucket_types.insert(name, BucketType::Storage);
        }

        // Scan cache (in case it has WAL persistence)
        let cache_buckets = self.cache.list_buckets().await;
        for (name, _) in cache_buckets {
            if !self.bucket_types.contains_key(&name) {
                self.bucket_types.insert(name, BucketType::Cache);
            }
        }
    }

    fn get_backend(&self, bucket: &str) -> Result<Arc<dyn StorageBackend>, StoreError> {
        let btype = self.bucket_types.get(bucket)
            .map(|val| *val)
            .unwrap_or(BucketType::Cache); // Default to cache

        match btype {
            BucketType::Cache => Ok(self.cache.clone()),
            BucketType::Storage => Ok(self.storage.clone()),
        }
    }
}

#[async_trait]
impl StorageBackend for TieredBackend {
    async fn create_bucket(&self, bucket: &str) -> Result<(), StoreError> {
        self.create_bucket_with_type(bucket, BucketType::Cache).await
    }

    async fn create_bucket_with_type(&self, bucket: &str, btype: BucketType) -> Result<(), StoreError> {
        info!("TieredBackend: Creating bucket {} with type {:?}", bucket, btype);
        self.bucket_types.insert(bucket.to_string(), btype);
        
        match btype {
            BucketType::Cache => self.cache.create_bucket(bucket).await,
            BucketType::Storage => self.storage.create_bucket(bucket).await,
        }
    }

    async fn delete_bucket(&self, bucket: &str) -> Result<(), StoreError> {
        let backend = self.get_backend(bucket)?;
        let res = backend.delete_bucket(bucket).await;
        if res.is_ok() {
            self.bucket_types.remove(bucket);
        }
        res
    }

    async fn list_buckets(&self) -> Vec<(String, DateTime<Utc>)> {
        // Collect from both backends
        let mut cache_buckets = self.cache.list_buckets().await;
        let mut storage_buckets = self.storage.list_buckets().await;
        
        // Remove duplicates just in case
        let mut buckets = HashMap::new();
        for (b, dt) in cache_buckets { buckets.insert(b, dt); }
        for (b, dt) in storage_buckets { buckets.insert(b, dt); }
        
        let mut res: Vec<_> = buckets.into_iter().collect();
        res.sort_by(|a, b| a.0.cmp(&b.0));
        res
    }

    async fn bucket_exists(&self, bucket: &str) -> bool {
        self.cache.bucket_exists(bucket).await || self.storage.bucket_exists(bucket).await
    }

    async fn put_object(
        &self,
        bucket: &str,
        key: &str,
        data: Bytes,
        content_type: Option<String>,
        ttl_secs: Option<i64>,
        metadata: HashMap<String, String>,
    ) -> Result<String, StoreError> {
        let backend = self.get_backend(bucket)?;
        backend.put_object(bucket, key, data, content_type, ttl_secs, metadata).await
    }

    async fn get_object(&self, bucket: &str, key: &str) -> Result<Arc<StorageObject>, StoreError> {
        let backend = self.get_backend(bucket)?;
        backend.get_object(bucket, key).await
    }

    async fn head_object(&self, bucket: &str, key: &str) -> Result<Arc<StorageObject>, StoreError> {
        let backend = self.get_backend(bucket)?;
        backend.head_object(bucket, key).await
    }

    async fn delete_object(&self, bucket: &str, key: &str) -> Result<(), StoreError> {
        let backend = self.get_backend(bucket)?;
        backend.delete_object(bucket, key).await
    }

    async fn list_objects(
        &self,
        bucket: &str,
        prefix: Option<&str>,
        delimiter: Option<&str>,
        max_keys: usize,
    ) -> Result<ListResult, StoreError> {
        let backend = self.get_backend(bucket)?;
        backend.list_objects(bucket, prefix, delimiter, max_keys).await
    }

    async fn cleanup_expired(&self) -> usize {
        let mut removed = 0;
        removed += self.cache.cleanup_expired().await;
        removed += self.storage.cleanup_expired().await;
        removed
    }

    async fn stats(&self) -> (usize, usize, usize) {
        let (cb, co, cby) = self.cache.stats().await;
        let (sb, so, sby) = self.storage.stats().await;
        (cb + sb, co + so, cby + sby)
    }

    async fn create_multipart_upload(&self, bucket: &str, key: &str, content_type: Option<String>, metadata: HashMap<String, String>) -> Result<String, StoreError> {
        let backend = self.get_backend(bucket)?;
        backend.create_multipart_upload(bucket, key, content_type, metadata).await
    }

    async fn upload_part(&self, bucket: &str, key: &str, upload_id: &str, part_number: usize, data: Bytes) -> Result<String, StoreError> {
        let backend = self.get_backend(bucket)?;
        backend.upload_part(bucket, key, upload_id, part_number, data).await
    }

    async fn complete_multipart_upload(&self, bucket: &str, key: &str, upload_id: &str, parts_list: Vec<(usize, String)>) -> Result<String, StoreError> {
        let backend = self.get_backend(bucket)?;
        backend.complete_multipart_upload(bucket, key, upload_id, parts_list).await
    }

    async fn abort_multipart_upload(&self, bucket: &str, key: &str, upload_id: &str) -> Result<(), StoreError> {
        let backend = self.get_backend(bucket)?;
        backend.abort_multipart_upload(bucket, key, upload_id).await
    }
}
