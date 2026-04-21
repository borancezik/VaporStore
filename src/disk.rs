use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Duration, Utc};
use dashmap::DashMap;
use tokio::fs;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::config::Config;
use crate::storage::{BucketType, ListResult, StorageBackend, StorageObject, StoreError, ObjectMeta};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct DiskObjectMeta {
    pub content_type: String,
    pub size: usize,
    pub etag: String,
    pub last_modified: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    pub metadata: HashMap<String, String>,
}

pub struct DiskBackend {
    config: Config,
    data_dir: PathBuf,
    uploads_dir: PathBuf,
    // Manage buckets in memory map for fast existence checks
    buckets: DashMap<String, DateTime<Utc>>,
    uploads: DashMap<String, (String, String)>, // upload_id -> (bucket, key)
    stats_objects: AtomicUsize,
    stats_bytes: AtomicUsize,
}

impl DiskBackend {
    pub async fn new(config: Config) -> Self {
        let root_dir = Path::new(&config.data_dir);
        let data_dir = root_dir.join("storage");
        let uploads_dir = root_dir.join("uploads");
        fs::create_dir_all(&data_dir).await.unwrap_or_default();
        fs::create_dir_all(&uploads_dir).await.unwrap_or_default();
        
        let backend = Self {
            config,
            data_dir,
            uploads_dir,
            buckets: DashMap::new(),
            uploads: DashMap::new(),
            stats_objects: AtomicUsize::new(0),
            stats_bytes: AtomicUsize::new(0),
        };
        
        let _ = backend.hydrate().await;
        backend
    }

    async fn hydrate(&self) -> std::io::Result<()> {
        let mut dir = fs::read_dir(&self.data_dir).await?;
        while let Some(entry) = dir.next_entry().await? {
            let path = entry.path();
            if path.is_dir() {
                if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
                    if name.starts_with('_') || name == "uploads" {
                        continue;
                    }
                    let md = entry.metadata().await?;
                    let created = md.created().map(|t| DateTime::<Utc>::from(t)).unwrap_or_else(|_| Utc::now());
                    self.buckets.insert(name.to_string(), created);
                    
                    // Count objects/bytes (simplified)
                    let mut obj_dir = fs::read_dir(&path).await?;
                    while let Some(obj_entry) = obj_dir.next_entry().await? {
                        if obj_entry.path().extension().and_then(|s| s.to_str()) != Some("meta") {
                            self.stats_objects.fetch_add(1, Ordering::Relaxed);
                            self.stats_bytes.fetch_add(obj_entry.metadata().await?.len() as usize, Ordering::Relaxed);
                        }
                    }
                }
            }
        }

        // Hydrate active multipart uploads
        if let Ok(mut uploads_dir) = fs::read_dir(&self.uploads_dir).await {
            while let Ok(Some(entry)) = uploads_dir.next_entry().await {
                if entry.file_type().await.map(|t| t.is_dir()).unwrap_or(false) {
                    let upload_id = entry.file_name().into_string().unwrap_or_default();
                    let info_path = entry.path().join("info.json");
                    if let Ok(info_json) = fs::read(&info_path).await {
                        if let Ok(info) = serde_json::from_slice::<serde_json::Value>(&info_json) {
                            if let (Some(bucket), Some(key)) = (info["bucket"].as_str(), info["key"].as_str()) {
                                self.uploads.insert(upload_id, (bucket.to_string(), key.to_string()));
                            }
                        }
                    }
                }
            }
        }

        Ok(())
    }

    fn bucket_dir(&self, bucket: &str) -> PathBuf {
        self.data_dir.join(bucket)
    }

    fn object_path(&self, bucket: &str, key: &str) -> PathBuf {
        // Simple sanitization. In prod, we'd base64 encode or safe-path encode the key.
        let safe_key = key.replace("/", "__");
        self.bucket_dir(bucket).join(safe_key)
    }

    fn meta_path(&self, bucket: &str, key: &str) -> PathBuf {
        let safe_key = key.replace("/", "__");
        self.bucket_dir(bucket).join(format!("{}.meta", safe_key))
    }

    fn upload_parts_dir(&self, upload_id: &str) -> PathBuf {
        self.uploads_dir.join(upload_id)
    }
}

#[async_trait]
impl StorageBackend for DiskBackend {
    async fn create_bucket(&self, bucket: &str) -> Result<(), StoreError> {
        if self.buckets.contains_key(bucket) {
            return Err(StoreError::BucketAlreadyExists(bucket.to_string()));
        }
        let dir = self.bucket_dir(bucket);
        fs::create_dir_all(&dir).await.map_err(|e| StoreError::InvalidRequest(e.to_string()))?;
        self.buckets.insert(bucket.to_string(), Utc::now());
        Ok(())
    }

    async fn delete_bucket(&self, bucket: &str) -> Result<(), StoreError> {
        if !self.buckets.contains_key(bucket) {
            return Err(StoreError::NoSuchBucket(bucket.into()));
        }
        let dir = self.bucket_dir(bucket);
        
        let mut child = fs::read_dir(&dir).await.map_err(|e| StoreError::InvalidRequest(e.to_string()))?;
        if child.next_entry().await.ok().flatten().is_some() {
            return Err(StoreError::BucketNotEmpty(bucket.into()));
        }
        
        fs::remove_dir_all(&dir).await.map_err(|e| StoreError::InvalidRequest(e.to_string()))?;
        self.buckets.remove(bucket);
        Ok(())
    }    

    async fn list_buckets(&self) -> Vec<(String, DateTime<Utc>)> {
        self.buckets.iter().map(|kv| (kv.key().clone(), *kv.value())).collect()
    }

    async fn bucket_exists(&self, bucket: &str) -> bool {
        self.buckets.contains_key(bucket)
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
        if !self.buckets.contains_key(bucket) {
            return Err(StoreError::NoSuchBucket(bucket.into()));
        }

        let size = data.len();
        let etag = format!("{:x}", md5::compute(&data));
        let now = Utc::now();
        // Since it's permanent, default TTL defaults to +10 years if not set
        let ttl = ttl_secs.unwrap_or(3600 * 24 * 365 * 10);
        let expires_at = now + Duration::seconds(ttl);

        let ctype = content_type.unwrap_or_else(|| "application/octet-stream".to_string());
        
        let meta = DiskObjectMeta {
            content_type: ctype,
            size,
            etag: etag.clone(),
            last_modified: now,
            expires_at,
            metadata,
        };

        let obj_path = self.object_path(bucket, key);
        let meta_path = self.meta_path(bucket, key);

        // Check if updating
        if fs::metadata(&obj_path).await.is_ok() {
            let old_meta_json = fs::read(&meta_path).await.unwrap_or_default();
            if let Ok(old_m) = serde_json::from_slice::<DiskObjectMeta>(&old_meta_json) {
                 self.stats_bytes.fetch_sub(old_m.size, Ordering::Relaxed);
                 self.stats_objects.fetch_sub(1, Ordering::Relaxed);
            }
        }

        fs::write(&obj_path, data).await.map_err(|e: std::io::Error| StoreError::InvalidRequest(e.to_string()))?;
        let meta_json = serde_json::to_string(&meta).unwrap();
        fs::write(&meta_path, meta_json).await.map_err(|e: std::io::Error| StoreError::InvalidRequest(e.to_string()))?;

        self.stats_bytes.fetch_add(size, Ordering::Relaxed);
        self.stats_objects.fetch_add(1, Ordering::Relaxed);

        Ok(etag)
    }

    async fn get_object(&self, bucket: &str, key: &str) -> Result<Arc<StorageObject>, StoreError> {
        if !self.buckets.contains_key(bucket) {
            return Err(StoreError::NoSuchBucket(bucket.to_string()));
        }

        let obj_path = self.object_path(bucket, key);
        let meta_path = self.meta_path(bucket, key);

        if fs::metadata(&obj_path).await.is_err() {
            return Err(StoreError::NoSuchKey(key.to_string()));
        }

        let meta_json = fs::read(&meta_path).await.map_err(|_| StoreError::NoSuchKey(key.into()))?;
        let meta: DiskObjectMeta = serde_json::from_slice(&meta_json).map_err(|_| StoreError::InvalidRequest("Corrupted meta".into()))?;

        if Utc::now() > meta.expires_at {
            // Delete expired file
            let _ = self.delete_object(bucket, key).await;
            return Err(StoreError::NoSuchKey(key.to_string()));
        }

        let data = fs::read(&obj_path).await.map_err(|_| StoreError::NoSuchKey(key.into()))?;

        let obj = StorageObject {
            key: key.to_string(),
            data: Bytes::from(data),
            content_type: meta.content_type,
            size: meta.size,
            etag: meta.etag,
            last_modified: meta.last_modified,
            expires_at: meta.expires_at,
            metadata: meta.metadata,
        };

        Ok(Arc::new(obj))
    }

    async fn head_object(&self, bucket: &str, key: &str) -> Result<Arc<StorageObject>, StoreError> {
        // Without reading `data` fully for optimal HEAD. Here we just read it fully to fit Arc<StorageObject> trait limits.
        self.get_object(bucket, key).await
    }

    async fn delete_object(&self, bucket: &str, key: &str) -> Result<(), StoreError> {
        let obj_path = self.object_path(bucket, key);
        let meta_path = self.meta_path(bucket, key);

        if fs::metadata(&obj_path).await.is_err() {
            return Ok(()); // Already deleted
        }

        if let Ok(meta_json) = fs::read(&meta_path).await {
            if let Ok(meta) = serde_json::from_slice::<DiskObjectMeta>(&meta_json) {
                self.stats_bytes.fetch_sub(meta.size, Ordering::Relaxed);
                self.stats_objects.fetch_sub(1, Ordering::Relaxed);
            }
        }

        let _ = fs::remove_file(obj_path).await;
        let _ = fs::remove_file(meta_path).await;
        Ok(())
    }

    async fn list_objects(
        &self,
        bucket: &str,
        prefix: Option<&str>,
        delimiter: Option<&str>,
        max_keys: usize,
    ) -> Result<ListResult, StoreError> {
        if !self.buckets.contains_key(bucket) {
            return Err(StoreError::NoSuchBucket(bucket.into()));
        }

        let prefix = prefix.unwrap_or("");
        let delimiter = delimiter.unwrap_or("");
        
        let mut contents = Vec::new();
        let mut common_prefixes = std::collections::HashSet::new();

        let dir = self.bucket_dir(bucket);
        if let Ok(mut entries) = fs::read_dir(&dir).await {
            while let Ok(Some(entry)) = entries.next_entry().await {
                let name = entry.file_name().into_string().unwrap_or_default();
                if name.ends_with(".meta") {
                    continue;
                }
                
                let key = name.replace("__", "/");
                if !key.starts_with(prefix) {
                    continue;
                }

                if !delimiter.is_empty() {
                    let after_prefix = &key[prefix.len()..];
                    if let Some(pos) = after_prefix.find(delimiter) {
                        let common = format!("{}{}{}", prefix, &after_prefix[..pos], delimiter);
                        common_prefixes.insert(common);
                        continue;
                    }
                }

                let meta_path = self.meta_path(bucket, &key);
                if let Ok(meta_json) = fs::read(&meta_path).await {
                    if let Ok(meta) = serde_json::from_slice::<DiskObjectMeta>(&meta_json) {
                        contents.push(ObjectMeta {
                            key,
                            size: meta.size,
                            etag: meta.etag.clone(),
                            last_modified: meta.last_modified,
                        });
                    }
                }

                if contents.len() >= max_keys {
                   break;
                }
            }
        }

        contents.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        let mut prefixes: Vec<_> = common_prefixes.into_iter().collect();
        prefixes.sort();

        Ok(ListResult {
            contents,
            common_prefixes: prefixes,
            is_truncated: false,
        })
    }

    async fn cleanup_expired(&self) -> usize {
        let mut removed = 0;
        let now = Utc::now();

        // Iterate through all buckets
        for bucket_entry in self.buckets.iter() {
            let bucket_name = bucket_entry.key();
            let dir = self.bucket_dir(bucket_name);
            
            if let Ok(mut entries) = fs::read_dir(&dir).await {
                while let Ok(Some(entry)) = entries.next_entry().await {
                    let name = entry.file_name().into_string().unwrap_or_default();
                    if !name.ends_with(".meta") {
                        continue;
                    }
                    
                    let meta_path = entry.path();
                    if let Ok(meta_json) = fs::read(&meta_path).await {
                        if let Ok(meta) = serde_json::from_slice::<DiskObjectMeta>(&meta_json) {
                            if now > meta.expires_at {
                                let key = name.trim_end_matches(".meta").replace("__", "/");
                                if self.delete_object(bucket_name, &key).await.is_ok() {
                                    removed += 1;
                                }
                            }
                        }
                    }
                }
            }
        }

        // Cleanup orphaned multipart uploads (> 24 hours old)
        let orphan_threshold = now - Duration::hours(24);
        if let Ok(mut entries) = fs::read_dir(&self.uploads_dir).await {
            while let Ok(Some(entry)) = entries.next_entry().await {
                if let Ok(file_type) = entry.file_type().await {
                    if file_type.is_dir() {
                        let info_path = entry.path().join("info.json");
                        let mut is_orphaned = false;
                        
                        if let Ok(info_json) = fs::read(&info_path).await {
                            if let Ok(info) = serde_json::from_slice::<serde_json::Value>(&info_json) {
                                if let Some(started_at_str) = info["started_at"].as_str() {
                                    if let Ok(started_at) = started_at_str.parse::<DateTime<Utc>>() {
                                        if started_at < orphan_threshold {
                                            is_orphaned = true;
                                        }
                                    }
                                }
                            }
                        } else if let Ok(metadata) = entry.metadata().await {
                            // Fallback if info.json doesn't exist
                            if let Ok(modified) = metadata.modified() {
                                if let Ok(sys_time) = modified.duration_since(std::time::SystemTime::UNIX_EPOCH) {
                                    let modified_dt = DateTime::<Utc>::from_timestamp(sys_time.as_secs() as i64, 0).unwrap_or(now);
                                    if modified_dt < orphan_threshold {
                                        is_orphaned = true;
                                    }
                                }
                            }
                        }

                        if is_orphaned {
                            let upload_id = entry.file_name().into_string().unwrap_or_default();
                            let _ = fs::remove_dir_all(&entry.path()).await;
                            self.uploads.remove(&upload_id);
                            removed += 1;
                        }
                    }
                }
            }
        }

        removed
    }

    async fn stats(&self) -> (usize, usize, usize) {
        (
            self.buckets.len(),
            self.stats_objects.load(Ordering::Relaxed),
            self.stats_bytes.load(Ordering::Relaxed),
        )
    }

    async fn create_multipart_upload(&self, bucket: &str, key: &str, content_type: Option<String>, metadata: HashMap<String, String>) -> Result<String, StoreError> {
        if !self.buckets.contains_key(bucket) {
            return Err(StoreError::NoSuchBucket(bucket.into()));
        }

        let upload_id = uuid::Uuid::new_v4().to_string();
        let parts_dir = self.upload_parts_dir(&upload_id);
        
        fs::create_dir_all(&parts_dir).await.map_err(|e| StoreError::InvalidRequest(e.to_string()))?;
        
        // We'll store a JSON with original upload info in the upload dir
        let upload_info = serde_json::json!({
            "bucket": bucket,
            "key": key,
            "content_type": content_type,
            "metadata": metadata,
            "started_at": Utc::now()
        });
        fs::write(parts_dir.join("info.json"), serde_json::to_string(&upload_info).unwrap()).await.ok();

        self.uploads.insert(upload_id.clone(), (bucket.to_string(), key.to_string()));
        Ok(upload_id)
    }

    async fn upload_part(&self, bucket: &str, key: &str, upload_id: &str, part_number: usize, data: Bytes) -> Result<String, StoreError> {
        let (stored_bucket, stored_key) = self.uploads.get(upload_id)
            .map(|v| v.clone())
            .ok_or_else(|| StoreError::InvalidRequest("NoSuchUpload".into()))?;
        
        if stored_bucket != bucket || stored_key != key {
            return Err(StoreError::InvalidRequest("Bucket/Key mismatch for UploadId".into()));
        }

        let etag = format!("{:x}", md5::compute(&data));
        let parts_dir = self.upload_parts_dir(upload_id);
        let part_path = parts_dir.join(format!("part_{}", part_number));
        
        fs::write(part_path, data).await.map_err(|e| StoreError::InvalidRequest(e.to_string()))?;
        
        Ok(etag)
    }

    async fn complete_multipart_upload(&self, bucket: &str, key: &str, upload_id: &str, parts_list: Vec<(usize, String)>) -> Result<String, StoreError> {
        let (stored_bucket, stored_key) = self.uploads.get(upload_id)
            .map(|v| v.clone())
            .ok_or_else(|| StoreError::InvalidRequest("NoSuchUpload".into()))?;
        
        if stored_bucket != bucket || stored_key != key {
            return Err(StoreError::InvalidRequest("Bucket/Key mismatch for UploadId".into()));
        }

        let parts_dir = self.upload_parts_dir(upload_id);
        
        // Load original metadata to get TTL and ContentType
        let info_json = fs::read(parts_dir.join("info.json")).await.map_err(|_| StoreError::InvalidRequest("Upload info lost".into()))?;
        let info: serde_json::Value = serde_json::from_slice(&info_json).map_err(|_| StoreError::InvalidRequest("Corrupted upload info".into()))?;
        
        let content_type = info["content_type"].as_str().map(|s| s.to_string());
        let metadata: HashMap<String, String> = serde_json::from_value(info["metadata"].clone()).unwrap_or_default();

        let obj_path = self.object_path(bucket, key);
        let meta_path = self.meta_path(bucket, key);

        if parts_list.is_empty() {
             return Err(StoreError::InvalidRequest("CompleteMultipartUpload requires at least one part".into()));
        }

        // 1. Handle Overwrite: Update stats if object already exists
        if fs::metadata(&obj_path).await.is_ok() {
            if let Ok(old_meta_json) = fs::read(&meta_path).await {
                if let Ok(old_m) = serde_json::from_slice::<DiskObjectMeta>(&old_meta_json) {
                     self.stats_bytes.fetch_sub(old_m.size, Ordering::Relaxed);
                     self.stats_objects.fetch_sub(1, Ordering::Relaxed);
                }
            }
        }

        // 2. Concatenate parts and compute MD5 streaming
        let mut target_file = fs::File::create(&obj_path).await.map_err(|e| StoreError::InvalidRequest(format!("Failed to create target file: {}", e)))?;
        let mut md5_context = md5::Context::new();
        let mut total_size = 0;
        
        let mut sorted_parts = parts_list;
        sorted_parts.sort_by_key(|p| p.0);

        for (part_num, _etag) in sorted_parts {
            let part_path = parts_dir.join(format!("part_{}", part_num));
            
            if fs::metadata(&part_path).await.is_err() {
                return Err(StoreError::InvalidRequest(format!("Part {} is missing", part_num)));
            }

            let mut part_file = fs::File::open(&part_path).await.map_err(|_| StoreError::InvalidRequest(format!("Failed to open part {}", part_num)))?;
            
            // Read in chunks to compute MD5 while writing
            let mut buffer = vec![0; 512 * 1024]; // 512KB buffer for efficiency
            while let Ok(n) = part_file.read(&mut buffer).await {
                if n == 0 { break; }
                let chunk = &buffer[..n];
                target_file.write_all(chunk).await.map_err(|e| StoreError::InvalidRequest(format!("Write failed at part {}: {}", part_num, e)))?;
                md5_context.consume(chunk);
                total_size += n;
            }
        }
        
        target_file.flush().await.map_err(|_| StoreError::InvalidRequest("Failed to flush final file".into()))?;
        drop(target_file); 
        
        let result_etag = format!("{:x}", md5_context.compute());
        let now = Utc::now();
        
        // Extract TTL from metadata or use global default
        let ttl = metadata.get("x-amz-meta-ttl-seconds")
            .or_else(|| metadata.get("ttl-seconds"))
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(self.config.default_ttl_seconds);
            
        let expires_at = now + Duration::seconds(ttl);

        let meta = DiskObjectMeta {
            content_type: content_type.unwrap_or_else(|| "application/octet-stream".to_string()),
            size: total_size,
            etag: result_etag.clone(),
            last_modified: now,
            expires_at,
            metadata,
        };

        let meta_json = serde_json::to_string(&meta).unwrap();
        fs::write(&meta_path, meta_json).await.map_err(|e| StoreError::InvalidRequest(format!("Failed to write meta: {}", e)))?;

        self.stats_bytes.fetch_add(total_size, Ordering::Relaxed);
        self.stats_objects.fetch_add(1, Ordering::Relaxed);

        // Cleanup temporary parts
        let _ = fs::remove_dir_all(&parts_dir).await;
        self.uploads.remove(upload_id);

        Ok(result_etag)
    }

    async fn abort_multipart_upload(&self, _bucket: &str, _key: &str, upload_id: &str) -> Result<(), StoreError> {
        let parts_dir = self.upload_parts_dir(upload_id);
        let _ = fs::remove_dir_all(&parts_dir).await;
        self.uploads.remove(upload_id);
        Ok(())
    }
}
