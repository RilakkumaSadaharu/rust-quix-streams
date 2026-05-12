//! RocksDB wrapper — embedded key-value store for local state.
//!
//! Wraps `rocksdb::DB` with a simplified API tailored for streaming state:
//! prefix scans, range deletes, and explicit flush.

use quix_core::error::{QuixError, Result};
use rocksdb::{BlockBasedOptions, DBCompactionStyle, Options, DB};
use std::path::Path;
use std::sync::Arc;
use tracing::{debug, info};

// ─── RocksDBOptions ─────────────────────────────────────────────

/// Configuration for opening a RocksDB store.
#[derive(Debug, Clone)]
pub struct RocksDBOptions {
    /// Create DB directory if it doesn't exist.
    pub create_if_missing: bool,
    /// Max number of open files (-1 = unlimited).
    pub max_open_files: i32,
    /// Write buffer size in bytes (per memtable).
    pub write_buffer_size: usize,
    /// Max number of write buffers (memtables).
    pub max_write_buffer_number: i32,
    /// Min write buffers to merge before flushing.
    pub min_write_buffer_number_to_merge: i32,
    /// Compaction style.
    pub compaction_style: CompactionStyle,
    /// Background threads for flush + compaction.
    pub max_background_jobs: i32,
    /// Enable bloom filter for point lookups.
    pub enable_bloom_filter: bool,
    /// If true, optimise for point lookups (vs scans).
    pub optimize_for_point_lookup: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactionStyle {
    Level,
    Universal,
}

impl Default for RocksDBOptions {
    fn default() -> Self {
        Self {
            create_if_missing: true,
            max_open_files: 5000,
            write_buffer_size: 64 * 1024 * 1024, // 64 MB
            max_write_buffer_number: 4,
            min_write_buffer_number_to_merge: 2,
            compaction_style: CompactionStyle::Level,
            max_background_jobs: 4,
            enable_bloom_filter: true,
            optimize_for_point_lookup: false,
        }
    }
}

impl RocksDBOptions {
    /// Tuned for heavy writes (streaming ingest).
    pub fn write_optimized() -> Self {
        Self {
            write_buffer_size: 128 * 1024 * 1024, // 128 MB
            max_write_buffer_number: 6,
            compaction_style: CompactionStyle::Universal,
            ..Default::default()
        }
    }

    /// Convert to rocksdb Options.
    fn to_rocksdb_options(&self) -> Options {
        let mut opts = Options::default();
        opts.create_if_missing(self.create_if_missing);
        opts.set_max_open_files(self.max_open_files);
        opts.set_write_buffer_size(self.write_buffer_size);
        opts.set_max_write_buffer_number(self.max_write_buffer_number);
        opts.set_min_write_buffer_number_to_merge(self.min_write_buffer_number_to_merge);
        opts.set_max_background_jobs(self.max_background_jobs);
        opts.set_compression_type(rocksdb::DBCompressionType::Lz4);

        match self.compaction_style {
            CompactionStyle::Level => {
                opts.set_compaction_style(DBCompactionStyle::Level);
            }
            CompactionStyle::Universal => {
                opts.set_compaction_style(DBCompactionStyle::Universal);
            }
        }

        if self.enable_bloom_filter {
            let mut block_opts = BlockBasedOptions::default();
            block_opts.set_bloom_filter(10.0, false);
            opts.set_block_based_table_factory(&block_opts);
        }

        if self.optimize_for_point_lookup {
            opts.optimize_for_point_lookup(64 * 1024 * 1024); // 64 MB block cache
        }

        opts
    }
}

// ─── RocksDBStore ───────────────────────────────────────────────

/// An embedded RocksDB key-value store.
///
/// Thread-safe (wrapping `Arc<DB>`). For streaming state, each partition
/// typically has its own column family or key prefix; this store operates
/// on a single column family (the default).
pub struct RocksDBStore {
    db: Arc<DB>,
    path: std::path::PathBuf,
}

impl RocksDBStore {
    /// Open a RocksDB instance at `path` with the given options.
    pub fn open<P: AsRef<Path>>(path: P, options: &RocksDBOptions) -> Result<Self> {
        let path = path.as_ref().to_path_buf();

        // Ensure parent directory exists
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| QuixError::StateStore(format!("Cannot create dir: {}", e)))?;
        }

        let rocks_opts = options.to_rocksdb_options();
        let db = DB::open(&rocks_opts, &path)
            .map_err(|e| QuixError::StateStore(format!("Failed to open RocksDB: {}", e)))?;

        info!("RocksDB opened at {} (write_buffer: {} MB)", path.display(), options.write_buffer_size / 1024 / 1024);

        Ok(Self {
            db: Arc::new(db),
            path,
        })
    }

    /// Path to the database directory.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Get a value by key.
    ///
    /// Returns `Ok(None)` if the key doesn't exist.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.db
            .get(key)
            .map_err(|e| QuixError::StateStore(format!("RocksDB get error: {}", e)))
    }

    /// Insert or update a key-value pair.
    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.db
            .put(key, value)
            .map_err(|e| QuixError::StateStore(format!("RocksDB put error: {}", e)))
    }

    /// Delete a key. No-op if the key doesn't exist.
    pub fn delete(&self, key: &[u8]) -> Result<()> {
        self.db
            .delete(key)
            .map_err(|e| QuixError::StateStore(format!("RocksDB delete error: {}", e)))
    }

    /// Check if a key exists.
    pub fn exists(&self, key: &[u8]) -> Result<bool> {
        match self.get(key) {
            Ok(Some(_)) => Ok(true),
            Ok(None) => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Write a batch of operations atomically.
    pub fn write_batch(&self, puts: &[(Vec<u8>, Vec<u8>)], deletes: &[Vec<u8>]) -> Result<()> {
        let mut batch = rocksdb::WriteBatch::default();
        for (key, value) in puts {
            batch.put(key, value);
        }
        for key in deletes {
            batch.delete(key);
        }
        self.db
            .write(batch)
            .map_err(|e| QuixError::StateStore(format!("RocksDB write_batch error: {}", e)))
    }

    /// Scan all keys with a given prefix.
    ///
    /// Returns a `Vec<(key, value)>` of matching entries.
    /// For large scans, consider using an iterator directly.
    pub fn prefix_scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut results = Vec::new();
        let iter = self.db.prefix_iterator(prefix);
        for item in iter {
            let (key, value) = item
                .map_err(|e| QuixError::StateStore(format!("RocksDB iterator error: {}", e)))?;
            // Verify the key still has our prefix (prefix_iterator may overshoot on some versions)
            if key.starts_with(prefix) {
                results.push((key.to_vec(), value.to_vec()));
            }
        }
        Ok(results)
    }

    /// Delete all keys in the range [start, end).
    ///
    /// Uses RocksDB's native range deletion if available; otherwise falls
    /// back to an iterator scan.
    pub fn delete_range(&self, start: &[u8], end: &[u8]) -> Result<()> {
        // Collect keys to delete via prefix/range scan
        let iter = self.db.iterator(rocksdb::IteratorMode::From(start, rocksdb::Direction::Forward));
        let mut keys_to_delete: Vec<Vec<u8>> = Vec::new();
        for item in iter {
            let (key, _) = item
                .map_err(|e| QuixError::StateStore(format!("RocksDB iterator error: {}", e)))?;
            if key.as_ref() >= end {
                break;
            }
            keys_to_delete.push(key.to_vec());
        }

        if !keys_to_delete.is_empty() {
            let mut batch = rocksdb::WriteBatch::default();
            for key in &keys_to_delete {
                batch.delete(key);
            }
            self.db
                .write(batch)
                .map_err(|e| QuixError::StateStore(format!("RocksDB delete_range error: {}", e)))?;
            debug!("Deleted {} keys in range", keys_to_delete.len());
        }

        Ok(())
    }

    /// Flush all pending writes (memtable → SST).
    ///
    /// This is expensive; use sparingly (e.g. before a checkpoint).
    pub fn flush(&self) -> Result<()> {
        self.db
            .flush()
            .map_err(|e| QuixError::StateStore(format!("RocksDB flush error: {}", e)))
    }

    /// Flush and wait for compaction to finish (stronger guarantee).
    pub fn flush_and_compact(&self) -> Result<()> {
        self.flush()?;
        self.db
            .compact_range(None::<&[u8]>, None::<&[u8]>);
        Ok(())
    }

    /// Close the database.
    ///
    /// After calling this, further operations will fail.
    pub fn close(self) -> Result<()> {
        // Dropping the Arc<DB> will close when all references are gone.
        drop(self.db);
        debug!("RocksDB closed: {}", self.path.display());
        Ok(())
    }

    /// Approximate number of keys in the database.
    pub fn estimated_key_count(&self) -> u64 {
        self.db
            .property_int_value("rocksdb.estimate-num-keys")
            .unwrap_or(Some(0))
            .unwrap_or(0)
    }

    /// Approximate size of the database on disk (bytes).
    pub fn estimated_size(&self) -> u64 {
        self.db
            .property_int_value("rocksdb.live-sst-files-size")
            .unwrap_or(Some(0))
            .unwrap_or(0)
    }

    // ─── Internal ──────────────────────────────────────────────

    /// Get a reference to the underlying DB (for advanced usage).
    pub fn inner(&self) -> &Arc<DB> {
        &self.db
    }
}

// ─── Tests ─────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn open_test_db() -> (TempDir, RocksDBStore) {
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("test.rocksdb");
        let store = RocksDBStore::open(&path, &RocksDBOptions::default()).unwrap();
        (tmp, store)
    }

    #[test]
    fn test_put_get() {
        let (_tmp, store) = open_test_db();
        store.put(b"hello", b"world").unwrap();
        let val = store.get(b"hello").unwrap();
        assert_eq!(val, Some(b"world".to_vec()));
    }

    #[test]
    fn test_get_missing() {
        let (_tmp, store) = open_test_db();
        let val = store.get(b"nonexistent").unwrap();
        assert_eq!(val, None);
    }

    #[test]
    fn test_delete() {
        let (_tmp, store) = open_test_db();
        store.put(b"temp", b"data").unwrap();
        assert!(store.exists(b"temp").unwrap());
        store.delete(b"temp").unwrap();
        assert!(!store.exists(b"temp").unwrap());
    }

    #[test]
    fn test_exists() {
        let (_tmp, store) = open_test_db();
        assert!(!store.exists(b"xyz").unwrap());
        store.put(b"xyz", b"1").unwrap();
        assert!(store.exists(b"xyz").unwrap());
    }

    #[test]
    fn test_write_batch() {
        let (_tmp, store) = open_test_db();
        store
            .write_batch(
                &[
                    (b"k1".to_vec(), b"v1".to_vec()),
                    (b"k2".to_vec(), b"v2".to_vec()),
                ],
                &[],
            )
            .unwrap();
        assert_eq!(store.get(b"k1").unwrap(), Some(b"v1".to_vec()));
        assert_eq!(store.get(b"k2").unwrap(), Some(b"v2".to_vec()));
    }

    #[test]
    fn test_write_batch_with_deletes() {
        let (_tmp, store) = open_test_db();
        store.put(b"keep", b"yes").unwrap();
        store.put(b"gone", b"bye").unwrap();
        store
            .write_batch(
                &[(b"new".to_vec(), b"val".to_vec())],
                &[b"gone".to_vec()],
            )
            .unwrap();
        assert!(store.exists(b"keep").unwrap());
        assert!(!store.exists(b"gone").unwrap());
        assert_eq!(store.get(b"new").unwrap(), Some(b"val".to_vec()));
    }

    #[test]
    fn test_prefix_scan() {
        let (_tmp, store) = open_test_db();
        store.put(b"a:1", b"alpha").unwrap();
        store.put(b"a:2", b"beta").unwrap();
        store.put(b"b:1", b"gamma").unwrap();
        store.put(b"a:3", b"delta").unwrap();

        let results = store.prefix_scan(b"a:").unwrap();
        assert_eq!(results.len(), 3);
        // Results should be in sorted order
        assert_eq!(results[0].0, b"a:1");
        assert_eq!(results[1].0, b"a:2");
        assert_eq!(results[2].0, b"a:3");
    }

    #[test]
    fn test_prefix_scan_empty() {
        let (_tmp, store) = open_test_db();
        let results = store.prefix_scan(b"none:").unwrap();
        assert!(results.is_empty());
    }

    #[test]
    fn test_delete_range() {
        let (_tmp, store) = open_test_db();
        for i in 0..10u8 {
            store.put(&[i], &[i]).unwrap();
        }
        // Delete keys 0..5 (exclusive)
        store.delete_range(&[0u8], &[5u8]).unwrap();

        assert!(!store.exists(&[0u8]).unwrap());
        assert!(!store.exists(&[4u8]).unwrap());
        assert!(store.exists(&[5u8]).unwrap());
        assert!(store.exists(&[9u8]).unwrap());
    }

    #[test]
    fn test_estimated_key_count() {
        let (_tmp, store) = open_test_db();
        for i in 0..100u32 {
            store.put(&i.to_le_bytes(), &i.to_le_bytes()).unwrap();
        }
        store.flush().unwrap();
        let count = store.estimated_key_count();
        assert!(count >= 100);
    }

    #[test]
    fn test_default_options() {
        let opts = RocksDBOptions::default();
        assert_eq!(opts.write_buffer_size, 64 * 1024 * 1024);
        assert!(opts.create_if_missing);
    }

    #[test]
    fn test_write_optimized_options() {
        let opts = RocksDBOptions::write_optimized();
        assert_eq!(opts.write_buffer_size, 128 * 1024 * 1024);
        assert_eq!(opts.compaction_style, CompactionStyle::Universal);
    }
}
