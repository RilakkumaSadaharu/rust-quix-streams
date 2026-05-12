//! Windowed partition transaction — window-aware state operations.
//!
//! Builds on `PartitionTransaction` to provide window-scoped get/set/expire
//! with RocksDB-friendly sortable keys.
//!
//! # Key layout
//!
//! Window keys use a fixed 17-byte timestamp suffix appended to the user
//! prefix for sortable range scans:
//!
//! ```text
//! {partition}{prefix}|{start_ms: u64 BE}|{end_ms: u64 BE}  → value
//! {partition}{prefix}|__latest_ts__                         → latest timestamp
//! {partition}{prefix}|__expired__                           → last expired start
//! ```

use quix_core::error::{QuixError, Result};

use crate::transaction::PartitionTransaction;

// ─── Key encoding helpers ──────────────────────────────────────

const TIMESTAMP_BYTES: usize = 8; // u64 big-endian
const SEPARATOR: u8 = b'|';
const WINDOW_KEY_SUFFIX_LEN: usize = TIMESTAMP_BYTES + 1 + TIMESTAMP_BYTES; // 17 bytes

const LATEST_TS_KEY: &[u8] = b"__latest_ts__";
const LATEST_EXPIRED_KEY: &[u8] = b"__expired__";

/// Encode a (start_ms, end_ms) pair into a 17-byte sortable suffix.
///
/// Uses big-endian u64 for both values so RocksDB's lexicographic
/// ordering sorts by start_ms, then end_ms.
pub fn encode_window_key(start_ms: i64, end_ms: i64) -> [u8; WINDOW_KEY_SUFFIX_LEN] {
    let mut buf = [0u8; WINDOW_KEY_SUFFIX_LEN];
    buf[0..8].copy_from_slice(&(start_ms as u64).to_be_bytes());
    buf[8] = SEPARATOR;
    buf[9..17].copy_from_slice(&(end_ms as u64).to_be_bytes());
    buf
}

/// Decode a 17-byte window key suffix into (start_ms, end_ms).
pub fn decode_window_key(suffix: &[u8]) -> Result<(i64, i64)> {
    if suffix.len() != WINDOW_KEY_SUFFIX_LEN {
        return Err(QuixError::StateStore(format!(
            "Invalid window key length: {} (expected {})",
            suffix.len(),
            WINDOW_KEY_SUFFIX_LEN
        )));
    }
    let start = u64::from_be_bytes(suffix[0..8].try_into().unwrap()) as i64;
    let end = u64::from_be_bytes(suffix[9..17].try_into().unwrap()) as i64;
    Ok((start, end))
}

/// Parse a full RocksDB key into (prefix, start_ms, end_ms).
pub fn parse_window_key(full_key: &[u8]) -> Result<(&[u8], i64, i64)> {
    if full_key.len() < WINDOW_KEY_SUFFIX_LEN + 1 {
        return Err(QuixError::StateStore("Key too short for window format".into()));
    }
    let split = full_key.len() - WINDOW_KEY_SUFFIX_LEN - 1; // -1 for the separator before suffix
    let prefix = &full_key[..split];
    let suffix = &full_key[split + 1..]; // skip the separator
    let (start, end) = decode_window_key(suffix)?;
    Ok((prefix, start, end))
}

// ─── WindowedPartitionTransaction ──────────────────────────────

/// A transaction that adds window-aware operations on top of
/// `PartitionTransaction`.
///
/// All window keys are scoped to a user-provided `prefix` (typically
/// the message key) so different keys' windows are isolated.
pub struct WindowedPartitionTransaction<'a> {
    inner: &'a mut PartitionTransaction,
}

impl<'a> WindowedPartitionTransaction<'a> {
    /// Create a new windowed transaction wrapping a partition transaction.
    pub fn new(inner: &'a mut PartitionTransaction) -> Self {
        Self { inner }
    }

    /// Get the underlying partition transaction (for non-window operations).
    pub fn inner(&mut self) -> &mut PartitionTransaction {
        self.inner
    }

    // ─── Window value operations ───────────────────────────────

    /// Get the aggregated value for a window `[start_ms, end_ms)`.
    pub fn get_window(&self, prefix: &[u8], start_ms: i64, end_ms: i64) -> Result<Option<Vec<u8>>> {
        let key = self.window_key(prefix, start_ms, end_ms);
        self.inner.get(&key)
    }

    /// Set (or update) the aggregated value for a window.
    pub fn update_window(
        &mut self,
        prefix: &[u8],
        start_ms: i64,
        end_ms: i64,
        value: &[u8],
        timestamp_ms: i64,
    ) -> Result<()> {
        let key = self.window_key(prefix, start_ms, end_ms);
        self.inner.set(key, value.to_vec());

        // Update the latest timestamp for this key prefix
        let latest = self.get_latest_timestamp(prefix)?;
        let new_latest = if timestamp_ms > latest {
            timestamp_ms
        } else {
            latest
        };
        self.set_latest_timestamp(prefix, new_latest);
        Ok(())
    }

    /// Delete a window.
    pub fn delete_window(&mut self, prefix: &[u8], start_ms: i64, end_ms: i64) -> Result<()> {
        let key = self.window_key(prefix, start_ms, end_ms);
        self.inner.delete(key);
        Ok(())
    }

    // ─── Timestamp tracking ────────────────────────────────────

    /// Get the latest observed timestamp for a key prefix.
    pub fn get_latest_timestamp(&self, prefix: &[u8]) -> Result<i64> {
        let key = self.make_meta_key(prefix, LATEST_TS_KEY);
        match self.inner.get(&key)? {
            Some(v) => {
                let bytes: [u8; 8] = v
                    .try_into()
                    .map_err(|_| QuixError::StateStore("Invalid timestamp bytes".into()))?;
                Ok(i64::from_be_bytes(bytes))
            }
            None => Ok(0),
        }
    }

    fn set_latest_timestamp(&mut self, prefix: &[u8], ts: i64) {
        let key = self.make_meta_key(prefix, LATEST_TS_KEY);
        self.inner.set(key, ts.to_be_bytes().to_vec());
    }

    /// Get the last expired window start (watermark) for a key prefix.
    pub fn get_last_expired(&self, prefix: &[u8]) -> Result<i64> {
        let key = self.make_meta_key(prefix, LATEST_EXPIRED_KEY);
        match self.inner.get(&key)? {
            Some(v) => {
                let bytes: [u8; 8] = v
                    .try_into()
                    .map_err(|_| QuixError::StateStore("Invalid expired bytes".into()))?;
                Ok(i64::from_be_bytes(bytes))
            }
            None => Ok(-1),
        }
    }

    fn set_last_expired(&mut self, prefix: &[u8], start_ms: i64) {
        let key = self.make_meta_key(prefix, LATEST_EXPIRED_KEY);
        self.inner.set(key, start_ms.to_be_bytes().to_vec());
    }

    // ─── Window expiration ─────────────────────────────────────

    /// Find and return all windows with `start_ms <= max_start_time`.
    ///
    /// Windows are returned in sorted order by start time. If `delete` is
    /// true, expired windows are removed from the store after yielding.
    ///
    /// Uses a cached "last expired" marker to skip already-processed windows.
    pub fn expire_windows(
        &mut self,
        prefix: &[u8],
        max_start_time: i64,
        delete: bool,
    ) -> Result<Vec<((i64, i64), Vec<u8>)>> {
        let last_expired = self.get_last_expired(prefix)?;
        let start_from = last_expired; // scan starts AFTER this value

        // We use a prefix scan: all window keys for this prefix share the same
        // prefix, and the 17-byte suffix encodes (start, end) in sortable order.
        // So we scan for keys with start_ms in (last_expired, max_start_time].
        let window_prefix = self.window_key_prefix(prefix);
        let all = self.inner.prefix_scan(&window_prefix)?;

        let mut windows: Vec<((i64, i64), Vec<u8>)> = Vec::new();
        let mut latest_start: Option<i64> = None;

        for (key, value) in &all {
            if key.len() < window_prefix.len() + WINDOW_KEY_SUFFIX_LEN + 1 {
                continue;
            }
            let suffix = &key[key.len() - WINDOW_KEY_SUFFIX_LEN..];
            let (start, end) = decode_window_key(suffix)?;

            if start > start_from && start <= max_start_time {
                windows.push(((start, end), value.clone()));
                latest_start = Some(start);
            }
        }

        // Update the expiration watermark
        if let Some(ls) = latest_start {
            self.set_last_expired(prefix, ls);
        }

        // Delete expired windows if requested
        if delete {
            for &((start, end), _) in &windows {
                self.delete_window(prefix, start, end)?;
            }
        }

        Ok(windows)
    }

    // ─── Internal helpers ──────────────────────────────────────

    /// Build a full window key: `{partition}{prefix}|{encoded_pair}`
    fn window_key(&self, prefix: &[u8], start_ms: i64, end_ms: i64) -> Vec<u8> {
        let mut key = self.window_key_prefix(prefix);
        key.push(SEPARATOR);
        key.extend_from_slice(&encode_window_key(start_ms, end_ms));
        key
    }

    /// Build the prefix for window keys belonging to a user prefix.
    ///
    /// Format: `{partition}{user_prefix}`
    /// (The partition prefix is already handled by PartitionTransaction.)
    fn window_key_prefix(&self, prefix: &[u8]) -> Vec<u8> {
        prefix.to_vec()
    }

    /// Build a metadata key (e.g. for timestamps).
    fn make_meta_key(&self, prefix: &[u8], suffix: &[u8]) -> Vec<u8> {
        let mut key = prefix.to_vec();
        key.push(SEPARATOR);
        key.extend_from_slice(suffix);
        key
    }
}

// ─── Tests ─────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use crate::partition::StorePartition;
    use crate::rocksdb::{RocksDBOptions, RocksDBStore};
    use crate::transaction::PartitionTransaction;
    use std::sync::Arc;
    use tempfile::TempDir;

    fn open_store_with_tx() -> (TempDir, Arc<RocksDBStore>, PartitionTransaction) {
        let tmp = TempDir::new().unwrap();
        let store = Arc::new(
            RocksDBStore::open(tmp.path().join("rocksdb"), &RocksDBOptions::default()).unwrap(),
        );
        let partition = StorePartition::new(Arc::clone(&store), 0);
        let tx = partition.begin_transaction();
        (tmp, store, tx)
    }

    #[test]
    fn test_encode_decode_roundtrip() {
        let encoded = encode_window_key(1000, 2000);
        let (start, end) = decode_window_key(&encoded).unwrap();
        assert_eq!(start, 1000);
        assert_eq!(end, 2000);
    }

    #[test]
    fn test_encode_sortable() {
        // Keys should sort lexicographically by start, then end
        let k1 = encode_window_key(100, 200);
        let k2 = encode_window_key(100, 300);
        let k3 = encode_window_key(200, 300);
        assert!(k1 < k2); // same start, larger end
        assert!(k2 < k3); // larger start
    }

    #[test]
    fn test_window_set_and_get() {
        let (_tmp, _store, mut tx) = open_store_with_tx();
        let mut wtx = WindowedPartitionTransaction::new(&mut tx);

        let prefix = b"key_a";
        wtx.update_window(prefix, 1000, 2000, b"hello", 1500)
            .unwrap();

        let val = wtx.get_window(prefix, 1000, 2000).unwrap();
        assert_eq!(val, Some(b"hello".to_vec()));
    }

    #[test]
    fn test_latest_timestamp_tracking() {
        let (_tmp, _store, mut tx) = open_store_with_tx();
        let mut wtx = WindowedPartitionTransaction::new(&mut tx);

        let prefix = b"key_a";
        assert_eq!(wtx.get_latest_timestamp(prefix).unwrap(), 0);

        wtx.update_window(prefix, 0, 1000, b"a", 500).unwrap();
        assert_eq!(wtx.get_latest_timestamp(prefix).unwrap(), 500);

        wtx.update_window(prefix, 1000, 2000, b"b", 1200).unwrap();
        assert_eq!(wtx.get_latest_timestamp(prefix).unwrap(), 1200);

        // Older timestamp should NOT decrease the latest
        wtx.update_window(prefix, 500, 1500, b"c", 800).unwrap();
        assert_eq!(wtx.get_latest_timestamp(prefix).unwrap(), 1200);
    }

    #[test]
    fn test_key_isolation_by_prefix() {
        let (_tmp, _store, mut tx) = open_store_with_tx();
        let mut wtx = WindowedPartitionTransaction::new(&mut tx);

        wtx.update_window(b"key_a", 0, 1000, b"val_a", 500)
            .unwrap();
        wtx.update_window(b"key_b", 0, 1000, b"val_b", 600)
            .unwrap();

        assert_eq!(
            wtx.get_window(b"key_a", 0, 1000).unwrap(),
            Some(b"val_a".to_vec())
        );
        assert_eq!(
            wtx.get_window(b"key_b", 0, 1000).unwrap(),
            Some(b"val_b".to_vec())
        );

        // Timestamps are also isolated
        assert_eq!(wtx.get_latest_timestamp(b"key_a").unwrap(), 500);
        assert_eq!(wtx.get_latest_timestamp(b"key_b").unwrap(), 600);
    }

    #[test]
    fn test_expire_windows() {
        let (_tmp, _store, mut tx) = open_store_with_tx();
        let mut wtx = WindowedPartitionTransaction::new(&mut tx);

        // Create 3 windows
        wtx.update_window(b"k", 0, 1000, b"w0", 500).unwrap();
        wtx.update_window(b"k", 1000, 2000, b"w1", 1500).unwrap();
        wtx.update_window(b"k", 2000, 3000, b"w2", 2500).unwrap();

        // Expire windows with start <= 500 (only w0 should expire)
        let expired = wtx.expire_windows(b"k", 500, true).unwrap();
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].0, (0, 1000));
        assert_eq!(expired[0].1, b"w0");

        // w0 should be deleted
        assert!(wtx.get_window(b"k", 0, 1000).unwrap().is_none());
        // w1 and w2 should still exist
        assert!(wtx.get_window(b"k", 1000, 2000).unwrap().is_some());
        assert!(wtx.get_window(b"k", 2000, 3000).unwrap().is_some());
    }

    #[test]
    fn test_expire_windows_incremental() {
        let (_tmp, _store, mut tx) = open_store_with_tx();
        let mut wtx = WindowedPartitionTransaction::new(&mut tx);

        wtx.update_window(b"k", 0, 1000, b"w0", 500).unwrap();
        wtx.update_window(b"k", 1000, 2000, b"w1", 1500).unwrap();
        wtx.update_window(b"k", 2000, 3000, b"w2", 2500).unwrap();

        // First expire: start <= 500
        let expired = wtx.expire_windows(b"k", 500, true).unwrap();
        assert_eq!(expired.len(), 1);

        // Second expire: start <= 1500 — should skip w0 (already expired, cached)
        let expired2 = wtx.expire_windows(b"k", 1500, true).unwrap();
        assert_eq!(expired2.len(), 1);
        assert_eq!(expired2[0].0, (1000, 2000));
    }

    #[test]
    fn test_delete_window() {
        let (_tmp, _store, mut tx) = open_store_with_tx();
        let mut wtx = WindowedPartitionTransaction::new(&mut tx);

        wtx.update_window(b"k", 0, 1000, b"x", 500).unwrap();
        assert!(wtx.get_window(b"k", 0, 1000).unwrap().is_some());

        wtx.delete_window(b"k", 0, 1000).unwrap();
        assert!(wtx.get_window(b"k", 0, 1000).unwrap().is_none());
    }
}
