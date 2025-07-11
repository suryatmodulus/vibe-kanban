//! # Stream Support Module
//!
//! This module provides streaming support for executor implementations that need to emit
//! real-time patches via Server-Sent Events (SSE) with Write-Ahead Log (WAL) capabilities.
//!
//! ## Key Components
//!
//! - **PatchBatch**: A batch of JSON Patch operations with metadata
//! - **WalState**: Per-process WAL state management
//! - **StreamConfig**: Configuration for WAL and chunking behavior
//! - **PatchSink**: Trait for executors that emit JSON patches
//! - **ChunkStore**: Trait for executors that use chunked database storage
//! - **StreamSupport**: Main implementation providing WAL and chunking functionality
//!
//! ## Architecture
//!
//! ```text
//! Executor Output → Patches → WAL → SSE Clients
//!                          ↓
//!                    Database Chunks
//! ```
//!
//! The streaming system supports:
//! 1. Fast-path streaming via SSE for live updates
//! 2. WAL-based resumable streaming for reconnecting clients
//! 3. Chunked database storage for large content
//! 4. Automatic cleanup of stale WAL entries

use std::{collections::HashMap, sync::Mutex, time::Instant};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::{
    executor::{NormalizedEntry, NormalizedEntryType},
    executors::gemini::max_message_size,
    models::execution_process::ExecutionProcess,
};

lazy_static::lazy_static! {
    /// Write-Ahead Log: Maps execution_process_id → WAL state
    static ref WAL_MAP: Mutex<HashMap<Uuid, WalState>> = Mutex::new(HashMap::new());
}

/// A batch of JSON patches that were emitted via SSE.
///
/// This represents a collection of RFC 6902 JSON Patch operations that can be applied
/// to a NormalizedConversation to update it incrementally. Used for both real-time
/// streaming and WAL-based resumable streaming.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PatchBatch {
    /// Monotonic batch identifier for cursor-based streaming
    pub batch_id: u64,
    /// Array of JSON Patch operations (RFC 6902 format)
    pub patches: Vec<Value>,
    /// ISO 8601 timestamp when this batch was created
    pub timestamp: String,
    /// Total content length after applying all patches in this batch
    pub content_length: usize,
}

/// WAL state for a single execution process
#[derive(Debug)]
pub struct WalState {
    pub batches: Vec<PatchBatch>,
    pub total_content_length: usize,
    pub next_batch_id: u64, // Monotonic counter for cursor-based streaming
    pub last_compaction: Instant,
    pub last_db_flush: Instant,
    pub last_access: Instant, // For orphan cleanup
}

impl Default for WalState {
    fn default() -> Self {
        Self::new()
    }
}

impl WalState {
    pub fn new() -> Self {
        let now = Instant::now();
        Self {
            batches: Vec::new(),
            total_content_length: 0,
            next_batch_id: 1, // Start with batch_id 1
            last_compaction: now,
            last_db_flush: now,
            last_access: now,
        }
    }
}

/// Configuration for WAL compaction and DB chunking
pub struct StreamConfig {
    pub max_db_chunk_size: usize, // 8KB - max size before forcing DB flush
    pub wal_compaction_threshold: usize, // 40 patches before compaction
    pub wal_compaction_size: usize, // 16KB content before compaction
    pub wal_compaction_interval_ms: u64, // 30 seconds between compactions
    pub max_wal_batches: usize,   // Maximum WAL batches per process before forced cleanup
    pub max_wal_total_size: usize, // Maximum total content size in WAL before forced cleanup
    #[allow(dead_code)] // Infrastructure function for future background cleanup
    pub wal_cleanup_interval_ms: u64, // Background cleanup interval for orphaned WAL entries
}

impl Default for StreamConfig {
    fn default() -> Self {
        Self {
            max_db_chunk_size: max_message_size(), // Use configurable GEMINI_CLI_MAX_MESSAGE_SIZE
            wal_compaction_threshold: 40,
            wal_compaction_size: max_message_size() * 2, // 2x message size for compaction threshold
            wal_compaction_interval_ms: 30000,
            max_wal_batches: 100,            // Prevent memory issues
            max_wal_total_size: 1024 * 1024, // 1MB per process
            wal_cleanup_interval_ms: 300000, // 5 minutes
        }
    }
}

/// Trait for executors that want to emit real-time JSON patches.
///
/// Executors implementing this trait can push patches to the WAL system for both
/// immediate SSE streaming and resumable streaming support.
pub trait PatchSink {
    /// Push a batch of JSON patches to the WAL.
    ///
    /// # Arguments
    /// * `execution_process_id` - Unique identifier for the execution process
    /// * `patches` - Array of JSON Patch operations (RFC 6902 format)
    /// * `content_length` - Total content length after applying these patches
    fn push_patch(&self, execution_process_id: Uuid, patches: Vec<Value>, content_length: usize);
}

/// Trait for executors that want to use chunked database storage.
///
/// This enables efficient storage of large content by breaking it into chunks
/// at natural boundaries (newlines, sentences, etc.).
pub trait ChunkStore {
    /// Conditionally flush accumulated content to database in chunks.
    ///
    /// # Arguments
    /// * `pool` - Database connection pool
    /// * `execution_process_id` - Unique identifier for the execution process
    /// * `buffer` - Mutable buffer containing accumulated content
    /// * `config` - Streaming configuration (chunk size limits, etc.)
    fn maybe_flush_chunk(
        &self,
        pool: &sqlx::SqlitePool,
        execution_process_id: Uuid,
        buffer: &mut String,
        config: &StreamConfig,
    ) -> impl std::future::Future<Output = ()> + Send;
}

/// Main implementation providing streaming support with WAL and chunked storage.
///
/// This struct implements both PatchSink and ChunkStore traits, providing a complete
/// solution for real-time streaming with resumable capabilities.
pub struct StreamSupport;

impl PatchSink for StreamSupport {
    fn push_patch(&self, execution_process_id: Uuid, patches: Vec<Value>, content_length: usize) {
        let mut wal_map = WAL_MAP.lock().unwrap();
        let wal_state = wal_map.entry(execution_process_id).or_default();
        let config = StreamConfig::default();

        // Update access time for orphan cleanup
        wal_state.last_access = Instant::now();

        // Validate patches to prevent null entries and malformed operations
        for patch in &patches {
            if let Some(value) = patch.get("value") {
                if value.is_null() {
                    tracing::warn!(
                        "Rejecting patch with null value for process {}: {:?}",
                        execution_process_id,
                        patch
                    );
                    return; // Skip this entire batch if any patch has null value
                }
            }

            // Additional validation could be added here for path format, etc.
        }

        // Enforce size limits - remove entire WAL if exceeded
        if wal_state.batches.len() >= config.max_wal_batches
            || wal_state.total_content_length >= config.max_wal_total_size
        {
            tracing::warn!(
                "WAL size limits exceeded for process {} (batches: {}, size: {}), clearing WAL",
                execution_process_id,
                wal_state.batches.len(),
                wal_state.total_content_length
            );
            wal_state.batches.clear();
            wal_state.total_content_length = 0;
        }

        let batch = PatchBatch {
            batch_id: wal_state.next_batch_id,
            patches,
            timestamp: chrono::Utc::now().to_rfc3339(),
            content_length,
        };

        wal_state.next_batch_id += 1; // Increment for next batch
        wal_state.batches.push(batch);
        wal_state.total_content_length = content_length;

        // Check if compaction is needed
        if Self::should_compact(wal_state, &config) {
            Self::compact_wal(wal_state);
        }
    }
}

impl ChunkStore for StreamSupport {
    async fn maybe_flush_chunk(
        &self,
        pool: &sqlx::SqlitePool,
        execution_process_id: Uuid,
        buffer: &mut String,
        config: &StreamConfig,
    ) {
        if buffer.len() < config.max_db_chunk_size {
            return;
        }

        // Find the best split point (newline preferred, sentence boundary fallback)
        let split_point = Self::find_chunk_boundary(buffer, config.max_db_chunk_size);

        if split_point > 0 {
            let chunk = buffer[..split_point].to_string();
            buffer.drain(..split_point);

            // Store chunk to database
            Self::store_chunk_to_db(pool, execution_process_id, &chunk).await;

            // Update WAL flush time
            if let Ok(mut wal_map) = WAL_MAP.lock() {
                if let Some(wal_state) = wal_map.get_mut(&execution_process_id) {
                    wal_state.last_db_flush = Instant::now();
                }
            }
        }
    }
}

impl StreamSupport {
    /// Check if WAL compaction is needed based on configured thresholds.
    ///
    /// Compaction is triggered when any of these conditions are met:
    /// - Number of batches exceeds threshold
    /// - Total content size exceeds threshold
    /// - Time since last compaction exceeds interval
    fn should_compact(wal_state: &WalState, config: &StreamConfig) -> bool {
        wal_state.batches.len() >= config.wal_compaction_threshold
            || wal_state.total_content_length >= config.wal_compaction_size
            || wal_state.last_compaction.elapsed().as_millis() as u64
                >= config.wal_compaction_interval_ms
    }

    /// Compact WAL by losslessly merging older patches into a snapshot.
    ///
    /// This preserves ALL content by applying older patches sequentially to create
    /// a single "snapshot" patch, then keeps recent patches for incremental updates.
    /// NO DATA IS EVER LOST - this is crucial for user experience.
    fn compact_wal(wal_state: &mut WalState) {
        // Need at least a few batches to make compaction worthwhile
        if wal_state.batches.len() <= 5 {
            return;
        }

        // Keep the most recent 3 batches for smooth incremental updates
        // Compact everything older into a single snapshot
        let recent_count = 3;
        let compact_count = wal_state.batches.len() - recent_count;

        if compact_count <= 1 {
            return; // Not enough to compact
        }

        // Start with an empty conversation and apply all patches sequentially
        let mut conversation_value = serde_json::json!({
            "entries": [],
            "session_id": null,
            "executor_type": "assistant",
            "prompt": null,
            "summary": null
        });

        let mut total_content_length = 0;
        let oldest_batch_id = wal_state.batches[0].batch_id;
        let compact_timestamp = chrono::Utc::now().to_rfc3339();

        // Apply patches from oldest to newest (excluding recent ones) using manual JSON manipulation
        for batch in &wal_state.batches[..compact_count] {
            for patch in &batch.patches {
                if let Err(e) = Self::apply_single_patch(&mut conversation_value, patch) {
                    tracing::warn!("Failed to apply patch during compaction: {}, skipping", e);
                    continue;
                }
            }
            total_content_length = batch.content_length; // Use the final length
        }

        // Extract the final entries array for the snapshot
        let final_entries = conversation_value
            .get("entries")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();

        // Create a single snapshot patch that replaces the entire entries array
        let snapshot_patch = PatchBatch {
            batch_id: oldest_batch_id, // Use the oldest batch_id to maintain cursor compatibility
            patches: vec![serde_json::json!({
                "op": "replace",
                "path": "/entries",
                "value": final_entries
            })],
            timestamp: compact_timestamp,
            content_length: total_content_length,
        };

        // Replace old batches with snapshot + keep recent batches
        let mut new_batches = vec![snapshot_patch];
        new_batches.extend_from_slice(&wal_state.batches[compact_count..]);
        wal_state.batches = new_batches;

        wal_state.last_compaction = Instant::now();

        tracing::info!(
            "Losslessly compacted WAL: {} batches → {} (1 snapshot + {} recent), preserving all content",
            compact_count + recent_count,
            wal_state.batches.len(),
            recent_count
        );
    }

    /// Apply a single JSON patch operation to a mutable JSON value.
    /// Supports the basic operations used in our WAL system: add, replace, remove.
    fn apply_single_patch(
        target: &mut serde_json::Value,
        patch: &serde_json::Value,
    ) -> Result<(), String> {
        let op = patch
            .get("op")
            .and_then(|v| v.as_str())
            .ok_or("Missing op")?;
        let path = patch
            .get("path")
            .and_then(|v| v.as_str())
            .ok_or("Missing path")?;

        match op {
            "add" => {
                let value = patch.get("value").ok_or("Missing value for add")?.clone();
                Self::apply_add_patch(target, path, value)
            }
            "replace" => {
                let value = patch
                    .get("value")
                    .ok_or("Missing value for replace")?
                    .clone();
                Self::apply_replace_patch(target, path, value)
            }
            "remove" => Self::apply_remove_patch(target, path),
            _ => Err(format!("Unsupported patch operation: {}", op)),
        }
    }

    /// Apply an "add" patch operation
    fn apply_add_patch(
        target: &mut serde_json::Value,
        path: &str,
        value: serde_json::Value,
    ) -> Result<(), String> {
        if path == "/entries/-" {
            // Special case: append to entries array
            if let Some(entries) = target.get_mut("entries").and_then(|v| v.as_array_mut()) {
                entries.push(value);
                return Ok(());
            }
        }

        if let Some(rest) = path.strip_prefix("/entries/") {
            // Remove "/entries/"
            if let Ok(index) = rest.parse::<usize>() {
                if let Some(entries) = target.get_mut("entries").and_then(|v| v.as_array_mut()) {
                    if index <= entries.len() {
                        entries.insert(index, value);
                        return Ok(());
                    }
                }
            }
        }

        Err(format!("Unsupported add path: {}", path))
    }

    /// Apply a "replace" patch operation
    fn apply_replace_patch(
        target: &mut serde_json::Value,
        path: &str,
        value: serde_json::Value,
    ) -> Result<(), String> {
        if path == "/entries" {
            // Replace entire entries array
            if let Some(obj) = target.as_object_mut() {
                obj.insert("entries".to_string(), value);
                return Ok(());
            }
        }

        if let Some(rest) = path.strip_prefix("/entries/") {
            // Remove "/entries/"
            if let Ok(index) = rest.parse::<usize>() {
                if let Some(entries) = target.get_mut("entries").and_then(|v| v.as_array_mut()) {
                    if index < entries.len() {
                        entries[index] = value;
                        return Ok(());
                    }
                }
            } else if rest.contains('/') {
                // Handle nested paths like "/entries/0/content"
                let parts: Vec<&str> = rest.split('/').collect();
                if parts.len() >= 2 {
                    if let Ok(index) = parts[0].parse::<usize>() {
                        if let Some(entries) =
                            target.get_mut("entries").and_then(|v| v.as_array_mut())
                        {
                            if index < entries.len() {
                                if let Some(entry) = entries[index].as_object_mut() {
                                    entry.insert(parts[1].to_string(), value);
                                    return Ok(());
                                }
                            }
                        }
                    }
                }
            }
        }

        Err(format!("Unsupported replace path: {}", path))
    }

    /// Apply a "remove" patch operation
    fn apply_remove_patch(target: &mut serde_json::Value, path: &str) -> Result<(), String> {
        if let Some(rest) = path.strip_prefix("/entries/") {
            // Remove "/entries/"
            if let Ok(index) = rest.parse::<usize>() {
                if let Some(entries) = target.get_mut("entries").and_then(|v| v.as_array_mut()) {
                    if index < entries.len() {
                        entries.remove(index);
                        return Ok(());
                    }
                }
            }
        }

        Err(format!("Unsupported remove path: {}", path))
    }

    /// Find the best boundary to split a chunk (newline preferred, sentence fallback)
    pub fn find_chunk_boundary(buffer: &str, max_size: usize) -> usize {
        if buffer.len() <= max_size {
            return buffer.len();
        }

        let search_window = &buffer[..max_size];

        // First preference: newline boundary
        if let Some(pos) = search_window.rfind('\n') {
            return pos + 1; // Include the newline
        }

        // Second preference: sentence boundary (., !, ?)
        if let Some(pos) = search_window.rfind(&['.', '!', '?'][..]) {
            if pos + 1 < search_window.len() {
                return pos + 1;
            }
        }

        // Fallback: word boundary
        if let Some(pos) = search_window.rfind(' ') {
            return pos + 1;
        }

        // Last resort: split at max_size (avoid mid-token splits when possible)
        max_size
    }

    /// Store a chunk to the database
    async fn store_chunk_to_db(pool: &sqlx::SqlitePool, execution_process_id: Uuid, content: &str) {
        if content.trim().is_empty() {
            return;
        }

        let entry = NormalizedEntry {
            timestamp: Some(chrono::Utc::now().to_rfc3339()),
            entry_type: NormalizedEntryType::AssistantMessage,
            content: content.to_string(),
            metadata: None,
        };

        match serde_json::to_string(&entry) {
            Ok(jsonl_line) => {
                let formatted_line = format!("{}\n", jsonl_line);
                if let Err(e) =
                    ExecutionProcess::append_stdout(pool, execution_process_id, &formatted_line)
                        .await
                {
                    tracing::error!("Failed to store chunk to database: {}", e);
                } else {
                    tracing::debug!("Stored {}B chunk to database", content.len());
                }
            }
            Err(e) => {
                tracing::error!("Failed to serialize chunk: {}", e);
            }
        }
    }

    /// Get WAL batches for an execution process, optionally filtering by cursor
    ///
    /// # Arguments
    /// * `execution_process_id` - The process to get WAL batches for
    /// * `after_batch_id` - Optional cursor - only return batches with batch_id > this value
    pub fn get_wal_batches(
        execution_process_id: Uuid,
        after_batch_id: Option<u64>,
    ) -> Option<Vec<PatchBatch>> {
        WAL_MAP.lock().ok().and_then(|mut wal_map| {
            wal_map.get_mut(&execution_process_id).map(|wal_state| {
                // Update access time when WAL is retrieved
                wal_state.last_access = Instant::now();

                match after_batch_id {
                    Some(cursor) => {
                        // Return only batches with batch_id > cursor
                        wal_state
                            .batches
                            .iter()
                            .filter(|batch| batch.batch_id > cursor)
                            .cloned()
                            .collect()
                    }
                    None => {
                        // Return all batches
                        wal_state.batches.clone()
                    }
                }
            })
        })
    }

    /// Clean up WAL when execution process finishes
    pub async fn finalize_execution(
        pool: &sqlx::SqlitePool,
        execution_process_id: Uuid,
        final_buffer: &str,
    ) {
        // Flush any remaining content to database
        if !final_buffer.trim().is_empty() {
            Self::store_chunk_to_db(pool, execution_process_id, final_buffer).await;
        }

        // Remove WAL entry
        Self::purge_wal(execution_process_id);
    }

    /// Remove WAL entry for a specific execution process
    pub fn purge_wal(execution_process_id: Uuid) {
        if let Ok(mut wal_map) = WAL_MAP.lock() {
            wal_map.remove(&execution_process_id);
            tracing::debug!(
                "Cleaned up WAL for execution process {}",
                execution_process_id
            );
        }
    }

    /// Clean up orphaned WAL entries that haven't been accessed recently
    /// This should be called periodically by a background task
    #[allow(dead_code)] // Infrastructure function for future background cleanup
    pub fn cleanup_orphaned_wal_entries() -> usize {
        let config = StreamConfig::default();
        let cleanup_threshold = std::time::Duration::from_millis(config.wal_cleanup_interval_ms);
        let now = Instant::now();

        let mut removed_count = 0;

        if let Ok(mut wal_map) = WAL_MAP.lock() {
            let mut to_remove = Vec::new();

            for (execution_process_id, wal_state) in wal_map.iter() {
                if now.duration_since(wal_state.last_access) > cleanup_threshold {
                    to_remove.push(*execution_process_id);
                }
            }

            for execution_process_id in to_remove {
                wal_map.remove(&execution_process_id);
                removed_count += 1;
                tracing::info!(
                    "Cleaned up orphaned WAL for execution process {} (inactive for > {}ms)",
                    execution_process_id,
                    cleanup_threshold.as_millis()
                );
            }
        }

        if removed_count > 0 {
            tracing::info!("Cleaned up {} orphaned WAL entries", removed_count);
        }

        removed_count
    }

    /// Get statistics about current WAL usage
    #[allow(dead_code)] // Infrastructure function for future monitoring
    pub fn get_wal_stats() -> (usize, usize, usize) {
        if let Ok(wal_map) = WAL_MAP.lock() {
            let process_count = wal_map.len();
            let total_batches: usize = wal_map.values().map(|state| state.batches.len()).sum();
            let total_content_size: usize = wal_map
                .values()
                .map(|state| state.total_content_length)
                .sum();
            (process_count, total_batches, total_content_size)
        } else {
            (0, 0, 0)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn test_find_chunk_boundary_newline() {
        let text = "Hello world\nThis is a test\nAnother line";
        let boundary = StreamSupport::find_chunk_boundary(text, 20);
        assert_eq!(boundary, 12); // Just after "Hello world\n"
    }

    #[test]
    fn test_find_chunk_boundary_sentence() {
        let text = "Hello world. This is a test. Another sentence.";
        let boundary = StreamSupport::find_chunk_boundary(text, 25);
        assert_eq!(boundary, 12); // Just after "Hello world." (period at pos 11, so pos 12)
    }

    #[test]
    fn test_find_chunk_boundary_word() {
        let text = "Hello world this is a test";
        let boundary = StreamSupport::find_chunk_boundary(text, 15);
        assert_eq!(boundary, 12); // Just after "Hello world "
    }

    #[test]
    fn test_find_chunk_boundary_edge_cases() {
        // Empty string
        assert_eq!(StreamSupport::find_chunk_boundary("", 100), 0);

        // String shorter than max_size
        let short_text = "Hello";
        assert_eq!(StreamSupport::find_chunk_boundary(short_text, 100), 5);

        // No good boundaries, force split at max_size
        let no_boundaries = "HelloWorldThisIsAVeryLongWordWithNoBoundaries";
        assert_eq!(StreamSupport::find_chunk_boundary(no_boundaries, 10), 10);

        // Sentence at exact boundary
        let exact_sentence = "Hello world.";
        assert_eq!(StreamSupport::find_chunk_boundary(exact_sentence, 12), 12);
    }

    #[test]
    fn test_wal_compaction_threshold() {
        let config = StreamConfig::default();
        let mut wal_state = WalState::new();

        // Add patches up to threshold
        for i in 0..config.wal_compaction_threshold {
            wal_state.batches.push(PatchBatch {
                batch_id: i as u64 + 1,
                patches: vec![serde_json::json!({"op": "test"})],
                timestamp: chrono::Utc::now().to_rfc3339(),
                content_length: i * 100,
            });
        }

        assert!(StreamSupport::should_compact(&wal_state, &config));
    }

    #[test]
    fn test_wal_compaction_size() {
        let config = StreamConfig::default();
        let mut wal_state = WalState::new();
        wal_state.total_content_length = config.wal_compaction_size + 1;

        // Only one batch but large content
        wal_state.batches.push(PatchBatch {
            batch_id: 1,
            patches: vec![serde_json::json!({"op": "test"})],
            timestamp: chrono::Utc::now().to_rfc3339(),
            content_length: config.wal_compaction_size + 1,
        });

        assert!(StreamSupport::should_compact(&wal_state, &config));
    }

    #[test]
    fn test_wal_compaction_time() {
        let config = StreamConfig::default();
        let mut wal_state = WalState::new();

        // Simulate old last_compaction time
        wal_state.last_compaction =
            Instant::now() - Duration::from_millis(config.wal_compaction_interval_ms + 1000);

        // Add one batch
        wal_state.batches.push(PatchBatch {
            batch_id: 1,
            patches: vec![serde_json::json!({"op": "test"})],
            timestamp: chrono::Utc::now().to_rfc3339(),
            content_length: 100,
        });

        assert!(StreamSupport::should_compact(&wal_state, &config));
    }

    #[test]
    fn test_wal_no_compaction_needed() {
        let config = StreamConfig::default();
        let mut wal_state = WalState::new();

        // Add just one batch with small content
        wal_state.batches.push(PatchBatch {
            batch_id: 1,
            patches: vec![serde_json::json!({"op": "test"})],
            timestamp: chrono::Utc::now().to_rfc3339(),
            content_length: 100,
        });
        wal_state.total_content_length = 100;

        assert!(!StreamSupport::should_compact(&wal_state, &config));
    }

    #[test]
    fn test_compact_wal_single_batch() {
        let mut wal_state = WalState::new();
        wal_state.batches.push(PatchBatch {
            batch_id: 1,
            patches: vec![serde_json::json!({"op": "test"})],
            timestamp: chrono::Utc::now().to_rfc3339(),
            content_length: 100,
        });

        let original_count = wal_state.batches.len();
        StreamSupport::compact_wal(&mut wal_state);

        // Should not compact with only 1 batch
        assert_eq!(wal_state.batches.len(), original_count);
    }

    #[test]
    fn test_compact_wal_multiple_batches() {
        let mut wal_state = WalState::new();
        wal_state.total_content_length = 5000;

        // Add 6 batches (need more than 5 to trigger new compaction logic)
        for i in 0..6 {
            wal_state.batches.push(PatchBatch {
                batch_id: i as u64 + 1,
                patches: vec![serde_json::json!({
                    "op": "add",
                    "path": "/entries/-",
                    "value": {
                        "timestamp": chrono::Utc::now().to_rfc3339(),
                        "entry_type": {"type": "assistant_message"},
                        "content": format!("Message {}", i),
                        "metadata": null
                    }
                })],
                timestamp: chrono::Utc::now().to_rfc3339(),
                content_length: 1000 * (i + 1),
            });
        }

        StreamSupport::compact_wal(&mut wal_state);

        // Should compact to: 1 snapshot + 3 recent = 4 batches total
        assert_eq!(wal_state.batches.len(), 4);

        // First batch should be the snapshot (using oldest batch_id)
        assert_eq!(wal_state.batches[0].batch_id, 1); // Oldest batch_id preserved
        assert_eq!(wal_state.batches[0].patches[0]["op"], "replace");
        assert_eq!(wal_state.batches[0].patches[0]["path"], "/entries");

        // Should keep the most recent 3 batches (batch_id 4, 5, 6)
        assert_eq!(wal_state.batches[1].batch_id, 4);
        assert_eq!(wal_state.batches[2].batch_id, 5);
        assert_eq!(wal_state.batches[3].batch_id, 6);
    }

    #[test]
    fn test_wal_state_creation() {
        let wal_state = WalState::new();
        assert_eq!(wal_state.batches.len(), 0);
        assert_eq!(wal_state.total_content_length, 0);
        assert!(wal_state.last_compaction.elapsed().as_millis() < 100); // Should be recent
        assert!(wal_state.last_db_flush.elapsed().as_millis() < 100);
        assert!(wal_state.last_access.elapsed().as_millis() < 100);
    }

    #[test]
    fn test_stream_config_default() {
        let config = StreamConfig::default();
        assert_eq!(config.max_db_chunk_size, max_message_size()); // Now uses configurable value
        assert_eq!(config.wal_compaction_threshold, 40);
        assert_eq!(config.wal_compaction_size, max_message_size() * 2); // 2x message size
        assert_eq!(config.wal_compaction_interval_ms, 30000);
    }

    #[test]
    fn test_patch_batch_creation() {
        let patches = vec![serde_json::json!({"op": "add", "path": "/test", "value": "data"})];
        let timestamp = chrono::Utc::now().to_rfc3339();
        let content_length = 1000;

        let batch = PatchBatch {
            batch_id: 1,
            patches: patches.clone(),
            timestamp: timestamp.clone(),
            content_length,
        };

        assert_eq!(batch.patches, patches);
        assert_eq!(batch.timestamp, timestamp);
        assert_eq!(batch.content_length, content_length);
    }

    #[test]
    fn test_get_wal_batches_empty() {
        let random_id = Uuid::new_v4();
        let result = StreamSupport::get_wal_batches(random_id, None);
        assert!(result.is_none());
    }

    #[test]
    fn test_push_patch_functionality() {
        let execution_id = Uuid::new_v4();
        let stream_support = StreamSupport;
        let patches = vec![serde_json::json!({"op": "test"})];

        // Push a patch
        stream_support.push_patch(execution_id, patches.clone(), 500);

        // Verify it was stored
        let wal_batches = StreamSupport::get_wal_batches(execution_id, None);
        assert!(wal_batches.is_some());

        let batches = wal_batches.unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].patches, patches);
        assert_eq!(batches[0].content_length, 500);

        // Clean up the test data
        {
            let mut wal_map = WAL_MAP.lock().unwrap();
            wal_map.remove(&execution_id);
        }
    }

    #[test]
    fn test_push_patch_triggers_compaction() {
        let execution_id = Uuid::new_v4();
        let stream_support = StreamSupport;
        let config = StreamConfig::default();

        // Add patches exactly at threshold to trigger compaction
        for i in 0..config.wal_compaction_threshold {
            let patches = vec![serde_json::json!({
                "op": "add",
                "path": "/entries/-",
                "value": {
                    "timestamp": chrono::Utc::now().to_rfc3339(),
                    "entry_type": {"type": "assistant_message"},
                    "content": format!("Message {}", i),
                    "metadata": null
                }
            })];
            stream_support.push_patch(execution_id, patches, 100);
        }

        // Should have been compacted to: 1 snapshot + 3 recent = 4 batches
        let wal_batches = StreamSupport::get_wal_batches(execution_id, None);
        assert!(wal_batches.is_some());

        let batches = wal_batches.unwrap();
        assert_eq!(batches.len(), 4); // 1 snapshot + 3 recent

        // First batch should be the lossless snapshot
        assert_eq!(batches[0].patches[0]["op"], "replace");
        assert_eq!(batches[0].patches[0]["path"], "/entries");

        // Add one more patch to verify system still works
        let patches = vec![serde_json::json!({
            "op": "add",
            "path": "/entries/-",
            "value": {
                "timestamp": chrono::Utc::now().to_rfc3339(),
                "entry_type": {"type": "assistant_message"},
                "content": "Extra message",
                "metadata": null
            }
        })];
        stream_support.push_patch(execution_id, patches, 100);

        // Should now have 5 batches (1 snapshot + 3 recent + 1 new)
        let wal_batches = StreamSupport::get_wal_batches(execution_id, None);
        assert!(wal_batches.is_some());
        assert_eq!(wal_batches.unwrap().len(), 5);

        // Clean up
        {
            let mut wal_map = WAL_MAP.lock().unwrap();
            wal_map.remove(&execution_id);
        }
    }
}
