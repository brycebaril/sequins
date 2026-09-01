//! Shared storage helpers for CLI commands

use anyhow::{Context, Result};
use sequins_storage::config::ColdTierConfig;
use sequins_storage::{Storage, StorageConfig};
use std::sync::Arc;

/// Open a local `Storage` instance rooted at `target`.
///
/// `target` must be a filesystem path (not an `http://` / `https://` URL).
/// Bare paths and Windows paths are normalized into a `file://` URI with
/// forward slashes so the storage stack can round-trip them.
pub async fn open_local_storage(target: &str) -> Result<Arc<Storage>> {
    let uri = crate::query_adapter::normalize_local_uri(target)?;
    let config = StorageConfig {
        cold_tier: ColdTierConfig {
            uri,
            ..Default::default()
        },
        ..Default::default()
    };
    let storage = Storage::new(config)
        .await
        .context("Failed to open database")?;
    Ok(Arc::new(storage))
}
