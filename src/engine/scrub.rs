//! Periodic reference-count consistency checks for snapshot extents.
//!
//! Reference counts are advisory for space accounting and scrub diagnostics:
//! the authoritative ownership maps live in `VolumeMeta.extents` and
//! `SnapshotMeta.extents`. A scrub pass compares the persisted counts with
//! counts derived from those maps and reports anomalies without changing
//! any data or metadata.

use crate::core::error::AppError;
use crate::engine::PoolEngine;
use crate::engine::pool::RefcountScrubReport;

/// Runs one reference-count scrub pass over every snapshot in the pool.
pub fn scrub_pool_refcounts(engine: &PoolEngine) -> Result<RefcountScrubReport, AppError> {
    engine.scrub_refcounts()
}
