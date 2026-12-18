//! Local storage engine.
//!
//! The engine is independent of Kubernetes and of gRPC. It provides pools,
//! thin extent allocation, checksummed block I/O and crash-safe metadata.

pub mod metadata;
pub mod pool;
pub mod scrub;

pub use pool::{
    EngineSnapshotInfo, EngineVolumeInfo, PoolEngine, PoolOptions, PoolStats, RefcountScrubReport,
    ScrubReport, VersionedRead, VersionedReadResult, VersionedWrite, VersionedWriteStats,
    WriteStats,
};
