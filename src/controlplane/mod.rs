//! Control plane: node registry, placement, volume lifecycle and recovery.

pub mod api;
pub mod cluster;
pub mod convert;
pub mod metrics;
pub mod scheduler;
pub mod server;
pub mod state;

pub use api::{ControlApi, GrpcControlClient};
pub use cluster::{ControlPlane, ControlPlaneConfig, ReconcileReport};
pub use metrics::MetricStore;
pub use scheduler::{PlacementEngine, PlacementRequest};
pub use server::{ControlPlaneService, serve_controlplane};
pub use state::{ClusterState, SnapshotGroup, SnapshotGroupEntry, SnapshotInfo, StateStore};
