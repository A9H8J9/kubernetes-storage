//! Kubernetes operator: CRD mirrors, finalizers and reconciliation.

pub mod crds;
pub mod reconciler;

pub use crds::{
    AUTOPILOT_FINALIZER, AUTOPILOT_GROUP, AUTOPILOT_VERSION, FINALIZER, StorageVolumeSpec,
    VolumeGroupSnapshotSpec, VolumeSnapshotSpec, autopilot_rule_resource, storage_cluster_resource,
    storage_node_resource, storage_pool_resource, storage_volume_resource,
    volume_group_snapshot_resource, volume_snapshot_resource,
};
pub use reconciler::{Operator, Reconciler, VolumeReconcileResult};
