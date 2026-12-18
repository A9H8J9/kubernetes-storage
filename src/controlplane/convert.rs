//! Conversions between domain types and protocol messages.

use crate::controlplane::state::{SnapshotGroup, SnapshotInfo};
use crate::core::domain::{AccessMode, VolumeRouteInfo, VolumeSpec};
use crate::core::error::AppError;
use crate::core::ids::NodeId;
use crate::proto::ksp::{
    CreateVolumeRequest, NodeSummary, ReplicaDescriptor, SnapshotGroup as ProtoSnapshotGroup,
    SnapshotGroupEntry as ProtoSnapshotGroupEntry, SnapshotInfo as ProtoSnapshotInfo,
    VolumeDescriptor, VolumeRoute, VolumeRouteReplica,
};

pub fn spec_from_request(request: &CreateVolumeRequest) -> Result<VolumeSpec, AppError> {
    let access_mode = if request.access_mode.is_empty() {
        AccessMode::SingleNodeWriter
    } else {
        AccessMode::parse(&request.access_mode).ok_or_else(|| {
            AppError::InvalidArgument(format!("unsupported access mode {}", request.access_mode))
        })?
    };
    let allowed_nodes = request
        .allowed_nodes
        .iter()
        .map(|name| NodeId::new(name.clone()))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(VolumeSpec {
        size_bytes: request.size_bytes,
        replication_factor: request.replication_factor,
        storage_class: if request.storage_class.is_empty() {
            "standard".to_string()
        } else {
            request.storage_class.clone()
        },
        access_mode,
        filesystem_type: if request.filesystem_type.is_empty() {
            "ext4".to_string()
        } else {
            request.filesystem_type.clone()
        },
        allowed_nodes,
    })
}

pub fn volume_to_proto(volume: &crate::core::domain::Volume) -> VolumeDescriptor {
    VolumeDescriptor {
        id: volume.id.to_string(),
        name: volume.name.clone(),
        size_bytes: volume.spec.size_bytes,
        replication_factor: volume.spec.replication_factor,
        storage_class: volume.spec.storage_class.clone(),
        access_mode: volume.spec.access_mode.as_str().to_string(),
        filesystem_type: volume.spec.filesystem_type.clone(),
        status: volume.status.as_str().to_string(),
        condition: volume.condition.reason.clone(),
        replicas: volume
            .replicas
            .iter()
            .map(|replica| ReplicaDescriptor {
                volume_id: volume.id.to_string(),
                replica_id: replica.id.to_string(),
                node_name: replica.node_id.to_string(),
                size_bytes: replica.size_bytes,
                epoch: replica.epoch,
                status: replica.status.as_str().to_string(),
                error: replica.error.clone(),
                pool_path: String::new(),
            })
            .collect(),
        epoch: volume.epoch,
        created_at_ms: volume.created_at_ms,
        attached_node: volume
            .attached_node
            .as_ref()
            .map(|node| node.to_string())
            .unwrap_or_default(),
        error: volume.error.clone(),
        allowed_nodes: volume
            .spec
            .allowed_nodes
            .iter()
            .map(ToString::to_string)
            .collect(),
    }
}

pub fn snapshot_to_proto(snapshot: &SnapshotInfo) -> ProtoSnapshotInfo {
    ProtoSnapshotInfo {
        snapshot_id: snapshot.snapshot_id.clone(),
        volume_id: snapshot.volume_id.clone(),
        name: snapshot.name.clone(),
        created_at_ms: snapshot.created_at_ms,
        size_bytes: snapshot.size_bytes,
        committed_seq: snapshot.committed_seq,
        epoch: snapshot.epoch,
        group_id: snapshot.group_id.clone().unwrap_or_default(),
    }
}

pub fn snapshot_group_to_proto(group: &SnapshotGroup) -> ProtoSnapshotGroup {
    ProtoSnapshotGroup {
        group_id: group.group_id.clone(),
        name: group.name.clone(),
        created_at_ms: group.created_at_ms,
        committed_seq: group.committed_seq,
        snapshots: group
            .snapshots
            .iter()
            .map(|entry| ProtoSnapshotGroupEntry {
                volume_id: entry.volume_id.clone(),
                snapshot_id: entry.snapshot_id.clone(),
            })
            .collect(),
    }
}

pub fn node_to_summary(node: &crate::core::domain::StorageNode) -> NodeSummary {
    NodeSummary {
        name: node.id.to_string(),
        address: node.address.clone(),
        status: node.status.as_str().to_string(),
        capacity_bytes: node.capacity_bytes,
        used_bytes: node.used_bytes,
        device_count: node.device_count,
        host: node.host.clone(),
        rack: node.rack.clone(),
        availability_zone: node.availability_zone.clone(),
    }
}

/// Converts route metadata to the wire representation. Transport clients are
/// built by the consumer from each replica's registered endpoint.
pub fn route_to_proto(route: &VolumeRouteInfo) -> VolumeRoute {
    VolumeRoute {
        volume_id: route.volume_id.to_string(),
        epoch: route.epoch,
        size_bytes: route.size_bytes,
        replication_factor: route.replication_factor,
        replicas: route
            .replicas
            .iter()
            .map(|replica| VolumeRouteReplica {
                node_id: replica.node_id.to_string(),
                replica_id: replica.replica_id.to_string(),
                endpoint: replica.endpoint.clone(),
            })
            .collect(),
    }
}
