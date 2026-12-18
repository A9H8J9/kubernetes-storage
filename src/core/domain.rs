//! Core domain model.
//!
//! These types are independent of Kubernetes, gRPC and Linux discovery. They
//! are the vocabulary used by the control plane, node agent, storage engine
//! and replication layer.

use serde::{Deserialize, Serialize};

use crate::core::health::Condition;
use crate::core::ids::{NodeId, ReplicaId, VolumeId};

pub const MIB: u64 = 1024 * 1024;
pub const GIB: u64 = 1024 * 1024 * 1024;

// ---------------------------------------------------------------------------
// Node
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeStatus {
    Ready,
    NotReady,
    Offline,
}

impl NodeStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Ready => "Ready",
            Self::NotReady => "NotReady",
            Self::Offline => "Offline",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageNode {
    pub id: NodeId,
    pub address: String,
    pub status: NodeStatus,
    pub capacity_bytes: u64,
    pub used_bytes: u64,
    pub device_count: u32,
    pub last_heartbeat_ms: i64,
    pub registered_at_ms: i64,
    pub agent_version: String,
    /// Failure domain identity. Empty means unknown and is treated as the node
    /// id by the placement engine.
    #[serde(default)]
    pub host: String,
    #[serde(default)]
    pub rack: String,
    #[serde(default)]
    pub availability_zone: String,
}

impl StorageNode {
    pub fn available_bytes(&self) -> u64 {
        self.capacity_bytes.saturating_sub(self.used_bytes)
    }

    pub fn host_key(&self) -> &str {
        if self.host.is_empty() {
            self.id.as_str()
        } else {
            self.host.as_str()
        }
    }

    pub fn rack_key(&self) -> &str {
        if self.rack.is_empty() {
            self.id.as_str()
        } else {
            self.rack.as_str()
        }
    }

    pub fn availability_zone_key(&self) -> &str {
        if self.availability_zone.is_empty() {
            self.id.as_str()
        } else {
            self.availability_zone.as_str()
        }
    }
}

// ---------------------------------------------------------------------------
// Storage pool
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PoolStatus {
    Ready,
    Degraded,
    Unavailable,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoragePool {
    pub id: String,
    pub node_id: NodeId,
    /// Local directory that backs the pool. Never a raw block device: the
    /// engine manages files inside a pool directory and never formats disks.
    pub path: String,
    pub capacity_bytes: u64,
    pub used_bytes: u64,
    pub extent_size_bytes: u64,
    pub status: PoolStatus,
    pub condition: Condition,
}

impl StoragePool {
    pub fn available_bytes(&self) -> u64 {
        self.capacity_bytes.saturating_sub(self.used_bytes)
    }
}

// ---------------------------------------------------------------------------
// Volume
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccessMode {
    SingleNodeWriter,
    SingleNodeReaderOnly,
    SingleNodeWriterPod,
    MultiNodeReaderOnly,
    MultiNodeSingleWriter,
    MultiNodeMultiWriter,
}

impl AccessMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::SingleNodeWriter => "SINGLE_NODE_WRITER",
            Self::SingleNodeReaderOnly => "SINGLE_NODE_READER_ONLY",
            Self::SingleNodeWriterPod => "SINGLE_NODE_SINGLE_WRITER",
            Self::MultiNodeReaderOnly => "MULTI_NODE_READER_ONLY",
            Self::MultiNodeSingleWriter => "MULTI_NODE_SINGLE_WRITER",
            Self::MultiNodeMultiWriter => "MULTI_NODE_MULTI_WRITER",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "SINGLE_NODE_WRITER" => Some(Self::SingleNodeWriter),
            "SINGLE_NODE_READER_ONLY" => Some(Self::SingleNodeReaderOnly),
            "SINGLE_NODE_SINGLE_WRITER" => Some(Self::SingleNodeWriterPod),
            "MULTI_NODE_READER_ONLY" => Some(Self::MultiNodeReaderOnly),
            "MULTI_NODE_SINGLE_WRITER" => Some(Self::MultiNodeSingleWriter),
            "MULTI_NODE_MULTI_WRITER" => Some(Self::MultiNodeMultiWriter),
            _ => None,
        }
    }

    /// True when more than one node may have the volume attached for writing.
    pub fn allows_multi_node_writer(&self) -> bool {
        matches!(self, Self::MultiNodeMultiWriter)
    }

    pub fn allows_multi_node_reader(&self) -> bool {
        matches!(
            self,
            Self::MultiNodeReaderOnly | Self::MultiNodeSingleWriter | Self::MultiNodeMultiWriter
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VolumeSpec {
    pub size_bytes: u64,
    pub replication_factor: u32,
    pub storage_class: String,
    pub access_mode: AccessMode,
    pub filesystem_type: String,
    #[serde(default)]
    pub allowed_nodes: Vec<NodeId>,
}

impl Default for VolumeSpec {
    fn default() -> Self {
        Self {
            size_bytes: 0,
            replication_factor: 1,
            storage_class: "standard".to_string(),
            access_mode: AccessMode::SingleNodeWriter,
            filesystem_type: "ext4".to_string(),
            allowed_nodes: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VolumeStatus {
    Pending,
    Available,
    Attached,
    Degraded,
    Failed,
    Deleting,
}

impl VolumeStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pending => "Pending",
            Self::Available => "Available",
            Self::Attached => "Attached",
            Self::Degraded => "Degraded",
            Self::Failed => "Failed",
            Self::Deleting => "Deleting",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplicaStatus {
    Creating,
    Healthy,
    Degraded,
    Failed,
    Offline,
    Deleting,
}

impl ReplicaStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Creating => "Creating",
            Self::Healthy => "Healthy",
            Self::Degraded => "Degraded",
            Self::Failed => "Failed",
            Self::Offline => "Offline",
            Self::Deleting => "Deleting",
        }
    }

    pub fn parse(value: &str) -> Self {
        match value {
            "Creating" => Self::Creating,
            "Healthy" => Self::Healthy,
            "Degraded" => Self::Degraded,
            "Failed" => Self::Failed,
            "Offline" => Self::Offline,
            "Deleting" => Self::Deleting,
            _ => Self::Failed,
        }
    }

    pub fn is_available(&self) -> bool {
        matches!(self, Self::Healthy | Self::Degraded)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Replica {
    pub id: ReplicaId,
    pub node_id: NodeId,
    pub status: ReplicaStatus,
    pub size_bytes: u64,
    pub used_bytes: u64,
    /// Fencing epoch at which this replica last accepted a write. A replica
    /// rejects writes with an epoch lower than this value.
    pub epoch: u64,
    #[serde(default)]
    pub error: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Volume {
    pub id: VolumeId,
    pub name: String,
    pub spec: VolumeSpec,
    pub status: VolumeStatus,
    pub replicas: Vec<Replica>,
    /// Monotonically increasing fencing epoch assigned by the control plane.
    pub epoch: u64,
    pub created_at_ms: i64,
    pub attached_node: Option<NodeId>,
    pub condition: Condition,
    #[serde(default)]
    pub error: String,
}

impl Volume {
    /// Number of replicas that hold a current copy of the data.
    pub fn healthy_replicas(&self) -> usize {
        self.replicas
            .iter()
            .filter(|replica| replica.status.is_available())
            .count()
    }

    pub fn quorum(&self) -> usize {
        (self.spec.replication_factor as usize) / 2 + 1
    }

    /// Recompute the derived status from replica health.
    pub fn refresh_status(&mut self) {
        if matches!(self.status, VolumeStatus::Deleting) {
            return;
        }
        let healthy = self.healthy_replicas();
        let target = self.spec.replication_factor as usize;
        if self.replicas.is_empty() {
            self.status = VolumeStatus::Pending;
            self.condition = Condition {
                state: crate::core::health::HealthState::Degraded,
                reason: "NoReplicas".to_string(),
                message: "no replicas placed yet".to_string(),
                last_transition_ms: crate::core::health::now_ms(),
            };
        } else if healthy >= target {
            self.status = if self.attached_node.is_some() {
                VolumeStatus::Attached
            } else {
                VolumeStatus::Available
            };
            self.condition = Condition::healthy("Healthy");
            self.error.clear();
        } else if healthy >= self.quorum() {
            self.status = VolumeStatus::Degraded;
            self.condition = Condition::new(
                crate::core::health::HealthState::Degraded,
                "DegradedReplicas",
                format!("{healthy}/{target} replicas healthy"),
            );
        } else {
            self.status = VolumeStatus::Failed;
            self.condition = Condition::failed(
                "InsufficientReplicas",
                format!(
                    "{healthy}/{target} replicas healthy, quorum is {}",
                    self.quorum()
                ),
            );
        }
    }
}

// ---------------------------------------------------------------------------
// Data-path route
// ---------------------------------------------------------------------------

/// Metadata needed to open a replicated volume from a node-local consumer
/// such as the NBD server. It deliberately contains no transport objects so it
/// can be returned by the control plane and converted to a gRPC message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeRouteInfo {
    pub volume_id: VolumeId,
    pub epoch: u64,
    pub size_bytes: u64,
    pub replication_factor: u32,
    pub replicas: Vec<VolumeRouteReplicaInfo>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeRouteReplicaInfo {
    pub node_id: NodeId,
    pub replica_id: ReplicaId,
    /// Agent gRPC endpoint as registered by the node.
    pub endpoint: String,
}

// ---------------------------------------------------------------------------
// Spec validation
// ---------------------------------------------------------------------------

pub const MIN_VOLUME_SIZE: u64 = MIB;
pub const MAX_REPLICATION_FACTOR: u32 = 5;

pub fn validate_volume_spec(spec: &VolumeSpec) -> Result<(), crate::core::error::AppError> {
    use crate::core::error::AppError;

    if spec.size_bytes < MIN_VOLUME_SIZE {
        return Err(AppError::InvalidArgument(format!(
            "volume size {} is below minimum {} bytes",
            spec.size_bytes, MIN_VOLUME_SIZE
        )));
    }
    if !spec.size_bytes.is_multiple_of(MIB) {
        return Err(AppError::InvalidArgument(
            "volume size must be a multiple of 1 MiB".to_string(),
        ));
    }
    if spec.replication_factor == 0 || spec.replication_factor > MAX_REPLICATION_FACTOR {
        return Err(AppError::InvalidArgument(format!(
            "replication factor must be between 1 and {MAX_REPLICATION_FACTOR}"
        )));
    }
    if spec.filesystem_type.is_empty() || spec.filesystem_type.len() > 32 {
        return Err(AppError::InvalidArgument(
            "invalid filesystem type".to_string(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::ids::ReplicaId;

    fn replica(id: &str, status: ReplicaStatus) -> Replica {
        Replica {
            id: ReplicaId::new(id).unwrap(),
            node_id: NodeId::new("worker-1").unwrap(),
            status,
            size_bytes: 64 * MIB,
            used_bytes: 0,
            epoch: 1,
            error: String::new(),
        }
    }

    fn volume(rf: u32, statuses: &[ReplicaStatus]) -> Volume {
        Volume {
            id: VolumeId::new("vol-1").unwrap(),
            name: "test".to_string(),
            spec: VolumeSpec {
                size_bytes: 64 * MIB,
                replication_factor: rf,
                ..Default::default()
            },
            status: VolumeStatus::Pending,
            replicas: statuses
                .iter()
                .enumerate()
                .map(|(i, s)| replica(&format!("rep-{i}"), *s))
                .collect(),
            epoch: 1,
            created_at_ms: 1,
            attached_node: None,
            condition: Condition::healthy("init"),
            error: String::new(),
        }
    }

    #[test]
    fn volume_is_available_when_all_replicas_healthy() {
        let mut v = volume(3, &[ReplicaStatus::Healthy; 3]);
        v.refresh_status();
        assert_eq!(v.status, VolumeStatus::Available);
    }

    #[test]
    fn volume_is_degraded_between_quorum_and_target() {
        let mut v = volume(
            3,
            &[
                ReplicaStatus::Healthy,
                ReplicaStatus::Healthy,
                ReplicaStatus::Failed,
            ],
        );
        v.refresh_status();
        assert_eq!(v.status, VolumeStatus::Degraded);
        assert_eq!(v.condition.reason, "DegradedReplicas");
    }

    #[test]
    fn volume_fails_below_quorum() {
        let mut v = volume(
            3,
            &[
                ReplicaStatus::Healthy,
                ReplicaStatus::Failed,
                ReplicaStatus::Failed,
            ],
        );
        v.refresh_status();
        assert_eq!(v.status, VolumeStatus::Failed);
        assert_eq!(v.quorum(), 2);
    }

    #[test]
    fn volume_without_replicas_is_pending() {
        let mut v = volume(1, &[]);
        v.refresh_status();
        assert_eq!(v.status, VolumeStatus::Pending);
    }

    #[test]
    fn spec_validation_rejects_bad_sizes_and_factors() {
        let mut spec = VolumeSpec {
            size_bytes: 64 * MIB,
            ..Default::default()
        };
        assert!(validate_volume_spec(&spec).is_ok());

        spec.size_bytes = 512;
        assert!(validate_volume_spec(&spec).is_err());

        spec.size_bytes = 64 * MIB + 1;
        assert!(validate_volume_spec(&spec).is_err());

        spec.size_bytes = 64 * MIB;
        spec.replication_factor = 0;
        assert!(validate_volume_spec(&spec).is_err());

        spec.replication_factor = 9;
        assert!(validate_volume_spec(&spec).is_err());
    }

    #[test]
    fn access_mode_parsing_is_strict() {
        assert_eq!(
            AccessMode::parse("SINGLE_NODE_WRITER"),
            Some(AccessMode::SingleNodeWriter)
        );
        assert_eq!(AccessMode::parse("BOGUS"), None);
        assert!(!AccessMode::SingleNodeWriter.allows_multi_node_reader());
    }
}
