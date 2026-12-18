//! Durable control-plane cluster state.
//!
//! State is a single JSON document with a checksummed header, written with
//! temp-file + fsync + rename. It is the source of truth for nodes, volumes,
//! replicas and epochs. Kubernetes CRDs mirror this state for observability
//! and GitOps, but the controller's own durable file remains authoritative so
//! a controller restart never loses fencing epochs.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::core::domain::{StorageNode, Volume};
use crate::core::error::AppError;
use crate::engine::metadata::{crc32, sync_dir};
use crate::replication::lease::VolumeLease;

pub const STATE_MAGIC: &[u8; 4] = b"KSTS";
pub const STATE_VERSION: u32 = 1;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ClusterState {
    pub nodes: BTreeMap<String, StorageNode>,
    pub volumes: BTreeMap<String, Volume>,
    /// Monotonic counter for fencing epochs. Never reused after restart.
    pub next_epoch: u64,
    pub updated_at_ms: i64,
    /// Active and recently expired per-volume leases. Expiry is checked at
    /// read time; expired entries may remain here until the next operation.
    #[serde(default)]
    pub leases: BTreeMap<String, VolumeLease>,
    /// Snapshots, keyed by snapshot id.
    #[serde(default)]
    pub snapshots: BTreeMap<String, SnapshotInfo>,
    /// Group snapshots, keyed by group id.
    #[serde(default)]
    pub snapshot_groups: BTreeMap<String, SnapshotGroup>,
    /// Clone volume id -> source snapshot id, used for idempotency checks.
    #[serde(default)]
    pub clone_sources: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotInfo {
    pub snapshot_id: String,
    pub volume_id: String,
    #[serde(default)]
    pub name: String,
    pub created_at_ms: i64,
    pub size_bytes: u64,
    pub committed_seq: u64,
    #[serde(default)]
    pub epoch: u64,
    #[serde(default)]
    pub group_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotGroupEntry {
    pub volume_id: String,
    pub snapshot_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotGroup {
    pub group_id: String,
    #[serde(default)]
    pub name: String,
    pub created_at_ms: i64,
    pub committed_seq: u64,
    #[serde(default)]
    pub snapshots: Vec<SnapshotGroupEntry>,
}

impl ClusterState {
    pub fn new() -> Self {
        Self {
            next_epoch: 1,
            updated_at_ms: crate::core::health::now_ms(),
            ..Default::default()
        }
    }

    /// Allocates the next fencing epoch. Epochs are strictly increasing.
    pub fn allocate_epoch(&mut self) -> u64 {
        let epoch = self.next_epoch;
        self.next_epoch = self.next_epoch.saturating_add(1);
        epoch.max(1)
    }

    pub fn find_volume_by_name(&self, name: &str) -> Option<&Volume> {
        self.volumes.values().find(|volume| volume.name == name)
    }

    pub fn total_capacity_bytes(&self) -> u64 {
        self.nodes.values().map(|node| node.capacity_bytes).sum()
    }

    pub fn total_used_bytes(&self) -> u64 {
        self.nodes.values().map(|node| node.used_bytes).sum()
    }
}

#[derive(Debug, Clone)]
pub struct StateStore {
    path: PathBuf,
}

impl StateStore {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn load(&self) -> Result<Option<ClusterState>, AppError> {
        let mut file = match File::open(&self.path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => {
                return Err(AppError::Engine(format!(
                    "failed to open control plane state {}: {error}",
                    self.path.display()
                )));
            }
        };
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)
            .map_err(|error| AppError::Engine(format!("failed to read control state: {error}")))?;
        if bytes.len() < 16 || &bytes[0..4] != STATE_MAGIC {
            return Err(AppError::Engine(
                "control plane state has invalid magic or is truncated".into(),
            ));
        }
        let version = u32::from_le_bytes(bytes[4..8].try_into().unwrap());
        if version != STATE_VERSION {
            return Err(AppError::Engine(format!(
                "unsupported control plane state version {version}"
            )));
        }
        let length = u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize;
        let expected_crc = u32::from_le_bytes(bytes[12..16].try_into().unwrap());
        if bytes.len() < 16 + length {
            return Err(AppError::Engine(
                "control plane state payload is truncated".into(),
            ));
        }
        let payload = &bytes[16..16 + length];
        if crc32(payload) != expected_crc {
            return Err(AppError::Engine(
                "control plane state checksum mismatch".into(),
            ));
        }
        let state: ClusterState = serde_json::from_slice(payload)
            .map_err(|error| AppError::Engine(format!("invalid control state: {error}")))?;
        Ok(Some(state))
    }

    pub fn save(&self, state: &ClusterState) -> Result<(), AppError> {
        if let Some(parent) = self.path.parent() {
            fs::create_dir_all(parent).map_err(|error| {
                AppError::Engine(format!("cannot create state directory: {error}"))
            })?;
        }
        let payload = serde_json::to_vec(state).map_err(|error| {
            AppError::Engine(format!("cannot serialize control state: {error}"))
        })?;
        let mut bytes = Vec::with_capacity(payload.len() + 16);
        bytes.extend_from_slice(STATE_MAGIC);
        bytes.extend_from_slice(&STATE_VERSION.to_le_bytes());
        bytes.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&crc32(&payload).to_le_bytes());
        bytes.extend_from_slice(&payload);

        let tmp = self.path.with_extension("tmp");
        {
            let mut file = File::create(&tmp).map_err(|error| {
                AppError::Engine(format!("cannot create state temp file: {error}"))
            })?;
            file.write_all(&bytes)
                .and_then(|_| file.sync_all())
                .map_err(|error| {
                    AppError::Engine(format!("cannot write state temp file: {error}"))
                })?;
        }
        fs::rename(&tmp, &self.path)
            .map_err(|error| AppError::Engine(format!("cannot install state file: {error}")))?;
        if let Some(parent) = self.path.parent() {
            sync_dir(parent)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::domain::{ReplicaStatus, VolumeSpec, VolumeStatus};
    use crate::core::health::Condition;
    use crate::core::ids::{NodeId, VolumeId};

    #[test]
    fn state_round_trips() {
        let dir = tempfile::tempdir().unwrap();
        let store = StateStore::new(dir.path().join("state.bin"));
        assert!(store.load().unwrap().is_none());

        let mut state = ClusterState::new();
        state.nodes.insert(
            "worker-1".into(),
            StorageNode {
                id: NodeId::new("worker-1").unwrap(),
                address: "127.0.0.1:7001".into(),
                status: crate::core::domain::NodeStatus::Ready,
                capacity_bytes: 1024,
                used_bytes: 0,
                device_count: 1,
                last_heartbeat_ms: 1,
                registered_at_ms: 1,
                agent_version: "0.1.0".into(),
                host: String::new(),
                rack: String::new(),
                availability_zone: String::new(),
            },
        );
        state.volumes.insert(
            "vol-1".into(),
            Volume {
                id: VolumeId::new("vol-1").unwrap(),
                name: "data".into(),
                spec: VolumeSpec::default(),
                status: VolumeStatus::Pending,
                replicas: Vec::new(),
                epoch: 1,
                created_at_ms: 1,
                attached_node: None,
                condition: Condition::healthy("init"),
                error: String::new(),
            },
        );
        let epoch = state.allocate_epoch();
        assert_eq!(epoch, 1);
        store.save(&state).unwrap();

        let loaded = store.load().unwrap().unwrap();
        assert_eq!(loaded.nodes.len(), 1);
        assert_eq!(loaded.volumes.len(), 1);
        assert_eq!(loaded.next_epoch, 2);
        let _ = ReplicaStatus::Healthy;
    }

    #[test]
    fn corrupt_state_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let store = StateStore::new(dir.path().join("state.bin"));
        let state = ClusterState::new();
        store.save(&state).unwrap();

        let mut bytes = fs::read(store.path()).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xff;
        fs::write(store.path(), bytes).unwrap();
        let error = store.load().unwrap_err();
        assert!(error.to_string().contains("checksum mismatch"));
    }

    #[test]
    fn truncation_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let store = StateStore::new(dir.path().join("state.bin"));
        store.save(&ClusterState::new()).unwrap();
        let bytes = fs::read(store.path()).unwrap();
        fs::write(store.path(), &bytes[..bytes.len() - 5]).unwrap();
        assert!(store.load().is_err());
    }

    #[test]
    fn epoch_counter_is_monotonic() {
        let mut state = ClusterState::new();
        let a = state.allocate_epoch();
        let b = state.allocate_epoch();
        assert!(b > a);
    }
}
