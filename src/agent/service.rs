//! Node agent service: local storage operations and discovery reporting.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use tonic::{Request, Response, Status};

use crate::agent::auth::{Authorizer, Operation};
use crate::core::config::AppConfig;
use crate::core::error::AppError;
use crate::core::ids::validate_path_component;
use crate::engine::{PoolEngine, VersionedRead, VersionedWrite};
use crate::observability::http::names;
use crate::observability::{Metrics, audit_event};
use crate::proto::ksp::node_agent_server::NodeAgent;
use crate::proto::ksp::{
    AgentDeleteSnapshotRequest, AgentDeleteSnapshotResponse, AgentHealthRequest,
    AgentHealthResponse, CloneReplicaRequest, CommitSnapshotRequest, CreateReplicaRequest,
    DeleteReplicaRequest, DeleteReplicaResponse, DeviceInfo, Empty, ExpandReplicaRequest,
    GetNodeMetricsRequest, GetNodeMetricsResponse, ListReplicasRequest, ListReplicasResponse,
    MountEntry, NodeInventory, NodeVolumeMetrics, PrepareSnapshotRequest, ReadBlocksRequest,
    ReadBlocksResponse, ReadSnapshotRequest, ReadSnapshotResponse, ReplicaDescriptor,
    ReplicaStatusRequest, ReplicaStatusResponse, RollbackExpandReplicaRequest, SetLeaseRequest,
    SetLeaseResponse, SnapshotResponse, WriteBlocksRequest, WriteBlocksResponse,
};
use crate::storage::discovery::Inventory;
use crate::storage::discovery::sysfs::{BlockDeviceInfo, DeviceKind};
use crate::storage::filesystem::MountInfoScanner;

#[derive(Clone)]
pub struct AgentService {
    node_name: String,
    pool_dir: PathBuf,
    engine: Arc<PoolEngine>,
    authorizer: Authorizer,
    metrics: Arc<Metrics>,
    started: Instant,
}

impl AgentService {
    pub fn new(
        config: &AppConfig,
        pool_dir: impl Into<PathBuf>,
        engine: Arc<PoolEngine>,
        metrics: Arc<Metrics>,
    ) -> Self {
        let pool_dir = pool_dir.into();
        let authorizer = Authorizer::new("node-agent", &pool_dir)
            .with_token(config.auth_token.clone())
            .with_mount_operations(config.enable_loop_mounts)
            .with_lvm_vg(config.lvm_vg.clone());
        Self {
            node_name: config.node_name.clone(),
            pool_dir,
            engine,
            authorizer,
            metrics,
            started: Instant::now(),
        }
    }

    pub fn node_name(&self) -> &str {
        &self.node_name
    }

    pub fn pool_dir(&self) -> &std::path::Path {
        &self.pool_dir
    }

    pub fn engine(&self) -> &Arc<PoolEngine> {
        &self.engine
    }

    pub fn health_state(&self) -> Result<(), AppError> {
        self.engine.stats().map(|_| ())
    }

    /// Authorizes a privileged operation against the agent policy. Used by the
    /// CSI node service, which runs next to the agent.
    pub fn authorize_operation(&self, operation: Operation, target: &str) -> Result<(), AppError> {
        self.authorizer.authorize(operation, target)
    }

    pub fn do_health(&self) -> AgentHealthResponse {
        AgentHealthResponse {
            healthy: self.engine.stats().is_ok(),
            node_name: self.node_name.clone(),
            version: crate::VERSION.to_string(),
            uptime_seconds: self.started.elapsed().as_secs(),
        }
    }

    /// Read-only inventory of the host. Never modifies any device.
    pub fn do_get_inventory(&self) -> Result<NodeInventory, AppError> {
        let mounts = MountInfoScanner::scan()?;
        let inventory = Inventory::collect(std::path::Path::new("/sys"), &mounts)?;
        let timestamp_ms = inventory.collected_at_ms;
        let proto_mounts = mounts
            .iter()
            .map(|mount| MountEntry {
                mount_id: mount.mount_id,
                parent_mount_id: mount.parent_mount_id,
                major_minor: mount.major_minor.clone(),
                root: mount.root.clone(),
                mount_point: mount.mount_point.clone(),
                filesystem_type: mount.filesystem_type.clone(),
                source: mount.source.clone(),
            })
            .collect();
        let devices = inventory
            .devices
            .iter()
            .map(device_to_proto)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(NodeInventory {
            node_name: self.node_name.clone(),
            devices,
            mounts: proto_mounts,
            agent_version: crate::VERSION.to_string(),
            timestamp_ms,
        })
    }

    pub fn do_get_node_metrics(
        &self,
        request: &GetNodeMetricsRequest,
    ) -> Result<GetNodeMetricsResponse, AppError> {
        if !request.node_name.is_empty() && request.node_name != self.node_name {
            return Err(AppError::InvalidArgument(format!(
                "node metrics request for {} reached node {}",
                request.node_name, self.node_name
            )));
        }
        let stats = self.engine.stats()?;
        let pool_used_percent = if stats.capacity_bytes > 0 {
            stats.used_bytes as f64 * 100.0 / stats.capacity_bytes as f64
        } else {
            0.0
        };
        let volumes = self
            .engine
            .list_volumes()?
            .into_iter()
            .map(|info| {
                let used_bytes = info.allocated_bytes.min(info.size_bytes);
                let used_percent = if info.size_bytes > 0 {
                    used_bytes as f64 * 100.0 / info.size_bytes as f64
                } else {
                    0.0
                };
                NodeVolumeMetrics {
                    volume_id: info.volume_id,
                    size_bytes: info.size_bytes,
                    allocated_bytes: info.allocated_bytes,
                    used_bytes,
                    used_percent,
                    epoch: info.epoch,
                }
            })
            .collect();
        self.metrics.gauge_set(
            names::POOL_CAPACITY_BYTES,
            &[("node", &self.node_name)],
            stats.capacity_bytes as f64,
        );
        self.metrics.gauge_set(
            names::POOL_USED_BYTES,
            &[("node", &self.node_name)],
            stats.used_bytes as f64,
        );
        self.metrics.gauge_set(
            names::POOL_FREE_BYTES,
            &[("node", &self.node_name)],
            stats.free_bytes as f64,
        );
        self.metrics.gauge_set(
            names::POOL_USED_PERCENT,
            &[("node", &self.node_name)],
            pool_used_percent,
        );
        Ok(GetNodeMetricsResponse {
            node_name: self.node_name.clone(),
            collected_at_ms: crate::core::health::now_ms(),
            pool_capacity_bytes: stats.capacity_bytes,
            pool_used_bytes: stats.used_bytes,
            pool_free_bytes: stats.free_bytes,
            pool_used_percent,
            volumes,
            error: String::new(),
        })
    }

    pub fn do_create_replica(
        &self,
        request: &CreateReplicaRequest,
    ) -> Result<ReplicaDescriptor, AppError> {
        self.authorizer
            .authorize(Operation::CreateReplica, &request.volume_id)?;
        validate_path_component(&request.volume_id, "volume")?;
        validate_path_component(&request.replica_id, "replica")?;
        if request.size_bytes == 0 {
            return Err(AppError::InvalidArgument(
                "replica size must be positive".into(),
            ));
        }
        let target_path = self.replica_path(&request.volume_id);
        self.authorizer
            .authorize(Operation::CreateReplica, &target_path)?;

        if self.engine.get_volume(&request.volume_id)?.is_some()
            && !self.engine.set_epoch(&request.volume_id, request.epoch)?
        {
            return Err(AppError::FailedPrecondition(format!(
                "stale epoch {} for volume {}",
                request.epoch, request.volume_id
            )));
        }
        let info =
            self.engine
                .create_volume(&request.volume_id, request.size_bytes, request.epoch)?;
        self.metrics.counter_inc(
            names::VOLUME_OPS_TOTAL,
            &[("op", "create_replica"), ("node", &self.node_name)],
        );
        Ok(ReplicaDescriptor {
            volume_id: info.volume_id,
            replica_id: request.replica_id.clone(),
            node_name: self.node_name.clone(),
            size_bytes: info.size_bytes,
            epoch: info.epoch,
            status: "Healthy".to_string(),
            error: String::new(),
            pool_path: target_path,
        })
    }

    pub fn do_delete_replica(
        &self,
        request: &DeleteReplicaRequest,
    ) -> Result<DeleteReplicaResponse, AppError> {
        self.authorizer
            .authorize(Operation::DeleteReplica, &request.volume_id)?;
        validate_path_component(&request.volume_id, "volume")?;
        // Reject deletion from a stale controller.
        if self.engine.get_volume(&request.volume_id)?.is_some()
            && !self.engine.set_epoch(&request.volume_id, request.epoch)?
        {
            return Err(AppError::FailedPrecondition(format!(
                "stale epoch {} for volume {}",
                request.epoch, request.volume_id
            )));
        }
        let deleted = self.engine.delete_volume(&request.volume_id)?;
        self.metrics.counter_inc(
            names::VOLUME_OPS_TOTAL,
            &[("op", "delete_replica"), ("node", &self.node_name)],
        );
        Ok(DeleteReplicaResponse {
            deleted,
            error: String::new(),
        })
    }

    pub fn do_expand_replica(
        &self,
        request: &ExpandReplicaRequest,
    ) -> Result<ReplicaDescriptor, AppError> {
        self.authorizer
            .authorize(Operation::ExpandReplica, &request.volume_id)?;
        validate_path_component(&request.volume_id, "volume")?;
        if !self.engine.set_epoch(&request.volume_id, request.epoch)? {
            return Err(AppError::FailedPrecondition(format!(
                "stale epoch {} for volume {}",
                request.epoch, request.volume_id
            )));
        }
        let info =
            self.engine
                .expand_volume(&request.volume_id, request.size_bytes, request.epoch)?;
        self.metrics.counter_inc(
            names::VOLUME_OPS_TOTAL,
            &[("op", "expand_replica"), ("node", &self.node_name)],
        );
        Ok(ReplicaDescriptor {
            volume_id: info.volume_id,
            replica_id: request.replica_id.clone(),
            node_name: self.node_name.clone(),
            size_bytes: info.size_bytes,
            epoch: info.epoch,
            status: "Healthy".to_string(),
            error: String::new(),
            pool_path: self.replica_path(&request.volume_id),
        })
    }

    pub fn do_rollback_expand_replica(
        &self,
        request: &RollbackExpandReplicaRequest,
    ) -> Result<ReplicaDescriptor, AppError> {
        self.authorizer
            .authorize(Operation::ExpandReplica, &request.volume_id)?;
        validate_path_component(&request.volume_id, "volume")?;
        // Rollback mutates replica data just like expand, so it must be
        // fenced by the same epoch. A stale controller must not shrink a
        // replica that has already advanced to a newer epoch.
        if !self.engine.set_epoch(&request.volume_id, request.epoch)? {
            return Err(AppError::FailedPrecondition(format!(
                "stale epoch {} for volume {}",
                request.epoch, request.volume_id
            )));
        }
        let info = self
            .engine
            .rollback_expand_volume(&request.volume_id, request.size_bytes)?;
        Ok(ReplicaDescriptor {
            volume_id: info.volume_id,
            replica_id: request.replica_id.clone(),
            node_name: self.node_name.clone(),
            size_bytes: info.size_bytes,
            epoch: info.epoch,
            status: "Healthy".to_string(),
            error: String::new(),
            pool_path: self.replica_path(&request.volume_id),
        })
    }

    pub fn do_write_blocks(
        &self,
        request: &WriteBlocksRequest,
    ) -> Result<WriteBlocksResponse, AppError> {
        self.authorizer
            .authorize(Operation::WriteBlocks, &request.volume_id)?;
        validate_path_component(&request.volume_id, "volume")?;
        if request.seq > 0 {
            return self.do_write_versioned(request);
        }
        // Fencing happens before any data is touched, including empty writes
        // which act as a fence-only operation.
        if !self.engine.set_epoch(&request.volume_id, request.epoch)? {
            return Ok(WriteBlocksResponse {
                ok: false,
                stale_epoch: true,
                error: format!("stale epoch {}", request.epoch),
                written: 0,
                applied_seq: 0,
                out_of_order: false,
            });
        }
        match self
            .engine
            .write(&request.volume_id, request.offset, &request.data)
        {
            Ok(stats) => {
                self.metrics.counter_add(
                    names::ENGINE_IO_BYTES_TOTAL,
                    &[("op", "write"), ("node", &self.node_name)],
                    stats.bytes_written,
                );
                Ok(WriteBlocksResponse {
                    ok: true,
                    stale_epoch: false,
                    error: String::new(),
                    written: stats.bytes_written,
                    applied_seq: 0,
                    out_of_order: false,
                })
            }
            Err(error) => {
                self.metrics.counter_inc(
                    names::VOLUME_OP_ERRORS_TOTAL,
                    &[("op", "write_blocks"), ("node", &self.node_name)],
                );
                Err(error)
            }
        }
    }

    fn do_write_versioned(
        &self,
        request: &WriteBlocksRequest,
    ) -> Result<WriteBlocksResponse, AppError> {
        let versioned = VersionedWrite {
            volume_id: &request.volume_id,
            epoch: request.epoch,
            seq: request.seq,
            request_id: &request.request_id,
            owner_node: &request.owner_node,
            lease_id: &request.lease_id,
            fencing_token: &request.fencing_token,
            offset: request.offset,
            data: &request.data,
        };
        match self.engine.write_versioned(&versioned) {
            Ok(stats) => {
                self.metrics.counter_add(
                    names::ENGINE_IO_BYTES_TOTAL,
                    &[("op", "write"), ("node", &self.node_name)],
                    stats.write.bytes_written,
                );
                Ok(WriteBlocksResponse {
                    ok: true,
                    stale_epoch: false,
                    error: String::new(),
                    written: stats.write.bytes_written,
                    applied_seq: stats.applied_seq,
                    out_of_order: false,
                })
            }
            Err(error) => {
                let (_, applied_seq) = self
                    .engine
                    .commit_state(&request.volume_id)
                    .unwrap_or((0, 0));
                if is_stale_epoch(&error) {
                    return Ok(WriteBlocksResponse {
                        ok: false,
                        stale_epoch: true,
                        error: error.to_string(),
                        written: 0,
                        applied_seq,
                        out_of_order: false,
                    });
                }
                if is_out_of_order(&error) {
                    self.metrics.counter_inc(
                        names::ENGINE_OUT_OF_ORDER_WRITES_TOTAL,
                        &[("node", &self.node_name)],
                    );
                    return Ok(WriteBlocksResponse {
                        ok: false,
                        stale_epoch: false,
                        error: error.to_string(),
                        written: 0,
                        applied_seq,
                        out_of_order: true,
                    });
                }
                Err(error)
            }
        }
    }

    pub fn do_read_blocks(
        &self,
        request: &ReadBlocksRequest,
    ) -> Result<ReadBlocksResponse, AppError> {
        validate_path_component(&request.volume_id, "volume")?;
        if request.epoch > 0 || request.min_seq > 0 || !request.lease_id.is_empty() {
            return self.do_read_versioned(request);
        }
        match self
            .engine
            .read(&request.volume_id, request.offset, request.length as usize)
        {
            Ok(data) => {
                self.metrics.counter_add(
                    names::ENGINE_IO_BYTES_TOTAL,
                    &[("op", "read"), ("node", &self.node_name)],
                    data.len() as u64,
                );
                Ok(ReadBlocksResponse {
                    ok: true,
                    error: String::new(),
                    data,
                    applied_seq: 0,
                    epoch: 0,
                })
            }
            Err(AppError::Engine(message)) if message.contains("checksum") => {
                self.metrics.counter_inc(
                    names::ENGINE_CHECKSUM_ERRORS_TOTAL,
                    &[("node", &self.node_name)],
                );
                Err(AppError::Engine(message))
            }
            Err(error) => Err(error),
        }
    }

    fn do_read_versioned(
        &self,
        request: &ReadBlocksRequest,
    ) -> Result<ReadBlocksResponse, AppError> {
        match self.engine.read_versioned(&VersionedRead {
            volume_id: &request.volume_id,
            epoch: request.epoch,
            min_seq: request.min_seq,
            owner_node: &request.owner_node,
            lease_id: &request.lease_id,
            fencing_token: &request.fencing_token,
            offset: request.offset,
            length: request.length as usize,
        }) {
            Ok(result) => {
                self.metrics.counter_add(
                    names::ENGINE_IO_BYTES_TOTAL,
                    &[("op", "read"), ("node", &self.node_name)],
                    result.data.len() as u64,
                );
                Ok(ReadBlocksResponse {
                    ok: true,
                    error: String::new(),
                    data: result.data,
                    applied_seq: result.applied_seq,
                    epoch: result.epoch,
                })
            }
            Err(error) => {
                let (epoch, applied_seq) = self
                    .engine
                    .commit_state(&request.volume_id)
                    .unwrap_or((0, 0));
                Ok(ReadBlocksResponse {
                    ok: false,
                    error: error.to_string(),
                    data: Vec::new(),
                    applied_seq,
                    epoch,
                })
            }
        }
    }

    pub fn do_set_lease(&self, request: &SetLeaseRequest) -> Result<SetLeaseResponse, AppError> {
        self.authorizer
            .authorize(Operation::SetLease, &request.volume_id)?;
        validate_path_component(&request.volume_id, "volume")?;
        let applied = self.engine.set_lease(
            &request.volume_id,
            request.epoch,
            &request.owner_node,
            &request.lease_id,
            &request.fencing_token,
        )?;
        self.metrics.counter_inc(
            names::LEASE_OPERATIONS_TOTAL,
            &[
                ("op", "set_lease"),
                ("result", if applied { "ok" } else { "rejected" }),
            ],
        );
        Ok(SetLeaseResponse {
            ok: applied,
            error: if applied {
                String::new()
            } else {
                "stale epoch or conflicting lease".to_string()
            },
        })
    }

    pub fn do_replica_status(
        &self,
        request: &ReplicaStatusRequest,
    ) -> Result<ReplicaStatusResponse, AppError> {
        validate_path_component(&request.volume_id, "volume")?;
        let Some(info) = self.engine.get_volume(&request.volume_id)? else {
            return Ok(ReplicaStatusResponse {
                ok: false,
                error: "replica not found".to_string(),
                replica: None,
                checksum: 0,
                applied_seq: 0,
                lease_id: String::new(),
            });
        };
        let checksum = self.engine.content_checksum(&request.volume_id)? as u64;
        let (_, applied_seq) = self.engine.commit_state(&request.volume_id)?;
        let lease_id = self
            .engine
            .lease_state(&request.volume_id)?
            .map(|lease| lease.lease_id)
            .unwrap_or_default();
        Ok(ReplicaStatusResponse {
            ok: true,
            error: String::new(),
            replica: Some(ReplicaDescriptor {
                volume_id: info.volume_id,
                replica_id: request.replica_id.clone(),
                node_name: self.node_name.clone(),
                size_bytes: info.size_bytes,
                epoch: info.epoch,
                status: "Healthy".to_string(),
                error: String::new(),
                pool_path: self.replica_path(&request.volume_id),
            }),
            checksum,
            applied_seq,
            lease_id,
        })
    }

    pub fn do_list_replicas(
        &self,
        request: &ListReplicasRequest,
    ) -> Result<ListReplicasResponse, AppError> {
        let replicas = self
            .engine
            .list_volumes()?
            .into_iter()
            .filter(|info| request.volume_id.is_empty() || info.volume_id == request.volume_id)
            .map(|info| ReplicaDescriptor {
                volume_id: info.volume_id.clone(),
                replica_id: info.volume_id.clone(),
                node_name: self.node_name.clone(),
                size_bytes: info.size_bytes,
                epoch: info.epoch,
                status: "Healthy".to_string(),
                error: String::new(),
                pool_path: self.replica_path(&info.volume_id),
            })
            .collect();
        Ok(ListReplicasResponse { replicas })
    }

    pub fn do_prepare_snapshot(
        &self,
        request: &PrepareSnapshotRequest,
    ) -> Result<SnapshotResponse, AppError> {
        self.authorizer
            .authorize(Operation::CreateReplica, &request.volume_id)?;
        validate_path_component(&request.volume_id, "volume")?;
        validate_path_component(&request.snapshot_id, "snapshot")?;
        let info = self.engine.prepare_snapshot(
            &request.snapshot_id,
            &request.volume_id,
            request.committed_seq,
        )?;
        Ok(SnapshotResponse {
            ok: true,
            error: String::new(),
            snapshot_id: info.snapshot_id,
            volume_id: info.volume_id,
            size_bytes: info.size_bytes,
            committed_seq: info.committed_seq,
            committed: info.committed,
        })
    }

    pub fn do_commit_snapshot(
        &self,
        request: &CommitSnapshotRequest,
    ) -> Result<SnapshotResponse, AppError> {
        self.authorizer
            .authorize(Operation::CreateReplica, &request.snapshot_id)?;
        validate_path_component(&request.snapshot_id, "snapshot")?;
        let info = self.engine.commit_snapshot(&request.snapshot_id)?;
        Ok(SnapshotResponse {
            ok: true,
            error: String::new(),
            snapshot_id: info.snapshot_id,
            volume_id: info.volume_id,
            size_bytes: info.size_bytes,
            committed_seq: info.committed_seq,
            committed: info.committed,
        })
    }

    pub fn do_delete_snapshot(
        &self,
        request: &AgentDeleteSnapshotRequest,
    ) -> Result<AgentDeleteSnapshotResponse, AppError> {
        self.authorizer
            .authorize(Operation::DeleteReplica, &request.snapshot_id)?;
        validate_path_component(&request.snapshot_id, "snapshot")?;
        let deleted = self.engine.delete_snapshot(&request.snapshot_id)?;
        Ok(AgentDeleteSnapshotResponse {
            deleted,
            error: String::new(),
        })
    }

    pub fn do_read_snapshot(
        &self,
        request: &ReadSnapshotRequest,
    ) -> Result<ReadSnapshotResponse, AppError> {
        validate_path_component(&request.snapshot_id, "snapshot")?;
        match self.engine.read_from_snapshot(
            &request.snapshot_id,
            request.offset,
            request.length as usize,
        ) {
            Ok(data) => {
                let committed_seq = self
                    .engine
                    .get_snapshot(&request.snapshot_id)?
                    .map(|snapshot| snapshot.committed_seq)
                    .unwrap_or(0);
                Ok(ReadSnapshotResponse {
                    ok: true,
                    error: String::new(),
                    data,
                    committed_seq,
                })
            }
            Err(error) => Ok(ReadSnapshotResponse {
                ok: false,
                error: error.to_string(),
                data: Vec::new(),
                committed_seq: 0,
            }),
        }
    }

    pub fn do_clone_replica(
        &self,
        request: &CloneReplicaRequest,
    ) -> Result<ReplicaDescriptor, AppError> {
        self.authorizer
            .authorize(Operation::CreateReplica, &request.volume_id)?;
        validate_path_component(&request.volume_id, "volume")?;
        validate_path_component(&request.snapshot_id, "snapshot")?;
        let info =
            self.engine
                .create_clone(&request.volume_id, &request.snapshot_id, request.epoch)?;
        if request.size_bytes != 0 && request.size_bytes != info.size_bytes {
            return Err(AppError::InvalidArgument(format!(
                "clone size {} does not match snapshot size {}",
                request.size_bytes, info.size_bytes
            )));
        }
        self.metrics.counter_inc(
            names::VOLUME_OPS_TOTAL,
            &[("op", "clone_replica"), ("node", &self.node_name)],
        );
        Ok(ReplicaDescriptor {
            volume_id: info.volume_id,
            replica_id: format!("clone-{}", request.volume_id),
            node_name: self.node_name.clone(),
            size_bytes: info.size_bytes,
            epoch: info.epoch,
            status: "Healthy".to_string(),
            error: String::new(),
            pool_path: self.replica_path(&request.volume_id),
        })
    }

    pub fn replica_path(&self, volume_id: &str) -> String {
        self.engine
            .replica_path(volume_id)
            .to_string_lossy()
            .to_string()
    }
}

fn device_to_proto(device: &BlockDeviceInfo) -> Result<DeviceInfo, AppError> {
    let eligibility = device.eligibility();
    Ok(DeviceInfo {
        name: device.name.to_string(),
        sysfs_path: device.sysfs_path.to_string_lossy().to_string(),
        dev_path: device.dev_path.to_string(),
        major_minor: device.major_minor.clone(),
        size_bytes: device.size_bytes,
        kind: device.kind.as_str().to_string(),
        parent: device.parent.as_ref().map(|p| p.to_string()),
        logical_sector_size: device.logical_sector_size,
        physical_sector_size: device.physical_sector_size,
        rotational: device.rotational,
        removable: device.removable,
        model: device.model.clone(),
        serial: device.serial.clone(),
        wwid: device.wwid.clone(),
        mount_points: device
            .mounts
            .iter()
            .map(|m| m.mount_point.clone())
            .collect(),
        filesystems: device
            .mounts
            .iter()
            .map(|m| m.filesystem_type.clone())
            .collect(),
        stable_ids: device.stable_ids.clone(),
        usable_as_storage: eligibility.is_ok(),
        reason_not_usable: eligibility.err().unwrap_or_default(),
    })
}

/// Maps a proto device kind string back to the domain enum (used by tests and
/// by the operator when reading node inventories).
pub fn device_kind_from_proto(value: &str) -> DeviceKind {
    DeviceKind::parse(value)
}

fn token_from_request<T>(request: &Request<T>) -> Option<String> {
    request
        .metadata()
        .get(crate::agent::api::TOKEN_HEADER)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string)
}

fn is_stale_epoch(error: &AppError) -> bool {
    matches!(
        error,
        AppError::FailedPrecondition(message)
            if message.contains("stale epoch") || message.contains("not installed")
    )
}

fn is_out_of_order(error: &AppError) -> bool {
    match error {
        AppError::FailedPrecondition(message) => {
            message.contains("out-of-order") || message.contains("duplicate sequence")
        }
        AppError::InvalidArgument(message) => message.contains("stale sequence"),
        _ => false,
    }
}

#[tonic::async_trait]
impl NodeAgent for AgentService {
    async fn health(
        &self,
        _request: Request<AgentHealthRequest>,
    ) -> Result<Response<AgentHealthResponse>, Status> {
        Ok(Response::new(self.do_health()))
    }

    async fn get_inventory(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<NodeInventory>, Status> {
        self.authorizer
            .check_token(token_from_request(&request).as_deref())
            .map_err(|error| error.to_grpc())?;
        let service = self.clone();
        let inventory = tokio::task::spawn_blocking(move || service.do_get_inventory())
            .await
            .map_err(|error| Status::internal(format!("inventory task failed: {error}")))?
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(inventory))
    }

    async fn create_replica(
        &self,
        request: Request<CreateReplicaRequest>,
    ) -> Result<Response<ReplicaDescriptor>, Status> {
        self.authorizer
            .check_token(token_from_request(&request).as_deref())
            .map_err(|error| error.to_grpc())?;
        let inner = request.into_inner();
        let service = self.clone();
        let result = tokio::task::spawn_blocking(move || service.do_create_replica(&inner))
            .await
            .map_err(|error| Status::internal(format!("agent task failed: {error}")))?
            .map_err(|error| error.to_grpc())?;
        audit_event("node-agent", "create_replica", &result.volume_id, "ok");
        Ok(Response::new(result))
    }

    async fn delete_replica(
        &self,
        request: Request<DeleteReplicaRequest>,
    ) -> Result<Response<DeleteReplicaResponse>, Status> {
        self.authorizer
            .check_token(token_from_request(&request).as_deref())
            .map_err(|error| error.to_grpc())?;
        let inner = request.into_inner();
        let target = inner.volume_id.clone();
        let service = self.clone();
        let result = tokio::task::spawn_blocking(move || service.do_delete_replica(&inner))
            .await
            .map_err(|error| Status::internal(format!("agent task failed: {error}")))?
            .map_err(|error| error.to_grpc())?;
        audit_event("node-agent", "delete_replica", &target, "ok");
        Ok(Response::new(result))
    }

    async fn expand_replica(
        &self,
        request: Request<ExpandReplicaRequest>,
    ) -> Result<Response<ReplicaDescriptor>, Status> {
        self.authorizer
            .check_token(token_from_request(&request).as_deref())
            .map_err(|error| error.to_grpc())?;
        let inner = request.into_inner();
        let service = self.clone();
        let result = tokio::task::spawn_blocking(move || service.do_expand_replica(&inner))
            .await
            .map_err(|error| Status::internal(format!("agent task failed: {error}")))?
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(result))
    }

    async fn rollback_expand_replica(
        &self,
        request: Request<RollbackExpandReplicaRequest>,
    ) -> Result<Response<ReplicaDescriptor>, Status> {
        self.authorizer
            .check_token(token_from_request(&request).as_deref())
            .map_err(|error| error.to_grpc())?;
        let inner = request.into_inner();
        let service = self.clone();
        let result =
            tokio::task::spawn_blocking(move || service.do_rollback_expand_replica(&inner))
                .await
                .map_err(|error| Status::internal(format!("agent task failed: {error}")))?
                .map_err(|error| error.to_grpc())?;
        Ok(Response::new(result))
    }

    async fn write_blocks(
        &self,
        request: Request<WriteBlocksRequest>,
    ) -> Result<Response<WriteBlocksResponse>, Status> {
        self.authorizer
            .check_token(token_from_request(&request).as_deref())
            .map_err(|error| error.to_grpc())?;
        let inner = request.into_inner();
        let service = self.clone();
        let result = tokio::task::spawn_blocking(move || service.do_write_blocks(&inner))
            .await
            .map_err(|error| Status::internal(format!("agent task failed: {error}")))?
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(result))
    }

    async fn read_blocks(
        &self,
        request: Request<ReadBlocksRequest>,
    ) -> Result<Response<ReadBlocksResponse>, Status> {
        self.authorizer
            .check_token(token_from_request(&request).as_deref())
            .map_err(|error| error.to_grpc())?;
        let inner = request.into_inner();
        let service = self.clone();
        let result = tokio::task::spawn_blocking(move || service.do_read_blocks(&inner))
            .await
            .map_err(|error| Status::internal(format!("agent task failed: {error}")))?
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(result))
    }

    async fn replica_status(
        &self,
        request: Request<ReplicaStatusRequest>,
    ) -> Result<Response<ReplicaStatusResponse>, Status> {
        self.authorizer
            .check_token(token_from_request(&request).as_deref())
            .map_err(|error| error.to_grpc())?;
        let inner = request.into_inner();
        let service = self.clone();
        let result = tokio::task::spawn_blocking(move || service.do_replica_status(&inner))
            .await
            .map_err(|error| Status::internal(format!("agent task failed: {error}")))?
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(result))
    }

    async fn list_replicas(
        &self,
        request: Request<ListReplicasRequest>,
    ) -> Result<Response<ListReplicasResponse>, Status> {
        self.authorizer
            .check_token(token_from_request(&request).as_deref())
            .map_err(|error| error.to_grpc())?;
        let inner = request.into_inner();
        let service = self.clone();
        let result = tokio::task::spawn_blocking(move || service.do_list_replicas(&inner))
            .await
            .map_err(|error| Status::internal(format!("agent task failed: {error}")))?
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(result))
    }

    async fn set_lease(
        &self,
        request: Request<SetLeaseRequest>,
    ) -> Result<Response<SetLeaseResponse>, Status> {
        self.authorizer
            .check_token(token_from_request(&request).as_deref())
            .map_err(|error| error.to_grpc())?;
        let inner = request.into_inner();
        let target = inner.volume_id.clone();
        let service = self.clone();
        let result = tokio::task::spawn_blocking(move || service.do_set_lease(&inner))
            .await
            .map_err(|error| Status::internal(format!("agent task failed: {error}")))?
            .map_err(|error| error.to_grpc())?;
        audit_event(
            "node-agent",
            "set_lease",
            &target,
            if result.ok { "ok" } else { "rejected" },
        );
        Ok(Response::new(result))
    }

    async fn prepare_snapshot(
        &self,
        request: Request<PrepareSnapshotRequest>,
    ) -> Result<Response<SnapshotResponse>, Status> {
        self.authorizer
            .check_token(token_from_request(&request).as_deref())
            .map_err(|error| error.to_grpc())?;
        let inner = request.into_inner();
        let service = self.clone();
        let result = tokio::task::spawn_blocking(move || service.do_prepare_snapshot(&inner))
            .await
            .map_err(|error| Status::internal(format!("agent task failed: {error}")))?
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(result))
    }

    async fn commit_snapshot(
        &self,
        request: Request<CommitSnapshotRequest>,
    ) -> Result<Response<SnapshotResponse>, Status> {
        self.authorizer
            .check_token(token_from_request(&request).as_deref())
            .map_err(|error| error.to_grpc())?;
        let inner = request.into_inner();
        let service = self.clone();
        let result = tokio::task::spawn_blocking(move || service.do_commit_snapshot(&inner))
            .await
            .map_err(|error| Status::internal(format!("agent task failed: {error}")))?
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(result))
    }

    async fn delete_snapshot(
        &self,
        request: Request<AgentDeleteSnapshotRequest>,
    ) -> Result<Response<AgentDeleteSnapshotResponse>, Status> {
        self.authorizer
            .check_token(token_from_request(&request).as_deref())
            .map_err(|error| error.to_grpc())?;
        let inner = request.into_inner();
        let service = self.clone();
        let result = tokio::task::spawn_blocking(move || service.do_delete_snapshot(&inner))
            .await
            .map_err(|error| Status::internal(format!("agent task failed: {error}")))?
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(result))
    }

    async fn read_snapshot(
        &self,
        request: Request<ReadSnapshotRequest>,
    ) -> Result<Response<ReadSnapshotResponse>, Status> {
        self.authorizer
            .check_token(token_from_request(&request).as_deref())
            .map_err(|error| error.to_grpc())?;
        let inner = request.into_inner();
        let service = self.clone();
        let result = tokio::task::spawn_blocking(move || service.do_read_snapshot(&inner))
            .await
            .map_err(|error| Status::internal(format!("agent task failed: {error}")))?
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(result))
    }

    async fn clone_replica(
        &self,
        request: Request<CloneReplicaRequest>,
    ) -> Result<Response<ReplicaDescriptor>, Status> {
        self.authorizer
            .check_token(token_from_request(&request).as_deref())
            .map_err(|error| error.to_grpc())?;
        let inner = request.into_inner();
        let service = self.clone();
        let result = tokio::task::spawn_blocking(move || service.do_clone_replica(&inner))
            .await
            .map_err(|error| Status::internal(format!("agent task failed: {error}")))?
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(result))
    }

    async fn get_node_metrics(
        &self,
        request: Request<GetNodeMetricsRequest>,
    ) -> Result<Response<GetNodeMetricsResponse>, Status> {
        self.authorizer
            .check_token(token_from_request(&request).as_deref())
            .map_err(|error| error.to_grpc())?;
        let inner = request.into_inner();
        let service = self.clone();
        let result = tokio::task::spawn_blocking(move || service.do_get_node_metrics(&inner))
            .await
            .map_err(|error| Status::internal(format!("agent task failed: {error}")))?
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(result))
    }
}

/// Starts the node agent gRPC server.
pub async fn serve_agent(service: AgentService, bind: &str) -> Result<(), AppError> {
    let addr = bind.parse().map_err(|error| {
        AppError::Configuration(format!("invalid agent bind address {bind}: {error}"))
    })?;
    tracing::info!(bind = bind, node = %service.node_name(), "node agent listening");
    tonic::transport::Server::builder()
        .add_service(crate::proto::ksp::node_agent_server::NodeAgentServer::new(
            service,
        ))
        .serve(addr)
        .await
        .map_err(|error| AppError::Internal(format!("agent server failed: {error}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{PoolEngine, PoolOptions};
    use tempfile::TempDir;

    fn test_agent() -> (TempDir, AgentService) {
        let dir = tempfile::tempdir().unwrap();
        let pool_dir = dir.path().join("pool");
        let engine = PoolEngine::create(
            &pool_dir,
            PoolOptions {
                pool_id: "pool-1".into(),
                node_name: "node-a".into(),
                capacity_bytes: 16 * 1024 * 1024,
                extent_size_bytes: 4 * 1024 * 1024,
            },
        )
        .unwrap();
        let config = AppConfig {
            node_name: "node-a".into(),
            ..Default::default()
        };
        let service = AgentService::new(
            &config,
            &pool_dir,
            Arc::new(engine),
            Arc::new(Metrics::new()),
        );
        (dir, service)
    }

    fn create_request(volume: &str, size: u64, epoch: u64) -> CreateReplicaRequest {
        CreateReplicaRequest {
            volume_id: volume.into(),
            replica_id: format!("rep-{volume}"),
            size_bytes: size,
            epoch,
        }
    }

    #[test]
    fn create_write_read_delete_replica() {
        let (_dir, agent) = test_agent();
        let descriptor = agent
            .do_create_replica(&create_request("vol-1", 8192, 1))
            .unwrap();
        assert_eq!(descriptor.volume_id, "vol-1");
        assert_eq!(descriptor.size_bytes, 8192);
        assert_eq!(descriptor.status, "Healthy");

        let data = vec![0xab; 4096];
        let write = agent
            .do_write_blocks(&WriteBlocksRequest {
                volume_id: "vol-1".into(),
                replica_id: "rep-vol-1".into(),
                epoch: 1,
                offset: 4096,
                data: data.clone(),
                seq: 0,
                request_id: String::new(),
                owner_node: String::new(),
                lease_id: String::new(),
                fencing_token: String::new(),
            })
            .unwrap();
        assert!(write.ok);
        assert_eq!(write.written, 4096);

        let read = agent
            .do_read_blocks(&ReadBlocksRequest {
                volume_id: "vol-1".into(),
                replica_id: "rep-vol-1".into(),
                offset: 4096,
                length: 4096,
                epoch: 0,
                min_seq: 0,
                owner_node: String::new(),
                lease_id: String::new(),
                fencing_token: String::new(),
            })
            .unwrap();
        assert!(read.ok);
        assert_eq!(read.data, data);

        let status = agent
            .do_replica_status(&ReplicaStatusRequest {
                volume_id: "vol-1".into(),
                replica_id: "rep-vol-1".into(),
            })
            .unwrap();
        assert!(status.ok);
        assert_eq!(status.replica.unwrap().size_bytes, 8192);

        let deleted = agent
            .do_delete_replica(&DeleteReplicaRequest {
                volume_id: "vol-1".into(),
                replica_id: "rep-vol-1".into(),
                epoch: 1,
            })
            .unwrap();
        assert!(deleted.deleted);
        assert!(
            agent
                .do_list_replicas(&ListReplicasRequest {
                    volume_id: String::new(),
                })
                .unwrap()
                .replicas
                .is_empty()
        );
    }

    #[test]
    fn stale_epoch_writes_are_rejected() {
        let (_dir, agent) = test_agent();
        agent
            .do_create_replica(&create_request("vol-1", 4096, 5))
            .unwrap();
        let response = agent
            .do_write_blocks(&WriteBlocksRequest {
                volume_id: "vol-1".into(),
                replica_id: "rep-vol-1".into(),
                epoch: 4,
                offset: 0,
                data: vec![1; 4096],
                seq: 0,
                request_id: String::new(),
                owner_node: String::new(),
                lease_id: String::new(),
                fencing_token: String::new(),
            })
            .unwrap();
        assert!(!response.ok);
        assert!(response.stale_epoch);
        assert_eq!(response.written, 0);

        let delete = agent.do_delete_replica(&DeleteReplicaRequest {
            volume_id: "vol-1".into(),
            replica_id: "rep-vol-1".into(),
            epoch: 4,
        });
        assert!(delete.is_err());
    }

    #[test]
    fn expand_replica_grows_volume() {
        let (_dir, agent) = test_agent();
        agent
            .do_create_replica(&create_request("vol-1", 4096, 1))
            .unwrap();
        let expanded = agent
            .do_expand_replica(&ExpandReplicaRequest {
                volume_id: "vol-1".into(),
                replica_id: "rep-vol-1".into(),
                size_bytes: 12288,
                epoch: 2,
            })
            .unwrap();
        assert_eq!(expanded.size_bytes, 12288);
        assert_eq!(expanded.epoch, 2);
    }

    #[test]
    fn rollback_expand_is_fenced_by_epoch() {
        let (_dir, agent) = test_agent();
        agent
            .do_create_replica(&create_request("vol-1", 4096, 1))
            .unwrap();
        agent
            .do_expand_replica(&ExpandReplicaRequest {
                volume_id: "vol-1".into(),
                replica_id: "rep-vol-1".into(),
                size_bytes: 12288,
                epoch: 2,
            })
            .unwrap();

        let stale = agent.do_rollback_expand_replica(&RollbackExpandReplicaRequest {
            volume_id: "vol-1".into(),
            replica_id: "rep-vol-1".into(),
            size_bytes: 4096,
            epoch: 1,
        });
        assert!(matches!(stale, Err(AppError::FailedPrecondition(_))));
        let info = agent.engine().get_volume("vol-1").unwrap().unwrap();
        assert_eq!(info.size_bytes, 12288);
        assert_eq!(info.epoch, 2);

        let rolled = agent
            .do_rollback_expand_replica(&RollbackExpandReplicaRequest {
                volume_id: "vol-1".into(),
                replica_id: "rep-vol-1".into(),
                size_bytes: 4096,
                epoch: 2,
            })
            .unwrap();
        assert_eq!(rolled.size_bytes, 4096);
        assert_eq!(rolled.epoch, 2);
        assert_eq!(
            agent
                .engine()
                .get_volume("vol-1")
                .unwrap()
                .unwrap()
                .size_bytes,
            4096
        );
    }

    #[tokio::test]
    async fn read_blocks_rpc_requires_configured_token() {
        let dir = tempfile::tempdir().unwrap();
        let pool_dir = dir.path().join("pool");
        let engine = PoolEngine::create(
            &pool_dir,
            PoolOptions {
                pool_id: "pool-1".into(),
                node_name: "node-a".into(),
                capacity_bytes: 16 * 1024 * 1024,
                extent_size_bytes: 4 * 1024 * 1024,
            },
        )
        .unwrap();
        let config = AppConfig {
            node_name: "node-a".into(),
            auth_token: Some("s3cret".into()),
            ..Default::default()
        };
        let service = AgentService::new(
            &config,
            &pool_dir,
            Arc::new(engine),
            Arc::new(Metrics::new()),
        );
        service
            .do_create_replica(&create_request("vol-1", 4096, 1))
            .unwrap();
        let request = ReadBlocksRequest {
            volume_id: "vol-1".into(),
            replica_id: "rep-vol-1".into(),
            offset: 0,
            length: 4096,
            epoch: 0,
            min_seq: 0,
            owner_node: String::new(),
            lease_id: String::new(),
            fencing_token: String::new(),
        };
        let status = service
            .read_blocks(tonic::Request::new(request.clone()))
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::PermissionDenied);

        let mut authorized = tonic::Request::new(request);
        authorized
            .metadata_mut()
            .insert(crate::agent::api::TOKEN_HEADER, "s3cret".parse().unwrap());
        let response = service.read_blocks(authorized).await.unwrap().into_inner();
        assert!(response.ok);
    }

    #[test]
    fn rejects_invalid_volume_ids_and_raw_devices() {
        let (_dir, agent) = test_agent();
        assert!(
            agent
                .do_create_replica(&create_request("../evil", 4096, 1))
                .is_err()
        );
        assert!(
            agent
                .do_write_blocks(&WriteBlocksRequest {
                    volume_id: "/dev/sda".into(),
                    replica_id: "rep".into(),
                    epoch: 1,
                    offset: 0,
                    data: Vec::new(),
                    seq: 0,
                    request_id: String::new(),
                    owner_node: String::new(),
                    lease_id: String::new(),
                    fencing_token: String::new(),
                })
                .is_err()
        );
    }

    #[test]
    fn health_and_inventory_work() {
        let (_dir, agent) = test_agent();
        let health = agent.do_health();
        assert!(health.healthy);
        assert_eq!(health.node_name, "node-a");
        let inventory = agent.do_get_inventory().unwrap();
        assert_eq!(inventory.node_name, "node-a");
        assert!(!inventory.agent_version.is_empty());
    }

    #[test]
    fn checksum_errors_are_counted() {
        let (_dir, agent) = test_agent();
        agent
            .do_create_replica(&create_request("vol-1", 4096, 1))
            .unwrap();
        agent
            .do_write_blocks(&WriteBlocksRequest {
                volume_id: "vol-1".into(),
                replica_id: "rep".into(),
                epoch: 1,
                offset: 0,
                data: vec![7; 4096],
                seq: 0,
                request_id: String::new(),
                owner_node: String::new(),
                lease_id: String::new(),
                fencing_token: String::new(),
            })
            .unwrap();
        // Corrupt the data behind the engine's back.
        let data_path = crate::engine::pool::volume_data_path(agent.pool_dir(), "vol-1");
        std::fs::write(&data_path, vec![0u8; 8192]).unwrap();
        let error = agent
            .do_read_blocks(&ReadBlocksRequest {
                volume_id: "vol-1".into(),
                replica_id: "rep".into(),
                offset: 0,
                length: 4096,
                epoch: 0,
                min_seq: 0,
                owner_node: String::new(),
                lease_id: String::new(),
                fencing_token: String::new(),
            })
            .unwrap_err();
        assert!(error.to_string().contains("checksum mismatch"));
        let metrics = agent.metrics.render();
        assert!(metrics.contains("ksp_engine_checksum_errors_total"));
    }
}
