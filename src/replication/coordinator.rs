//! Quorum write, replica read and replica synchronization.

use std::sync::Arc;

use futures::future::join_all;
use serde::{Deserialize, Serialize};

use crate::agent::AgentApi;
use crate::core::error::AppError;
use crate::core::ids::{NodeId, ReplicaId, VolumeId};
use crate::observability::Metrics;
use crate::observability::http::names;
use crate::proto::ksp::{
    AgentDeleteSnapshotRequest, CommitSnapshotRequest, PrepareSnapshotRequest, ReadBlocksRequest,
    ReadSnapshotRequest, ReplicaStatusRequest, WriteBlocksRequest,
};

/// Default chunk size used when copying a replica: 1 MiB, aligned to 4096.
pub const SYNC_CHUNK_BYTES: usize = 1024 * 1024;

/// Returns the number of acknowledgements required for a successful write.
pub fn quorum_for(replication_factor: u32) -> usize {
    (replication_factor as usize) / 2 + 1
}

#[derive(Clone)]
pub struct ReplicaTarget {
    pub node_id: NodeId,
    pub replica_id: ReplicaId,
    pub agent: Arc<dyn AgentApi>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WriteOutcome {
    pub acknowledged: usize,
    pub required: usize,
    pub failures: Vec<(String, String)>,
    pub stale_epoch_replicas: Vec<String>,
    #[serde(default)]
    pub out_of_order_replicas: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncReport {
    pub bytes_synced: u64,
    pub source_checksum: u32,
    pub target_checksum: u32,
}

#[derive(Clone)]
pub struct ReplicationCoordinator {
    metrics: Arc<Metrics>,
}

impl ReplicationCoordinator {
    pub fn new(metrics: Arc<Metrics>) -> Self {
        Self { metrics }
    }

    /// Fences replicas at `epoch` without writing data. Replicas that are
    /// unreachable keep their old epoch and will reject older writers only
    /// once they see a newer epoch.
    pub async fn fence_replicas(
        &self,
        volume_id: &VolumeId,
        epoch: u64,
        targets: &[ReplicaTarget],
    ) -> Vec<(String, String)> {
        let volume = volume_id.to_string();
        let futures = targets.iter().map(|target| {
            let agent = Arc::clone(&target.agent);
            let request = WriteBlocksRequest {
                volume_id: volume.clone(),
                replica_id: target.replica_id.to_string(),
                epoch,
                offset: 0,
                data: Vec::new(),
                seq: 0,
                request_id: String::new(),
                owner_node: String::new(),
                lease_id: String::new(),
                fencing_token: String::new(),
            };
            let node = target.node_id.to_string();
            async move {
                match agent.write_blocks(request).await {
                    Ok(response) if response.ok => None,
                    Ok(response) => Some((node, response.error)),
                    Err(error) => Some((node, error.to_string())),
                }
            }
        });
        join_all(futures).await.into_iter().flatten().collect()
    }

    /// Sends a write to every target in parallel and requires acknowledgements
    /// from a majority of `replication_factor`.
    pub async fn write(
        &self,
        volume_id: &VolumeId,
        epoch: u64,
        replication_factor: u32,
        targets: &[ReplicaTarget],
        offset: u64,
        data: Vec<u8>,
    ) -> Result<WriteOutcome, AppError> {
        let required = quorum_for(replication_factor);
        if targets.is_empty() {
            return Err(AppError::Unavailable(
                "no healthy replicas available for write".into(),
            ));
        }
        let volume = volume_id.to_string();
        let futures = targets.iter().map(|target| {
            let agent = Arc::clone(&target.agent);
            let request = WriteBlocksRequest {
                volume_id: volume.clone(),
                replica_id: target.replica_id.to_string(),
                epoch,
                offset,
                data: data.clone(),
                seq: 0,
                request_id: String::new(),
                owner_node: String::new(),
                lease_id: String::new(),
                fencing_token: String::new(),
            };
            let node = target.node_id.to_string();
            async move {
                match agent.write_blocks(request).await {
                    Ok(response) if response.ok => Ok(node),
                    Ok(response) if response.stale_epoch => Err((node, true, response.error)),
                    Ok(response) => Err((node, false, response.error)),
                    Err(error) => Err((node, false, error.to_string())),
                }
            }
        });

        let mut acknowledged = 0usize;
        let mut failures = Vec::new();
        let mut stale_epoch_replicas = Vec::new();
        for result in join_all(futures).await {
            match result {
                Ok(_) => acknowledged += 1,
                Err((node, stale, error)) => {
                    if stale {
                        stale_epoch_replicas.push(node.clone());
                    }
                    failures.push((node, error));
                }
            }
        }

        if acknowledged >= required {
            self.metrics
                .counter_inc(names::REPLICATION_OPS_TOTAL, &[("op", "write_ok")]);
            Ok(WriteOutcome {
                acknowledged,
                required,
                failures,
                stale_epoch_replicas,
                out_of_order_replicas: Vec::new(),
            })
        } else {
            self.metrics
                .counter_inc(names::REPLICATION_OPS_TOTAL, &[("op", "write_failed")]);
            Err(AppError::Unavailable(format!(
                "write below quorum: {acknowledged}/{required} acknowledgements required, {} targets",
                targets.len()
            )))
        }
    }

    /// Sends a versioned write to every target and requires a quorum. The
    /// control plane/owner assigns `seq`; replicas enforce order and lease
    /// identity.
    #[allow(clippy::too_many_arguments)]
    pub async fn write_versioned(
        &self,
        volume_id: &VolumeId,
        epoch: u64,
        seq: u64,
        request_id: &str,
        owner_node: &str,
        lease_id: &str,
        fencing_token: &str,
        replication_factor: u32,
        targets: &[ReplicaTarget],
        offset: u64,
        data: Vec<u8>,
    ) -> Result<WriteOutcome, AppError> {
        let required = quorum_for(replication_factor);
        if targets.is_empty() {
            return Err(AppError::Unavailable(
                "no healthy replicas available for versioned write".into(),
            ));
        }
        let volume = volume_id.to_string();
        let futures = targets.iter().map(|target| {
            let agent = Arc::clone(&target.agent);
            let request = WriteBlocksRequest {
                volume_id: volume.clone(),
                replica_id: target.replica_id.to_string(),
                epoch,
                offset,
                data: data.clone(),
                seq,
                request_id: request_id.to_string(),
                owner_node: owner_node.to_string(),
                lease_id: lease_id.to_string(),
                fencing_token: fencing_token.to_string(),
            };
            let node = target.node_id.to_string();
            async move {
                match agent.write_blocks(request).await {
                    Ok(response) if response.ok => Ok(node),
                    Ok(response) if response.stale_epoch => {
                        Err((node, true, false, response.error))
                    }
                    Ok(response) if response.out_of_order => {
                        Err((node, false, true, response.error))
                    }
                    Ok(response) => Err((node, false, false, response.error)),
                    Err(error) => Err((node, false, false, error.to_string())),
                }
            }
        });

        let mut acknowledged = 0usize;
        let mut failures = Vec::new();
        let mut stale_epoch_replicas = Vec::new();
        let mut out_of_order_replicas = Vec::new();
        for result in join_all(futures).await {
            match result {
                Ok(_) => acknowledged += 1,
                Err((node, stale, out_of_order, error)) => {
                    if stale {
                        stale_epoch_replicas.push(node.clone());
                    }
                    if out_of_order {
                        out_of_order_replicas.push(node.clone());
                    }
                    failures.push((node, error));
                }
            }
        }

        if acknowledged >= required {
            self.metrics.counter_inc(
                names::REPLICATION_OPS_TOTAL,
                &[("op", "versioned_write_ok")],
            );
            Ok(WriteOutcome {
                acknowledged,
                required,
                failures,
                stale_epoch_replicas,
                out_of_order_replicas,
            })
        } else {
            self.metrics.counter_inc(
                names::REPLICATION_OPS_TOTAL,
                &[("op", "versioned_write_failed")],
            );
            Err(AppError::Unavailable(format!(
                "versioned write below quorum at seq {seq}: {acknowledged}/{required} acknowledgements, {} targets",
                targets.len()
            )))
        }
    }

    /// Quorum read at one committed sequence. Only replies with the exact
    /// epoch and `applied_seq` are candidates. Identical data must have at
    /// least `required` votes; otherwise this returns an error instead of a
    /// potentially stale value.
    #[allow(clippy::too_many_arguments)]
    pub async fn read_quorum(
        &self,
        volume_id: &VolumeId,
        epoch: u64,
        min_seq: u64,
        owner_node: &str,
        lease_id: &str,
        fencing_token: &str,
        required: usize,
        targets: &[ReplicaTarget],
        offset: u64,
        length: u32,
    ) -> Result<Vec<u8>, AppError> {
        if targets.is_empty() {
            return Err(AppError::Unavailable(
                "no replicas available for quorum read".into(),
            ));
        }
        let volume = volume_id.to_string();
        let futures = targets.iter().map(|target| {
            let agent = Arc::clone(&target.agent);
            let request = ReadBlocksRequest {
                volume_id: volume.clone(),
                replica_id: target.replica_id.to_string(),
                offset,
                length,
                epoch,
                min_seq,
                owner_node: owner_node.to_string(),
                lease_id: lease_id.to_string(),
                fencing_token: fencing_token.to_string(),
            };
            let node = target.node_id.to_string();
            async move {
                let response = agent.read_blocks(request).await;
                (node, response)
            }
        });

        let mut current = Vec::new();
        let mut errors = Vec::new();
        for (node, result) in join_all(futures).await {
            match result {
                Ok(response)
                    if response.ok
                        && response.epoch == epoch
                        && response.applied_seq == min_seq =>
                {
                    current.push((node, response.data))
                }
                Ok(response) => errors.push(format!(
                    "{node}: not current (epoch {}, applied_seq {}, {})",
                    response.epoch, response.applied_seq, response.error
                )),
                Err(error) => errors.push(format!("{node}: {error}")),
            }
        }
        if current.len() < required {
            self.metrics.counter_inc(
                names::REPLICATION_OPS_TOTAL,
                &[("op", "quorum_read_insufficient")],
            );
            return Err(AppError::Unavailable(format!(
                "quorum read at seq {min_seq} reached {}/{} current replicas: {}",
                current.len(),
                required,
                errors.join("; ")
            )));
        }

        let mut groups: std::collections::BTreeMap<Vec<u8>, usize> =
            std::collections::BTreeMap::new();
        for (_, data) in &current {
            *groups.entry(data.clone()).or_insert(0) += 1;
        }
        if let Some((data, count)) = groups.into_iter().find(|(_, count)| *count >= required) {
            let _ = count;
            self.metrics
                .counter_inc(names::REPLICATION_OPS_TOTAL, &[("op", "quorum_read_ok")]);
            Ok(data)
        } else {
            self.metrics.counter_inc(
                names::REPLICATION_OPS_TOTAL,
                &[("op", "quorum_read_divergent")],
            );
            self.metrics.counter_inc(
                names::REPLICATION_DIVERGENT_READS_TOTAL,
                &[("volume", volume_id.as_str())],
            );
            Err(AppError::Unavailable(format!(
                "quorum read found divergent data at seq {min_seq}; no group reached {} replicas",
                required
            )))
        }
    }

    /// Installs a lease on every target. Returns the acknowledgement count and
    /// failures; callers require a quorum before serving I/O.
    pub async fn set_lease_replicas(
        &self,
        volume_id: &VolumeId,
        epoch: u64,
        owner_node: &str,
        lease_id: &str,
        fencing_token: &str,
        targets: &[ReplicaTarget],
    ) -> (usize, Vec<(String, String)>) {
        let volume = volume_id.to_string();
        let futures = targets.iter().map(|target| {
            let agent = Arc::clone(&target.agent);
            let request = crate::proto::ksp::SetLeaseRequest {
                volume_id: volume.clone(),
                epoch,
                owner_node: owner_node.to_string(),
                lease_id: lease_id.to_string(),
                fencing_token: fencing_token.to_string(),
            };
            let node = target.node_id.to_string();
            async move {
                match agent.set_lease(request).await {
                    Ok(response) if response.ok => None,
                    Ok(response) => Some((node, response.error)),
                    Err(error) => Some((node, error.to_string())),
                }
            }
        });
        let failures: Vec<(String, String)> =
            join_all(futures).await.into_iter().flatten().collect();
        let acknowledged = targets.len().saturating_sub(failures.len());
        (acknowledged, failures)
    }

    /// Phase 1 of a snapshot on all targets. Returns the acknowledgement
    /// count and failures.
    pub async fn prepare_snapshot(
        &self,
        snapshot_id: &str,
        volume_id: &VolumeId,
        committed_seq: u64,
        targets: &[ReplicaTarget],
    ) -> (usize, Vec<(String, String)>) {
        let volume = volume_id.to_string();
        let futures = targets.iter().map(|target| {
            let agent = Arc::clone(&target.agent);
            let request = PrepareSnapshotRequest {
                snapshot_id: snapshot_id.to_string(),
                volume_id: volume.clone(),
                committed_seq,
            };
            let node = target.node_id.to_string();
            async move {
                match agent.prepare_snapshot(request).await {
                    Ok(response) if response.ok => None,
                    Ok(response) => Some((node, response.error)),
                    Err(error) => Some((node, error.to_string())),
                }
            }
        });
        let failures: Vec<(String, String)> =
            join_all(futures).await.into_iter().flatten().collect();
        (targets.len().saturating_sub(failures.len()), failures)
    }

    /// Phase 2 of a snapshot on all targets.
    pub async fn commit_snapshot(
        &self,
        snapshot_id: &str,
        targets: &[ReplicaTarget],
    ) -> (usize, Vec<(String, String)>) {
        let futures = targets.iter().map(|target| {
            let agent = Arc::clone(&target.agent);
            let request = CommitSnapshotRequest {
                snapshot_id: snapshot_id.to_string(),
            };
            let node = target.node_id.to_string();
            async move {
                match agent.commit_snapshot(request).await {
                    Ok(response) if response.ok => None,
                    Ok(response) => Some((node, response.error)),
                    Err(error) => Some((node, error.to_string())),
                }
            }
        });
        let failures: Vec<(String, String)> =
            join_all(futures).await.into_iter().flatten().collect();
        (targets.len().saturating_sub(failures.len()), failures)
    }

    /// Deletes a snapshot on all targets. Used both for delete and for abort.
    pub async fn delete_snapshot(
        &self,
        snapshot_id: &str,
        targets: &[ReplicaTarget],
    ) -> (usize, Vec<(String, String)>) {
        let futures = targets.iter().map(|target| {
            let agent = Arc::clone(&target.agent);
            let request = AgentDeleteSnapshotRequest {
                snapshot_id: snapshot_id.to_string(),
            };
            let node = target.node_id.to_string();
            async move {
                match agent.delete_snapshot(request).await {
                    Ok(response) if !response.error.is_empty() => Some((node, response.error)),
                    Ok(_) => None,
                    Err(error) => Some((node, error.to_string())),
                }
            }
        });
        let failures: Vec<(String, String)> =
            join_all(futures).await.into_iter().flatten().collect();
        (targets.len().saturating_sub(failures.len()), failures)
    }

    /// Reads from a snapshot on the first healthy target.
    pub async fn read_snapshot(
        &self,
        snapshot_id: &str,
        targets: &[ReplicaTarget],
        offset: u64,
        length: u32,
    ) -> Result<Vec<u8>, AppError> {
        let mut errors = Vec::new();
        for target in targets {
            let request = ReadSnapshotRequest {
                snapshot_id: snapshot_id.to_string(),
                offset,
                length,
            };
            match target.agent.read_snapshot(request).await {
                Ok(response) if response.ok => return Ok(response.data),
                Ok(response) => errors.push(format!("{}: {}", target.node_id, response.error)),
                Err(error) => errors.push(format!("{}: {error}", target.node_id)),
            }
        }
        Err(AppError::Unavailable(format!(
            "all snapshot reads failed: {}",
            errors.join("; ")
        )))
    }

    /// Reads from the first healthy target that answers.
    pub async fn read(
        &self,
        volume_id: &VolumeId,
        targets: &[ReplicaTarget],
        offset: u64,
        length: u32,
    ) -> Result<Vec<u8>, AppError> {
        if targets.is_empty() {
            return Err(AppError::Unavailable(
                "no healthy replicas available for read".into(),
            ));
        }
        let mut errors = Vec::new();
        for target in targets {
            let request = ReadBlocksRequest {
                volume_id: volume_id.to_string(),
                replica_id: target.replica_id.to_string(),
                offset,
                length,
                epoch: 0,
                min_seq: 0,
                owner_node: String::new(),
                lease_id: String::new(),
                fencing_token: String::new(),
            };
            match target.agent.read_blocks(request).await {
                Ok(response) if response.ok => {
                    self.metrics
                        .counter_inc(names::REPLICATION_OPS_TOTAL, &[("op", "read_ok")]);
                    return Ok(response.data);
                }
                Ok(response) => errors.push(format!("{}: {}", target.node_id, response.error)),
                Err(error) => errors.push(format!("{}: {error}", target.node_id)),
            }
        }
        self.metrics
            .counter_inc(names::REPLICATION_OPS_TOTAL, &[("op", "read_failed")]);
        Err(AppError::Unavailable(format!(
            "all replica reads failed: {}",
            errors.join("; ")
        )))
    }

    /// Copies the full volume from `source` to `target` at `epoch` and
    /// verifies the content checksums match.
    pub async fn sync_replica(
        &self,
        volume_id: &VolumeId,
        epoch: u64,
        size_bytes: u64,
        source: &ReplicaTarget,
        target: &ReplicaTarget,
    ) -> Result<SyncReport, AppError> {
        let chunk = SYNC_CHUNK_BYTES as u64;
        let mut offset = 0u64;
        let mut synced = 0u64;

        while offset < size_bytes {
            let length = ((size_bytes - offset).min(chunk)) as u32;
            let data = self
                .read(volume_id, std::slice::from_ref(source), offset, length)
                .await?;
            if data.len() as u32 != length {
                return Err(AppError::Unavailable(format!(
                    "short read from source replica at offset {offset}: got {} want {length}",
                    data.len()
                )));
            }
            let response = match target
                .agent
                .write_blocks(WriteBlocksRequest {
                    volume_id: volume_id.to_string(),
                    replica_id: target.replica_id.to_string(),
                    epoch,
                    offset,
                    data,
                    seq: 0,
                    request_id: String::new(),
                    owner_node: String::new(),
                    lease_id: String::new(),
                    fencing_token: String::new(),
                })
                .await
            {
                Ok(response) => response,
                Err(error) => {
                    return Err(AppError::Unavailable(format!(
                        "target replica rejected sync write at offset {offset}: {error}"
                    )));
                }
            };
            if !response.ok {
                return Err(AppError::Unavailable(format!(
                    "target replica rejected sync write at offset {offset}: {}",
                    response.error
                )));
            }
            offset += chunk;
            synced += length as u64;
        }

        let source_checksum = self.replica_checksum(volume_id, source).await?;
        let target_checksum = self.replica_checksum(volume_id, target).await?;
        if source_checksum != target_checksum {
            return Err(AppError::Internal(format!(
                "replica checksum mismatch after sync: source {source_checksum:08x}, target {target_checksum:08x}"
            )));
        }
        self.metrics.counter_add(
            names::REPLICA_SYNC_BYTES_TOTAL,
            &[("target", target.node_id.as_str())],
            synced,
        );
        Ok(SyncReport {
            bytes_synced: synced,
            source_checksum,
            target_checksum,
        })
    }

    /// Computes the highest applied sequence that a quorum of targets agrees
    /// on at `epoch`. Replicas that are unreachable, report a different epoch
    /// or report a different sequence do not vote. Returns an error when no
    /// sequence has `required` votes.
    pub async fn committed_sequence(
        &self,
        volume_id: &VolumeId,
        epoch: u64,
        required: usize,
        targets: &[ReplicaTarget],
    ) -> Result<u64, AppError> {
        if targets.is_empty() {
            return Err(AppError::Unavailable(
                "no targets for committed sequence lookup".into(),
            ));
        }
        let futures = targets.iter().map(|target| {
            let agent = Arc::clone(&target.agent);
            let request = ReplicaStatusRequest {
                volume_id: volume_id.to_string(),
                replica_id: target.replica_id.to_string(),
            };
            let node = target.node_id.to_string();
            async move {
                let response = agent.replica_status(request).await;
                (node, response)
            }
        });

        let mut votes: std::collections::BTreeMap<u64, usize> = std::collections::BTreeMap::new();
        let mut errors = Vec::new();
        for (node, result) in join_all(futures).await {
            match result {
                Ok(response)
                    if response.ok
                        && response
                            .replica
                            .as_ref()
                            .is_some_and(|descriptor| descriptor.epoch == epoch) =>
                {
                    *votes.entry(response.applied_seq).or_insert(0) += 1;
                }
                Ok(response) => errors.push(format!(
                    "{node}: not at epoch {epoch} (applied_seq {}, {})",
                    response.applied_seq, response.error
                )),
                Err(error) => errors.push(format!("{node}: {error}")),
            }
        }
        if let Some((seq, _)) = votes
            .into_iter()
            .rev()
            .find(|(_, count)| *count >= required)
        {
            return Ok(seq);
        }
        Err(AppError::Unavailable(format!(
            "no committed sequence at epoch {epoch} reached {required} votes: {}",
            errors.join("; ")
        )))
    }

    async fn replica_checksum(
        &self,
        volume_id: &VolumeId,
        target: &ReplicaTarget,
    ) -> Result<u32, AppError> {
        let response = target
            .agent
            .replica_status(ReplicaStatusRequest {
                volume_id: volume_id.to_string(),
                replica_id: target.replica_id.to_string(),
            })
            .await?;
        if !response.ok {
            return Err(AppError::Unavailable(format!(
                "cannot read replica status on {}: {}",
                target.node_id, response.error
            )));
        }
        Ok(response.checksum as u32)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::{AgentService, InProcessAgent};
    use crate::core::config::AppConfig;
    use crate::engine::{PoolEngine, PoolOptions};
    use crate::proto::ksp::{
        AgentHealthResponse, CreateReplicaRequest, DeleteReplicaRequest, DeleteReplicaResponse,
        ExpandReplicaRequest, ListReplicasRequest, ListReplicasResponse, NodeInventory,
        ReadBlocksResponse, ReplicaDescriptor, ReplicaStatusResponse, WriteBlocksResponse,
    };
    use async_trait::async_trait;
    use std::collections::HashMap;
    use std::sync::Mutex;

    struct TestNode {
        _dir: tempfile::TempDir,
        agent: Arc<dyn AgentApi>,
    }

    fn make_nodes(count: usize) -> Vec<TestNode> {
        (0..count)
            .map(|i| {
                let dir = tempfile::tempdir().unwrap();
                let pool_dir = dir.path().join("pool");
                let engine = PoolEngine::create(
                    &pool_dir,
                    PoolOptions {
                        pool_id: format!("pool-{i}"),
                        node_name: format!("node-{i}"),
                        capacity_bytes: 16 * 1024 * 1024,
                        extent_size_bytes: 4 * 1024 * 1024,
                    },
                )
                .unwrap();
                let config = AppConfig {
                    node_name: format!("node-{i}"),
                    ..Default::default()
                };
                let service = AgentService::new(
                    &config,
                    &pool_dir,
                    Arc::new(engine),
                    Arc::new(Metrics::new()),
                );
                TestNode {
                    _dir: dir,
                    agent: Arc::new(InProcessAgent::new(Arc::new(service))),
                }
            })
            .collect()
    }

    fn targets(nodes: &[TestNode]) -> Vec<ReplicaTarget> {
        nodes
            .iter()
            .enumerate()
            .map(|(i, node)| ReplicaTarget {
                node_id: NodeId::new(format!("node-{i}")).unwrap(),
                replica_id: ReplicaId::new(format!("rep-{i}")).unwrap(),
                agent: Arc::clone(&node.agent),
            })
            .collect()
    }

    async fn create_replicas(targets: &[ReplicaTarget], volume: &str, size: u64, epoch: u64) {
        for target in targets {
            target
                .agent
                .create_replica(CreateReplicaRequest {
                    volume_id: volume.into(),
                    replica_id: target.replica_id.to_string(),
                    size_bytes: size,
                    epoch,
                })
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn write_requires_quorum_and_reads_back() {
        let nodes = make_nodes(3);
        let targets = targets(&nodes);
        create_replicas(&targets, "vol-1", 8192, 1).await;
        let coordinator = ReplicationCoordinator::new(Arc::new(Metrics::new()));
        let volume = VolumeId::new("vol-1").unwrap();
        let data = vec![0x5a; 4096];
        let outcome = coordinator
            .write(&volume, 1, 3, &targets, 0, data.clone())
            .await
            .unwrap();
        assert_eq!(outcome.acknowledged, 3);
        assert_eq!(outcome.required, 2);

        let read = coordinator
            .read(&volume, &targets[1..], 0, 4096)
            .await
            .unwrap();
        assert_eq!(read, data);
    }

    #[tokio::test]
    async fn write_tolerates_one_failed_replica_out_of_three() {
        let nodes = make_nodes(3);
        let targets = targets(&nodes);
        create_replicas(&targets[..2], "vol-1", 4096, 1).await;
        let failing = Arc::new(FailingAgent {
            inner: Arc::clone(&targets[2].agent),
            fail_writes: true,
        });
        let mut mixed = targets.clone();
        mixed[2].agent = failing;
        let coordinator = ReplicationCoordinator::new(Arc::new(Metrics::new()));
        let volume = VolumeId::new("vol-1").unwrap();
        let outcome = coordinator
            .write(&volume, 1, 3, &mixed, 0, vec![1; 4096])
            .await
            .unwrap();
        assert_eq!(outcome.acknowledged, 2);
        assert_eq!(outcome.failures.len(), 1);
    }

    #[tokio::test]
    async fn write_fails_below_quorum() {
        let nodes = make_nodes(3);
        let targets = targets(&nodes);
        create_replicas(&targets[..1], "vol-1", 4096, 1).await;
        let mut mixed = targets.clone();
        mixed[1].agent = Arc::new(FailingAgent {
            inner: Arc::clone(&targets[1].agent),
            fail_writes: true,
        });
        mixed[2].agent = Arc::new(FailingAgent {
            inner: Arc::clone(&targets[2].agent),
            fail_writes: true,
        });
        let coordinator = ReplicationCoordinator::new(Arc::new(Metrics::new()));
        let volume = VolumeId::new("vol-1").unwrap();
        let error = coordinator
            .write(&volume, 1, 3, &mixed, 0, vec![1; 4096])
            .await
            .unwrap_err();
        assert!(error.to_string().contains("below quorum"));
    }

    #[tokio::test]
    async fn stale_epoch_write_is_reported_as_fenced() {
        let nodes = make_nodes(2);
        let targets = targets(&nodes);
        create_replicas(&targets, "vol-1", 4096, 5).await;
        let coordinator = ReplicationCoordinator::new(Arc::new(Metrics::new()));
        let volume = VolumeId::new("vol-1").unwrap();
        let error = coordinator
            .write(&volume, 4, 1, &targets, 0, vec![1; 4096])
            .await
            .unwrap_err();
        assert!(error.to_string().contains("below quorum"));
        // Fencing with the current epoch succeeds.
        let errors = coordinator.fence_replicas(&volume, 5, &targets).await;
        assert!(errors.is_empty());
    }

    #[tokio::test]
    async fn sync_replica_copies_and_verifies_data() {
        let nodes = make_nodes(3);
        let targets = targets(&nodes);
        create_replicas(&targets[..2], "vol-1", 12288, 1).await;
        let coordinator = ReplicationCoordinator::new(Arc::new(Metrics::new()));
        let volume = VolumeId::new("vol-1").unwrap();
        let data = vec![0x33; 8192];
        coordinator
            .write(&volume, 1, 2, &targets[..2], 4096, data.clone())
            .await
            .unwrap();

        // Create a fresh third replica and sync from the first one.
        targets[2]
            .agent
            .create_replica(CreateReplicaRequest {
                volume_id: "vol-1".into(),
                replica_id: targets[2].replica_id.to_string(),
                size_bytes: 12288,
                epoch: 2,
            })
            .await
            .unwrap();
        let report = coordinator
            .sync_replica(&volume, 2, 12288, &targets[0], &targets[2])
            .await
            .unwrap();
        assert_eq!(report.bytes_synced, 12288);
        assert_eq!(report.source_checksum, report.target_checksum);

        let read = coordinator
            .read(&volume, &targets[2..], 4096, 8192)
            .await
            .unwrap();
        assert_eq!(read, data);
    }

    #[tokio::test]
    async fn sync_replica_fails_when_target_is_stale_or_missing() {
        let nodes = make_nodes(2);
        let targets = targets(&nodes);
        create_replicas(&targets[..1], "vol-1", 4096, 1).await;
        let coordinator = ReplicationCoordinator::new(Arc::new(Metrics::new()));
        let volume = VolumeId::new("vol-1").unwrap();
        // Target does not have the replica.
        let error = coordinator
            .sync_replica(&volume, 1, 4096, &targets[0], &targets[1])
            .await
            .unwrap_err();
        assert!(error.to_string().contains("rejected"));
    }

    #[test]
    fn quorum_calculation() {
        assert_eq!(quorum_for(1), 1);
        assert_eq!(quorum_for(2), 2);
        assert_eq!(quorum_for(3), 2);
        assert_eq!(quorum_for(4), 3);
        assert_eq!(quorum_for(5), 3);
    }

    /// Wrapper that fails selected operations, for failure testing.
    struct FailingAgent {
        inner: Arc<dyn AgentApi>,
        fail_writes: bool,
    }

    #[async_trait]
    impl AgentApi for FailingAgent {
        async fn health(&self) -> Result<AgentHealthResponse, AppError> {
            self.inner.health().await
        }
        async fn get_inventory(&self) -> Result<NodeInventory, AppError> {
            self.inner.get_inventory().await
        }
        async fn create_replica(
            &self,
            request: CreateReplicaRequest,
        ) -> Result<ReplicaDescriptor, AppError> {
            self.inner.create_replica(request).await
        }
        async fn delete_replica(
            &self,
            request: DeleteReplicaRequest,
        ) -> Result<DeleteReplicaResponse, AppError> {
            self.inner.delete_replica(request).await
        }
        async fn expand_replica(
            &self,
            request: ExpandReplicaRequest,
        ) -> Result<ReplicaDescriptor, AppError> {
            self.inner.expand_replica(request).await
        }
        async fn write_blocks(
            &self,
            request: WriteBlocksRequest,
        ) -> Result<WriteBlocksResponse, AppError> {
            if self.fail_writes {
                return Err(AppError::Unavailable("injected write failure".into()));
            }
            self.inner.write_blocks(request).await
        }
        async fn read_blocks(
            &self,
            request: ReadBlocksRequest,
        ) -> Result<ReadBlocksResponse, AppError> {
            self.inner.read_blocks(request).await
        }
        async fn replica_status(
            &self,
            request: ReplicaStatusRequest,
        ) -> Result<ReplicaStatusResponse, AppError> {
            self.inner.replica_status(request).await
        }
        async fn list_replicas(
            &self,
            request: ListReplicasRequest,
        ) -> Result<ListReplicasResponse, AppError> {
            self.inner.list_replicas(request).await
        }
        async fn set_lease(
            &self,
            request: crate::proto::ksp::SetLeaseRequest,
        ) -> Result<crate::proto::ksp::SetLeaseResponse, AppError> {
            self.inner.set_lease(request).await
        }
    }

    // Keep the import used even when no test needs a map.
    #[allow(dead_code)]
    type Unused = Mutex<HashMap<String, String>>;
}
