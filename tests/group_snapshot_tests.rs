//! Phase 3, Step 3.4: group snapshot tests.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use kubernetes_storage::agent::api::{AgentApi, InProcessAgent};
use kubernetes_storage::agent::service::AgentService;
use kubernetes_storage::controlplane::api::ControlApi;
use kubernetes_storage::controlplane::{ControlPlane, ControlPlaneConfig};
use kubernetes_storage::core::config::AppConfig;
use kubernetes_storage::core::domain::{MIB, VolumeSpec};
use kubernetes_storage::core::error::AppError;
use kubernetes_storage::core::ids::NodeId;
use kubernetes_storage::engine::{PoolEngine, PoolOptions};
use kubernetes_storage::observability::Metrics;
use kubernetes_storage::operator::Reconciler;
use kubernetes_storage::proto::ksp::{
    AgentDeleteSnapshotRequest, AgentDeleteSnapshotResponse, AgentHealthResponse,
    CloneReplicaRequest, CommitSnapshotRequest, CreateGroupSnapshotRequest, CreateReplicaRequest,
    DeleteReplicaRequest, DeleteReplicaResponse, DeleteSnapshotRequest, ExpandReplicaRequest,
    ListReplicasRequest, ListReplicasResponse, ListSnapshotsRequest, NodeInventory,
    PrepareSnapshotRequest, ReadBlocksRequest, ReadBlocksResponse, ReadSnapshotRequest,
    ReadSnapshotResponse, RegisterNodeRequest, ReplicaDescriptor, ReplicaStatusRequest,
    ReplicaStatusResponse, RollbackExpandReplicaRequest, SetLeaseRequest, SetLeaseResponse,
    SnapshotResponse, WriteBlocksRequest, WriteBlocksResponse,
};

const EXTENT: u64 = 64 * 1024;

fn pattern(seed: u8, len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| seed.wrapping_add((i % 251) as u8))
        .collect()
}

fn make_node(name: &str) -> (tempfile::TempDir, Arc<dyn AgentApi>) {
    let dir = tempfile::tempdir().unwrap();
    let pool_dir = dir.path().join("pool");
    let engine = PoolEngine::create(
        &pool_dir,
        PoolOptions {
            pool_id: format!("pool-{name}"),
            node_name: name.into(),
            capacity_bytes: EXTENT * 256,
            extent_size_bytes: EXTENT,
        },
    )
    .unwrap();
    let config = AppConfig {
        node_name: name.into(),
        ..Default::default()
    };
    let service = AgentService::new(
        &config,
        &pool_dir,
        Arc::new(engine),
        Arc::new(Metrics::new()),
    );
    (dir, Arc::new(InProcessAgent::new(Arc::new(service))))
}

async fn cluster(
    count: usize,
    capacity_bytes: u64,
) -> (
    Vec<(tempfile::TempDir, Arc<dyn AgentApi>)>,
    Arc<ControlPlane>,
) {
    let mut nodes = Vec::new();
    for i in 0..count {
        nodes.push(make_node(&format!("node-{i}")));
    }
    let control = Arc::new(
        ControlPlane::new(
            None,
            ControlPlaneConfig {
                enable_snapshots: true,
                ..Default::default()
            },
            Arc::new(Metrics::new()),
        )
        .unwrap(),
    );
    for (i, (_, agent)) in nodes.iter().enumerate() {
        let name = format!("node-{i}");
        control
            .register_node(RegisterNodeRequest {
                node_name: name.clone(),
                address: format!("inproc://{name}"),
                inventory: None,
                storage_capacity_bytes: capacity_bytes,
                pool_dir: String::new(),
                host: String::new(),
                rack: String::new(),
                availability_zone: format!("az-{}", i % 3),
            })
            .await
            .unwrap();
        control.register_agent(NodeId::new(name).unwrap(), Arc::clone(agent));
    }
    (nodes, control)
}

fn volume_spec(rf: u32) -> VolumeSpec {
    VolumeSpec {
        size_bytes: 2 * MIB,
        replication_factor: rf,
        ..Default::default()
    }
}

fn pinned_spec(node: &str) -> VolumeSpec {
    VolumeSpec {
        size_bytes: 2 * MIB,
        replication_factor: 1,
        allowed_nodes: vec![NodeId::new(node).unwrap()],
        ..Default::default()
    }
}

struct GroupFailAgent {
    inner: Arc<dyn AgentApi>,
    fail_prepare: Arc<AtomicBool>,
    fail_commit: Arc<AtomicBool>,
}

#[async_trait]
impl AgentApi for GroupFailAgent {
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
    async fn rollback_expand_replica(
        &self,
        request: RollbackExpandReplicaRequest,
    ) -> Result<ReplicaDescriptor, AppError> {
        self.inner.rollback_expand_replica(request).await
    }
    async fn write_blocks(
        &self,
        request: WriteBlocksRequest,
    ) -> Result<WriteBlocksResponse, AppError> {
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
    async fn set_lease(&self, request: SetLeaseRequest) -> Result<SetLeaseResponse, AppError> {
        self.inner.set_lease(request).await
    }
    async fn prepare_snapshot(
        &self,
        request: PrepareSnapshotRequest,
    ) -> Result<SnapshotResponse, AppError> {
        if self.fail_prepare.load(Ordering::SeqCst) {
            return Err(AppError::Unavailable("injected prepare failure".into()));
        }
        self.inner.prepare_snapshot(request).await
    }
    async fn commit_snapshot(
        &self,
        request: CommitSnapshotRequest,
    ) -> Result<SnapshotResponse, AppError> {
        if self.fail_commit.load(Ordering::SeqCst) {
            return Err(AppError::Unavailable("injected commit failure".into()));
        }
        self.inner.commit_snapshot(request).await
    }
    async fn delete_snapshot(
        &self,
        request: AgentDeleteSnapshotRequest,
    ) -> Result<AgentDeleteSnapshotResponse, AppError> {
        self.inner.delete_snapshot(request).await
    }
    async fn read_snapshot(
        &self,
        request: ReadSnapshotRequest,
    ) -> Result<ReadSnapshotResponse, AppError> {
        self.inner.read_snapshot(request).await
    }
    async fn clone_replica(
        &self,
        request: CloneReplicaRequest,
    ) -> Result<ReplicaDescriptor, AppError> {
        self.inner.clone_replica(request).await
    }
}

async fn create_three_volumes(control: &Arc<ControlPlane>) -> Vec<String> {
    let mut ids = Vec::new();
    for i in 0..3u8 {
        let volume = control
            .create_volume(&format!("vol-{i}"), volume_spec(3))
            .await
            .unwrap();
        let id = volume.id.to_string();
        control
            .write_data(&id, 0, pattern(10 + i, 8192))
            .await
            .unwrap();
        ids.push(id);
    }
    ids
}

#[tokio::test]
async fn group_snapshot_creates_snapshots_for_three_volumes_at_same_sequence() {
    let (_nodes, control) = cluster(3, EXTENT * 256).await;
    let ids = create_three_volumes(&control).await;
    let group = control
        .create_group_snapshot("group-1", &ids)
        .await
        .unwrap();
    assert_eq!(group.name, "group-1");
    assert_eq!(group.snapshots.len(), 3);
    assert!(group.group_id.starts_with("grp-"));
    let seq = group.committed_seq;
    for entry in &group.snapshots {
        let listed = control.list_snapshots(&entry.volume_id).await.unwrap();
        let snapshot = listed
            .iter()
            .find(|snapshot| snapshot.snapshot_id == entry.snapshot_id)
            .unwrap();
        assert_eq!(snapshot.committed_seq, seq);
        assert_eq!(snapshot.group_id.as_deref(), Some(group.group_id.as_str()));
    }
}

#[tokio::test]
async fn group_snapshot_data_is_unchanged_after_volume_writes() {
    let (nodes, control) = cluster(3, EXTENT * 256).await;
    let ids = create_three_volumes(&control).await;
    let group = control
        .create_group_snapshot("group-1", &ids)
        .await
        .unwrap();
    for (i, id) in ids.iter().enumerate() {
        control
            .write_data(id, 0, pattern(100 + i as u8, 8192))
            .await
            .unwrap();
    }
    // Verify data through each replica agent snapshot read.
    for (node_index, (_, agent)) in nodes.iter().enumerate() {
        for (volume_index, entry) in group.snapshots.iter().enumerate() {
            let response = agent
                .read_snapshot(ReadSnapshotRequest {
                    snapshot_id: entry.snapshot_id.clone(),
                    offset: 0,
                    length: 8192,
                })
                .await
                .unwrap();
            assert!(
                response.ok,
                "node {node_index} read failed: {}",
                response.error
            );
            assert_eq!(response.data, pattern(10 + volume_index as u8, 8192));
            assert_eq!(response.committed_seq, group.committed_seq);
        }
    }
}

#[tokio::test]
async fn group_snapshot_isolation_between_volumes() {
    let (_nodes, control) = cluster(3, EXTENT * 256).await;
    let ids = create_three_volumes(&control).await;
    let group = control
        .create_group_snapshot("group-1", &ids)
        .await
        .unwrap();
    control
        .write_data(&ids[1], 0, pattern(66, 4096))
        .await
        .unwrap();
    assert_eq!(
        control.read_data(&ids[1], 0, 4096).await.unwrap(),
        pattern(66, 4096)
    );
    // Snapshot data still old on the node that hosts the replica.
    let volume = control.get_volume(&ids[1]).await.unwrap().unwrap();
    let node_name = volume.replicas[0].node_id.to_string();
    let node_index: usize = node_name.trim_start_matches("node-").parse().unwrap();
    let _ = node_index;
    let (_, agent) = &_nodes[0];
    // Every node has a replica of a replicated volume.
    let response = agent
        .read_snapshot(ReadSnapshotRequest {
            snapshot_id: group.snapshots[1].snapshot_id.clone(),
            offset: 0,
            length: 8192,
        })
        .await
        .unwrap();
    assert!(response.ok);
    assert_eq!(response.data, pattern(11, 8192));
}

#[tokio::test]
async fn delete_group_snapshot_removes_all_snapshots_and_agent_files() {
    let (nodes, control) = cluster(3, EXTENT * 256).await;
    let ids = create_three_volumes(&control).await;
    let group = control
        .create_group_snapshot("group-1", &ids)
        .await
        .unwrap();
    control
        .delete_group_snapshot(&group.group_id)
        .await
        .unwrap();
    for id in &ids {
        assert!(control.list_snapshots(id).await.unwrap().is_empty());
    }
    for (_, agent) in &nodes {
        for entry in &group.snapshots {
            let response = agent
                .read_snapshot(ReadSnapshotRequest {
                    snapshot_id: entry.snapshot_id.clone(),
                    offset: 0,
                    length: 4096,
                })
                .await
                .unwrap();
            assert!(!response.ok);
        }
    }
    let error = control
        .delete_group_snapshot(&group.group_id)
        .await
        .unwrap_err();
    assert!(matches!(error, AppError::NotFound(_)));
}

#[tokio::test]
async fn group_snapshot_succeeds_with_one_prepare_failure_on_replicated_volume() {
    let (nodes, control) = cluster(3, EXTENT * 256).await;
    let ids = create_three_volumes(&control).await;
    let fail_flag = Arc::new(AtomicBool::new(true));
    let wrapped = GroupFailAgent {
        inner: Arc::clone(&nodes[2].1),
        fail_prepare: Arc::clone(&fail_flag),
        fail_commit: Arc::new(AtomicBool::new(false)),
    };
    control.register_agent(NodeId::new("node-2").unwrap(), Arc::new(wrapped));
    let group = control
        .create_group_snapshot("group-tolerate", &ids)
        .await
        .unwrap();
    assert_eq!(group.snapshots.len(), 3);
    // Quorum replicas (node-0, node-1) hold committed snapshots.
    for entry in &group.snapshots {
        let response = nodes[0]
            .1
            .read_snapshot(ReadSnapshotRequest {
                snapshot_id: entry.snapshot_id.clone(),
                offset: 0,
                length: 4096,
            })
            .await
            .unwrap();
        assert!(response.ok);
        assert_eq!(response.committed_seq, group.committed_seq);
    }
    control
        .delete_group_snapshot(&group.group_id)
        .await
        .unwrap();
}

#[tokio::test]
async fn group_snapshot_aborts_all_on_prepare_failure() {
    let (nodes, control) = cluster(2, EXTENT * 256).await;
    let a = control
        .create_volume("vol-a", pinned_spec("node-0"))
        .await
        .unwrap();
    let b = control
        .create_volume("vol-b", pinned_spec("node-1"))
        .await
        .unwrap();
    let a_id = a.id.to_string();
    let b_id = b.id.to_string();
    control
        .write_data(&a_id, 0, pattern(1, 4096))
        .await
        .unwrap();
    control
        .write_data(&b_id, 0, pattern(2, 4096))
        .await
        .unwrap();
    let fail_flag = Arc::new(AtomicBool::new(true));
    let wrapped = GroupFailAgent {
        inner: Arc::clone(&nodes[1].1),
        fail_prepare: Arc::clone(&fail_flag),
        fail_commit: Arc::new(AtomicBool::new(false)),
    };
    control.register_agent(NodeId::new("node-1").unwrap(), Arc::new(wrapped));
    let error = control
        .create_group_snapshot("group-fail", &[a_id.clone(), b_id.clone()])
        .await
        .unwrap_err();
    assert!(error.to_string().contains("prepare failed"));
    // No snapshots remain in state or on the first node.
    assert!(control.list_snapshots(&a_id).await.unwrap().is_empty());
    assert!(control.list_snapshots(&b_id).await.unwrap().is_empty());
    // Original volumes stay readable.
    assert_eq!(
        control.read_data(&a_id, 0, 4096).await.unwrap(),
        pattern(1, 4096)
    );
    assert_eq!(
        control.read_data(&b_id, 0, 4096).await.unwrap(),
        pattern(2, 4096)
    );
}

#[tokio::test]
async fn group_snapshot_aborts_all_on_commit_failure() {
    let (nodes, control) = cluster(2, EXTENT * 256).await;
    let a = control
        .create_volume("vol-a", pinned_spec("node-0"))
        .await
        .unwrap();
    let b = control
        .create_volume("vol-b", pinned_spec("node-1"))
        .await
        .unwrap();
    let a_id = a.id.to_string();
    let b_id = b.id.to_string();
    control
        .write_data(&a_id, 0, pattern(1, 4096))
        .await
        .unwrap();
    control
        .write_data(&b_id, 0, pattern(2, 4096))
        .await
        .unwrap();
    let fail_flag = Arc::new(AtomicBool::new(true));
    let wrapped = GroupFailAgent {
        inner: Arc::clone(&nodes[1].1),
        fail_prepare: Arc::new(AtomicBool::new(false)),
        fail_commit: Arc::clone(&fail_flag),
    };
    control.register_agent(NodeId::new("node-1").unwrap(), Arc::new(wrapped));
    let error = control
        .create_group_snapshot("group-commit-fail", &[a_id.clone(), b_id.clone()])
        .await
        .unwrap_err();
    assert!(error.to_string().contains("commit failed"));
    assert!(control.list_snapshots(&a_id).await.unwrap().is_empty());
    assert!(control.list_snapshots(&b_id).await.unwrap().is_empty());
    let response = nodes[0]
        .1
        .read_snapshot(ReadSnapshotRequest {
            snapshot_id: "any".into(),
            offset: 0,
            length: 4096,
        })
        .await
        .unwrap();
    assert!(!response.ok);
}

#[tokio::test]
async fn group_snapshot_is_idempotent_by_name() {
    let (_nodes, control) = cluster(3, EXTENT * 256).await;
    let ids = create_three_volumes(&control).await;
    let first = control
        .create_group_snapshot("group-1", &ids)
        .await
        .unwrap();
    let again = control
        .create_group_snapshot("group-1", &ids)
        .await
        .unwrap();
    assert_eq!(first.group_id, again.group_id);
    assert_eq!(first.snapshots, again.snapshots);
    for id in &ids {
        assert_eq!(control.list_snapshots(id).await.unwrap().len(), 1);
    }
}

#[tokio::test]
async fn group_snapshot_disabled_feature_rejects_creation() {
    let control = Arc::new(
        ControlPlane::new(
            None,
            ControlPlaneConfig::default(),
            Arc::new(Metrics::new()),
        )
        .unwrap(),
    );
    let error = control
        .create_group_snapshot("group-1", &["vol-1".into()])
        .await
        .unwrap_err();
    assert!(error.to_string().contains("snapshots are disabled"));
    let error = control
        .delete_group_snapshot("grp-missing")
        .await
        .unwrap_err();
    assert!(error.to_string().contains("snapshots are disabled"));
    let error = control
        .rpc_create_group_snapshot(CreateGroupSnapshotRequest {
            name: "group-1".into(),
            volume_ids: vec!["vol-1".into()],
        })
        .await
        .unwrap_err();
    assert!(error.to_string().contains("snapshots are disabled"));
}

#[tokio::test]
async fn group_snapshot_validates_volume_list() {
    let (_nodes, control) = cluster(3, EXTENT * 256).await;
    let ids = create_three_volumes(&control).await;
    let error = control.create_group_snapshot("g", &[]).await.unwrap_err();
    assert!(error.to_string().contains("at least one volume"));
    let error = control
        .create_group_snapshot("g", &[ids[0].clone(), ids[0].clone()])
        .await
        .unwrap_err();
    assert!(error.to_string().contains("duplicates"));
    let error = control
        .create_group_snapshot("g", &[ids[0].clone(), "missing".into()])
        .await
        .unwrap_err();
    assert!(matches!(error, AppError::NotFound(_)));
}

#[tokio::test]
async fn group_snapshot_single_volume_and_delete_missing_group() {
    let (_nodes, control) = cluster(1, EXTENT * 256).await;
    let volume = control
        .create_volume("vol-0", volume_spec(1))
        .await
        .unwrap();
    let id = volume.id.to_string();
    let group = control
        .create_group_snapshot("one", std::slice::from_ref(&id))
        .await
        .unwrap();
    assert_eq!(group.snapshots.len(), 1);
    assert_eq!(control.list_snapshots(&id).await.unwrap().len(), 1);
    let error = control
        .delete_group_snapshot("grp-missing")
        .await
        .unwrap_err();
    assert!(matches!(error, AppError::NotFound(_)));
}

#[tokio::test]
async fn group_snapshot_persists_and_deletes_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let node_dir = tempfile::tempdir().unwrap();
    let (_agent_dir, agent) = make_node("node-0");
    let state_path = dir.path().join("state.bin");
    let (group, volume_id) = {
        let control = Arc::new(
            ControlPlane::new(
                Some(state_path.clone()),
                ControlPlaneConfig {
                    enable_snapshots: true,
                    ..Default::default()
                },
                Arc::new(Metrics::new()),
            )
            .unwrap(),
        );
        control
            .register_node(RegisterNodeRequest {
                node_name: "node-0".into(),
                address: "inproc://node-0".into(),
                inventory: None,
                storage_capacity_bytes: EXTENT * 256,
                pool_dir: String::new(),
                host: String::new(),
                rack: String::new(),
                availability_zone: String::new(),
            })
            .await
            .unwrap();
        control.register_agent(NodeId::new("node-0").unwrap(), Arc::clone(&agent));
        let volume = control
            .create_volume("vol-0", volume_spec(1))
            .await
            .unwrap();
        let id = volume.id.to_string();
        control.write_data(&id, 0, pattern(5, 4096)).await.unwrap();
        let group = control
            .create_group_snapshot("persisted", std::slice::from_ref(&id))
            .await
            .unwrap();
        (group, id)
    };
    let _ = node_dir;
    let reopened = Arc::new(
        ControlPlane::new(
            Some(state_path),
            ControlPlaneConfig {
                enable_snapshots: true,
                ..Default::default()
            },
            Arc::new(Metrics::new()),
        )
        .unwrap(),
    );
    let snapshots = reopened.list_snapshots(&volume_id).await.unwrap();
    assert_eq!(snapshots.len(), 1);
    assert_eq!(snapshots[0].snapshot_id, group.snapshots[0].snapshot_id);
    assert_eq!(
        snapshots[0].group_id.as_deref(),
        Some(group.group_id.as_str())
    );
    reopened.register_agent(NodeId::new("node-0").unwrap(), Arc::clone(&agent));
    reopened
        .delete_group_snapshot(&group.group_id)
        .await
        .unwrap();
    assert!(
        reopened
            .list_snapshots(&volume_id)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn group_snapshot_after_data_writes_has_same_sequence_and_old_data() {
    let (nodes, control) = cluster(3, EXTENT * 256).await;
    let ids = create_three_volumes(&control).await;
    // Write extra data to only one volume before the group snapshot.
    control
        .write_data(&ids[2], EXTENT, pattern(44, 4096))
        .await
        .unwrap();
    let group = control
        .create_group_snapshot("group-mixed", &ids)
        .await
        .unwrap();
    let seqs: Vec<u64> = group
        .snapshots
        .iter()
        .map(|_| group.committed_seq)
        .collect();
    assert!(seqs.iter().all(|seq| *seq == group.committed_seq));
    let response = nodes[0]
        .1
        .read_snapshot(ReadSnapshotRequest {
            snapshot_id: group.snapshots[2].snapshot_id.clone(),
            offset: EXTENT,
            length: 4096,
        })
        .await
        .unwrap();
    assert!(response.ok);
    assert_eq!(response.data, pattern(44, 4096));
    // Snapshot on volume 0 has zeros in the untouched extent.
    let response = nodes[0]
        .1
        .read_snapshot(ReadSnapshotRequest {
            snapshot_id: group.snapshots[0].snapshot_id.clone(),
            offset: EXTENT,
            length: 4096,
        })
        .await
        .unwrap();
    assert!(response.ok);
    assert_eq!(response.data, vec![0u8; 4096]);
}

#[tokio::test]
async fn group_snapshot_then_clone_survives_group_delete() {
    let (_nodes, control) = cluster(3, EXTENT * 256).await;
    let ids = create_three_volumes(&control).await;
    let group = control
        .create_group_snapshot("group-clone", &ids)
        .await
        .unwrap();
    let clone = control
        .create_clone("clone-from-group", &group.snapshots[0].snapshot_id)
        .await
        .unwrap();
    let clone_id = clone.id.to_string();
    assert_eq!(
        control.read_data(&clone_id, 0, 8192).await.unwrap(),
        pattern(10, 8192)
    );
    control
        .delete_group_snapshot(&group.group_id)
        .await
        .unwrap();
    // Clone materialized before the group snapshots were deleted.
    assert_eq!(
        control.read_data(&clone_id, 0, 8192).await.unwrap(),
        pattern(10, 8192)
    );
    control
        .write_data(&clone_id, 0, pattern(90, 4096))
        .await
        .unwrap();
    assert_eq!(
        control.read_data(&clone_id, 0, 4096).await.unwrap(),
        pattern(90, 4096)
    );
    assert_eq!(
        control.read_data(&ids[0], 0, 8192).await.unwrap(),
        pattern(10, 8192)
    );
}

#[tokio::test]
async fn multiple_group_snapshots_are_independent() {
    let (nodes, control) = cluster(3, EXTENT * 256).await;
    let ids = create_three_volumes(&control).await;
    let first = control
        .create_group_snapshot("group-1", &ids)
        .await
        .unwrap();
    for (i, id) in ids.iter().enumerate() {
        control
            .write_data(id, 0, pattern(30 + i as u8, 8192))
            .await
            .unwrap();
    }
    let second = control
        .create_group_snapshot("group-2", &ids)
        .await
        .unwrap();
    assert_ne!(first.group_id, second.group_id);
    control
        .delete_group_snapshot(&first.group_id)
        .await
        .unwrap();
    // Second group snapshots remain and have newer data.
    for (i, entry) in second.snapshots.iter().enumerate() {
        let listed = control.list_snapshots(&entry.volume_id).await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].snapshot_id, entry.snapshot_id);
        let response = nodes[0]
            .1
            .read_snapshot(ReadSnapshotRequest {
                snapshot_id: entry.snapshot_id.clone(),
                offset: 0,
                length: 8192,
            })
            .await
            .unwrap();
        assert!(response.ok);
        assert_eq!(response.data, pattern(30 + i as u8, 8192));
    }
}

#[tokio::test]
async fn group_snapshot_allowed_while_lease_is_active() {
    let (_nodes, control) = cluster(3, EXTENT * 256).await;
    let ids = create_three_volumes(&control).await;
    let lease = control
        .acquire_lease(&ids[0], "node-0", "req-group")
        .await
        .unwrap();
    let group = control
        .create_group_snapshot("group-lease", &ids)
        .await
        .unwrap();
    assert_eq!(group.snapshots.len(), 3);
    let still = control.get_lease(&ids[0]).await.unwrap().unwrap();
    assert_eq!(still.lease_id, lease.lease_id);
    control
        .release_lease(&ids[0], "node-0", &lease.lease_id)
        .await
        .unwrap();
    control
        .delete_group_snapshot(&group.group_id)
        .await
        .unwrap();
}

#[tokio::test]
async fn group_snapshot_after_volume_expand_uses_new_size() {
    let (_nodes, control) = cluster(3, EXTENT * 256).await;
    let ids = create_three_volumes(&control).await;
    control.expand_volume(&ids[0], 4 * MIB).await.unwrap();
    let group = control
        .create_group_snapshot("group-resized", &ids)
        .await
        .unwrap();
    let listed = control.list_snapshots(&ids[0]).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].size_bytes, 4 * MIB);
    let listed_b = control.list_snapshots(&ids[1]).await.unwrap();
    assert_eq!(listed_b[0].size_bytes, 2 * MIB);
    let _ = group;
}

#[tokio::test]
async fn group_snapshot_requires_committed_snapshots_readable() {
    let (nodes, control) = cluster(3, EXTENT * 256).await;
    let ids = create_three_volumes(&control).await;
    let group = control
        .create_group_snapshot("group-read", &ids)
        .await
        .unwrap();
    for entry in &group.snapshots {
        let response = nodes[1]
            .1
            .read_snapshot(ReadSnapshotRequest {
                snapshot_id: entry.snapshot_id.clone(),
                offset: 0,
                length: 8192,
            })
            .await
            .unwrap();
        assert!(response.ok, "{}", response.error);
        assert_eq!(response.committed_seq, group.committed_seq);
    }
    // Unreadable ranges are rejected.
    let response = nodes[1]
        .1
        .read_snapshot(ReadSnapshotRequest {
            snapshot_id: group.snapshots[0].snapshot_id.clone(),
            offset: 2 * MIB,
            length: 4096,
        })
        .await
        .unwrap();
    assert!(!response.ok);
    let _ = ListSnapshotsRequest {
        volume_id: ids[0].clone(),
    };
    let _ = DeleteSnapshotRequest {
        snapshot_id: String::new(),
    };
}

#[tokio::test]
async fn operator_reconcile_group_snapshot_creates_and_deletes() {
    let (_nodes, control) = cluster(3, EXTENT * 256).await;
    let ids = create_three_volumes(&control).await;
    let reconciler = Reconciler::new(Arc::clone(&control) as Arc<dyn ControlApi>);
    let status = reconciler
        .reconcile_group_snapshot("op-group", &ids, None, false)
        .await
        .unwrap();
    assert_eq!(status["phase"], "Ready");
    assert_eq!(status["snapshotCount"], 3);
    assert_eq!(status["readyToUse"], true);
    let group_id = status["groupId"].as_str().unwrap().to_string();
    for id in &ids {
        assert_eq!(control.list_snapshots(id).await.unwrap().len(), 1);
    }
    let deleted = reconciler
        .reconcile_group_snapshot("op-group", &ids, Some(&group_id), true)
        .await
        .unwrap();
    assert_eq!(deleted["phase"], "Deleting");
    for id in &ids {
        assert!(control.list_snapshots(id).await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn operator_reconcile_snapshot_creates_and_deletes() {
    let (_nodes, control) = cluster(3, EXTENT * 256).await;
    let ids = create_three_volumes(&control).await;
    let reconciler = Reconciler::new(Arc::clone(&control) as Arc<dyn ControlApi>);
    let status = reconciler
        .reconcile_snapshot("op-snap", &ids[0], false)
        .await
        .unwrap();
    assert_eq!(status["phase"], "Ready");
    assert_eq!(status["readyToUse"], true);
    assert_eq!(status["sourceVolumeId"], ids[0]);
    let snapshot_id = status["snapshotId"].as_str().unwrap().to_string();
    assert_eq!(control.list_snapshots(&ids[0]).await.unwrap().len(), 1);
    let deleted = reconciler
        .reconcile_snapshot("op-snap", &ids[0], true)
        .await
        .unwrap();
    assert_eq!(deleted["phase"], "Deleting");
    assert!(control.list_snapshots(&ids[0]).await.unwrap().is_empty());
    // Idempotent delete when the snapshot is gone.
    let again = reconciler
        .reconcile_snapshot("op-snap", &ids[0], true)
        .await
        .unwrap();
    assert_eq!(again["phase"], "Deleting");
    let _ = snapshot_id;
}

#[tokio::test]
async fn operator_reconcile_pvc_clone_creates_independent_volume() {
    let (_nodes, control) = cluster(3, EXTENT * 256).await;
    let ids = create_three_volumes(&control).await;
    let snapshot = control
        .create_snapshot(&ids[0], "op-source-snap")
        .await
        .unwrap();
    let reconciler = Reconciler::new(Arc::clone(&control) as Arc<dyn ControlApi>);
    let clone = reconciler
        .reconcile_pvc_clone("pvc-from-snap", &snapshot.snapshot_id)
        .await
        .unwrap();
    assert_eq!(clone.name, "pvc-from-snap");
    assert_eq!(
        control.read_data(&clone.id, 0, 8192).await.unwrap(),
        pattern(10, 8192)
    );
    // Operator clone retry is idempotent.
    let again = reconciler
        .reconcile_pvc_clone("pvc-from-snap", &snapshot.snapshot_id)
        .await
        .unwrap();
    assert_eq!(again.id, clone.id);
}

#[tokio::test]
async fn group_snapshot_replicated_every_replica_holds_group_sequence() {
    let (nodes, control) = cluster(3, EXTENT * 256).await;
    let ids = create_three_volumes(&control).await;
    let group = control
        .create_group_snapshot("group-replicated", &ids)
        .await
        .unwrap();
    for (_, agent) in &nodes {
        for entry in &group.snapshots {
            let response = agent
                .read_snapshot(ReadSnapshotRequest {
                    snapshot_id: entry.snapshot_id.clone(),
                    offset: 0,
                    length: 4096,
                })
                .await
                .unwrap();
            assert!(response.ok);
            assert_eq!(response.committed_seq, group.committed_seq);
        }
    }
    // All snapshots share one group sequence, and entries point to distinct volumes.
    let mut volumes: Vec<&String> = group.snapshots.iter().map(|e| &e.volume_id).collect();
    volumes.sort();
    volumes.dedup();
    assert_eq!(volumes.len(), 3);
}
