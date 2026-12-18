//! End-to-end control plane tests with three in-process node agents.
//!
//! These tests exercise real engines on temporary directories, the real
//! replication coordinator and real state persistence. They do not need root
//! or block devices.

use std::sync::Arc;

use kubernetes_storage::agent::api::InProcessAgent;
use kubernetes_storage::agent::service::AgentService;
use kubernetes_storage::controlplane::{ControlPlane, ControlPlaneConfig};
use kubernetes_storage::core::config::AppConfig;
use kubernetes_storage::core::domain::{AccessMode, MIB, ReplicaStatus, VolumeSpec};
use kubernetes_storage::core::ids::NodeId;
use kubernetes_storage::engine::{PoolEngine, PoolOptions};
use kubernetes_storage::observability::Metrics;
use kubernetes_storage::proto::ksp::{
    HeartbeatRequest, ListReplicasRequest, RegisterNodeRequest, ReplicaHealth,
};

struct TestNode {
    name: String,
    agent: Arc<AgentService>,
    _dir: tempfile::TempDir,
}

fn make_node(name: &str, capacity: u64) -> TestNode {
    let dir = tempfile::tempdir().unwrap();
    let pool_dir = dir.path().join("pool");
    let engine = Arc::new(
        PoolEngine::create(
            &pool_dir,
            PoolOptions {
                pool_id: format!("pool-{name}"),
                node_name: name.to_string(),
                capacity_bytes: capacity,
                extent_size_bytes: 4 * 1024 * 1024,
            },
        )
        .unwrap(),
    );
    let config = AppConfig {
        node_name: name.to_string(),
        ..Default::default()
    };
    let agent = Arc::new(AgentService::new(
        &config,
        &pool_dir,
        engine,
        Arc::new(Metrics::new()),
    ));
    TestNode {
        name: name.to_string(),
        agent,
        _dir: dir,
    }
}

async fn register(control: &Arc<ControlPlane>, node: &TestNode) {
    let response = control
        .register_node(RegisterNodeRequest {
            node_name: node.name.clone(),
            address: "inproc://test".into(),
            inventory: None,
            storage_capacity_bytes: 16 * MIB,
            pool_dir: String::new(),
            host: String::new(),
            rack: String::new(),
            availability_zone: String::new(),
        })
        .await
        .unwrap();
    assert!(response.accepted);
    control.register_agent(
        NodeId::new(node.name.clone()).unwrap(),
        Arc::new(InProcessAgent::new(Arc::clone(&node.agent))),
    );
}

fn spec(size: u64, rf: u32) -> VolumeSpec {
    VolumeSpec {
        size_bytes: size,
        replication_factor: rf,
        storage_class: "standard".to_string(),
        access_mode: AccessMode::SingleNodeWriter,
        filesystem_type: "ext4".to_string(),
        allowed_nodes: Vec::new(),
    }
}

fn pattern(size: usize) -> Vec<u8> {
    (0..size).map(|index| (index % 251) as u8).collect()
}

#[tokio::test]
async fn create_write_read_persist_delete_across_three_nodes() {
    let dir = tempfile::tempdir().unwrap();
    let state_path = dir.path().join("state.bin");
    let nodes: Vec<TestNode> = ["node-a", "node-b", "node-c"]
        .iter()
        .map(|name| make_node(name, 16 * MIB))
        .collect();
    let metrics = Arc::new(Metrics::new());
    let control = Arc::new(
        ControlPlane::new(
            Some(state_path.clone()),
            ControlPlaneConfig::default(),
            Arc::clone(&metrics),
        )
        .unwrap(),
    );
    for node in &nodes {
        register(&control, node).await;
    }

    let volume = control
        .create_volume("database", spec(2 * MIB, 2))
        .await
        .unwrap();
    assert_eq!(volume.name, "database");
    assert_eq!(volume.replicas.len(), 2);
    assert!(volume.replicas.iter().all(|r| r.status.is_available()));
    let volume_id = volume.id.to_string();

    // Write through the replication coordinator. The size is aligned to 4096.
    let data = pattern(8192);
    control
        .write_data(&volume_id, 0, data.clone())
        .await
        .unwrap();
    let read = control.read_data(&volume_id, 0, 8192).await.unwrap();
    assert_eq!(read, data);

    // Every replica really contains the data on its own engine.
    for replica in &volume.replicas {
        let node = nodes
            .iter()
            .find(|node| node.name == replica.node_id.as_str())
            .unwrap();
        let stored = node.agent.engine().read(&volume_id, 0, 8192).unwrap();
        assert_eq!(stored, data);
    }

    // Restart the control plane from disk: volumes and epochs survive, and a
    // stale epoch cannot replace the new one.
    let epoch_before = volume.epoch;
    drop(control);
    let control = Arc::new(
        ControlPlane::new(
            Some(state_path.clone()),
            ControlPlaneConfig::default(),
            metrics,
        )
        .unwrap(),
    );
    let loaded = control.list_volumes().await.unwrap();
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].id.to_string(), volume_id);
    assert_eq!(loaded[0].epoch, epoch_before);
    assert_eq!(loaded[0].spec.size_bytes, 2 * MIB);
    for node in &nodes {
        control.register_agent(
            NodeId::new(node.name.clone()).unwrap(),
            Arc::new(InProcessAgent::new(Arc::clone(&node.agent))),
        );
    }
    assert_eq!(control.read_data(&volume_id, 0, 8192).await.unwrap(), data);

    // Expand requires quorum success; both healthy replicas grow.
    let expanded = control.expand_volume(&volume_id, 4 * MIB).await.unwrap();
    assert_eq!(expanded.spec.size_bytes, 4 * MIB);

    // Delete removes every replica from the nodes.
    assert!(control.delete_volume(&volume_id).await.unwrap());
    assert!(control.list_volumes().await.unwrap().is_empty());
    for node in &nodes {
        let replicas = node
            .agent
            .do_list_replicas(&ListReplicasRequest {
                volume_id: volume_id.clone(),
            })
            .unwrap();
        assert!(replicas.replicas.is_empty());
    }
}

#[tokio::test]
async fn offline_node_replica_is_rebuilt_with_data() {
    let _dir = tempfile::tempdir().unwrap();
    let nodes: Vec<TestNode> = ["node-a", "node-b", "node-c"]
        .iter()
        .map(|name| make_node(name, 16 * MIB))
        .collect();
    let metrics = Arc::new(Metrics::new());
    let control =
        Arc::new(ControlPlane::new(None, ControlPlaneConfig::default(), metrics).unwrap());
    for node in &nodes {
        register(&control, node).await;
    }
    let volume = control
        .create_volume("replicated", spec(2 * MIB, 2))
        .await
        .unwrap();
    let volume_id = volume.id.to_string();
    let data = pattern(4096);
    control
        .write_data(&volume_id, 0, data.clone())
        .await
        .unwrap();

    let replica_nodes: Vec<String> = volume
        .replicas
        .iter()
        .map(|replica| replica.node_id.to_string())
        .collect();
    let dead_node = replica_nodes[0].clone();

    // Take one node offline, then reconcile to rebuild its replica elsewhere.
    assert!(control.mark_node_offline(&dead_node).await.unwrap());

    let report = control.reconcile().await.unwrap();
    assert_eq!(report.replicas_rebuilt, 1, "errors: {:?}", report.errors);
    assert_eq!(report.volumes_recovered, 1);

    let recovered = control.get_volume(&volume_id).await.unwrap().unwrap();
    assert_eq!(recovered.healthy_replicas(), 2);
    assert!(
        recovered
            .replicas
            .iter()
            .all(|r| r.node_id.as_str() != dead_node)
    );
    assert!(report.errors.is_empty(), "errors: {:?}", report.errors);

    // The rebuilt replica has the same data.
    let rebuilt = recovered
        .replicas
        .iter()
        .find(|replica| !replica_nodes.contains(&replica.node_id.to_string()))
        .expect("a new replica node was chosen");
    let new_node = nodes
        .iter()
        .find(|node| node.name == rebuilt.node_id.as_str())
        .unwrap();
    let stored = new_node.agent.engine().read(&volume_id, 0, 4096).unwrap();
    assert_eq!(stored, data);
    assert_eq!(control.read_data(&volume_id, 0, 4096).await.unwrap(), data);
}

#[tokio::test]
async fn create_is_atomic_when_a_node_agent_is_missing() {
    let nodes: Vec<TestNode> = ["node-a", "node-b"]
        .iter()
        .map(|name| make_node(name, 16 * MIB))
        .collect();
    let control = Arc::new(
        ControlPlane::new(
            None,
            ControlPlaneConfig::default(),
            Arc::new(Metrics::new()),
        )
        .unwrap(),
    );
    for node in &nodes {
        register(&control, node).await;
    }
    // Remove node-b's transport so its replica creation fails.
    control.register_agent(NodeId::new("node-b").unwrap(), Arc::new(FailingAgent));
    let error = control
        .create_volume("atomic", spec(2 * MIB, 2))
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        kubernetes_storage::core::error::AppError::Unavailable(_)
    ));
    assert!(control.list_volumes().await.unwrap().is_empty());
    // The successful replica on node-a was rolled back.
    let leftover = nodes[0].agent.engine().list_volumes().unwrap();
    assert!(leftover.is_empty());
}

#[tokio::test]
async fn heartbeat_preserves_offline_and_ignores_stale_epoch_reports() {
    let nodes: Vec<TestNode> = ["node-a"]
        .iter()
        .map(|name| make_node(name, 16 * MIB))
        .collect();
    let control = Arc::new(
        ControlPlane::new(
            None,
            ControlPlaneConfig::default(),
            Arc::new(Metrics::new()),
        )
        .unwrap(),
    );
    for node in &nodes {
        register(&control, node).await;
    }
    let volume = control
        .create_volume("heartbeat", spec(2 * MIB, 1))
        .await
        .unwrap();
    let volume_id = volume.id.to_string();
    let replica_id = volume.replicas[0].id.to_string();
    let initial_epoch = volume.epoch;

    let response = control
        .heartbeat(HeartbeatRequest {
            node_name: "node-a".into(),
            observed_epoch: initial_epoch,
            replicas: vec![ReplicaHealth {
                volume_id: volume_id.clone(),
                replica_id: replica_id.clone(),
                status: "Offline".into(),
                epoch: initial_epoch,
                used_bytes: 0,
                error: "device offline".into(),
            }],
        })
        .await
        .unwrap();
    assert!(response.accepted);
    let stored = control.get_volume(&volume_id).await.unwrap().unwrap();
    assert_eq!(stored.replicas[0].status, ReplicaStatus::Offline);
    assert_eq!(stored.replicas[0].error, "device offline");

    // Reporting Healthy at the current epoch recovers the replica.
    control
        .heartbeat(HeartbeatRequest {
            node_name: "node-a".into(),
            observed_epoch: initial_epoch,
            replicas: vec![ReplicaHealth {
                volume_id: volume_id.clone(),
                replica_id: replica_id.clone(),
                status: "Healthy".into(),
                epoch: initial_epoch,
                used_bytes: 1024,
                error: String::new(),
            }],
        })
        .await
        .unwrap();
    let stored = control.get_volume(&volume_id).await.unwrap().unwrap();
    assert_eq!(stored.replicas[0].status, ReplicaStatus::Healthy);
    assert_eq!(stored.replicas[0].used_bytes, 1024);

    // A lease advances the epoch on the control plane. A delayed heartbeat
    // from the previous epoch must not roll the replica epoch or status back.
    let lease = control
        .acquire_lease(&volume_id, "node-a", "req-heartbeat")
        .await
        .unwrap();
    assert!(lease.epoch > initial_epoch);
    control
        .heartbeat(HeartbeatRequest {
            node_name: "node-a".into(),
            observed_epoch: initial_epoch,
            replicas: vec![ReplicaHealth {
                volume_id: volume_id.clone(),
                replica_id: replica_id.clone(),
                status: "Offline".into(),
                epoch: initial_epoch,
                used_bytes: 4096,
                error: "stale report".into(),
            }],
        })
        .await
        .unwrap();
    let stored = control.get_volume(&volume_id).await.unwrap().unwrap();
    assert_eq!(stored.replicas[0].epoch, lease.epoch);
    assert_eq!(stored.replicas[0].status, ReplicaStatus::Healthy);
    assert_eq!(stored.replicas[0].used_bytes, 1024);
    assert!(stored.replicas[0].error.is_empty());
}

/// Agent stub that always fails, used to test rollback and error paths.
struct FailingAgent;

#[async_trait::async_trait]
impl kubernetes_storage::agent::AgentApi for FailingAgent {
    async fn health(
        &self,
    ) -> Result<
        kubernetes_storage::proto::ksp::AgentHealthResponse,
        kubernetes_storage::core::error::AppError,
    > {
        Err(kubernetes_storage::core::error::AppError::Unavailable(
            "failing agent".into(),
        ))
    }
    async fn get_inventory(
        &self,
    ) -> Result<
        kubernetes_storage::proto::ksp::NodeInventory,
        kubernetes_storage::core::error::AppError,
    > {
        Err(kubernetes_storage::core::error::AppError::Unavailable(
            "failing agent".into(),
        ))
    }
    async fn create_replica(
        &self,
        _request: kubernetes_storage::proto::ksp::CreateReplicaRequest,
    ) -> Result<
        kubernetes_storage::proto::ksp::ReplicaDescriptor,
        kubernetes_storage::core::error::AppError,
    > {
        Err(kubernetes_storage::core::error::AppError::Unavailable(
            "failing agent".into(),
        ))
    }
    async fn delete_replica(
        &self,
        _request: kubernetes_storage::proto::ksp::DeleteReplicaRequest,
    ) -> Result<
        kubernetes_storage::proto::ksp::DeleteReplicaResponse,
        kubernetes_storage::core::error::AppError,
    > {
        Err(kubernetes_storage::core::error::AppError::Unavailable(
            "failing agent".into(),
        ))
    }
    async fn expand_replica(
        &self,
        _request: kubernetes_storage::proto::ksp::ExpandReplicaRequest,
    ) -> Result<
        kubernetes_storage::proto::ksp::ReplicaDescriptor,
        kubernetes_storage::core::error::AppError,
    > {
        Err(kubernetes_storage::core::error::AppError::Unavailable(
            "failing agent".into(),
        ))
    }
    async fn write_blocks(
        &self,
        _request: kubernetes_storage::proto::ksp::WriteBlocksRequest,
    ) -> Result<
        kubernetes_storage::proto::ksp::WriteBlocksResponse,
        kubernetes_storage::core::error::AppError,
    > {
        Err(kubernetes_storage::core::error::AppError::Unavailable(
            "failing agent".into(),
        ))
    }
    async fn read_blocks(
        &self,
        _request: kubernetes_storage::proto::ksp::ReadBlocksRequest,
    ) -> Result<
        kubernetes_storage::proto::ksp::ReadBlocksResponse,
        kubernetes_storage::core::error::AppError,
    > {
        Err(kubernetes_storage::core::error::AppError::Unavailable(
            "failing agent".into(),
        ))
    }
    async fn replica_status(
        &self,
        _request: kubernetes_storage::proto::ksp::ReplicaStatusRequest,
    ) -> Result<
        kubernetes_storage::proto::ksp::ReplicaStatusResponse,
        kubernetes_storage::core::error::AppError,
    > {
        Err(kubernetes_storage::core::error::AppError::Unavailable(
            "failing agent".into(),
        ))
    }
    async fn list_replicas(
        &self,
        _request: kubernetes_storage::proto::ksp::ListReplicasRequest,
    ) -> Result<
        kubernetes_storage::proto::ksp::ListReplicasResponse,
        kubernetes_storage::core::error::AppError,
    > {
        Err(kubernetes_storage::core::error::AppError::Unavailable(
            "failing agent".into(),
        ))
    }
    async fn set_lease(
        &self,
        _request: kubernetes_storage::proto::ksp::SetLeaseRequest,
    ) -> Result<
        kubernetes_storage::proto::ksp::SetLeaseResponse,
        kubernetes_storage::core::error::AppError,
    > {
        Err(kubernetes_storage::core::error::AppError::Unavailable(
            "failing agent".into(),
        ))
    }
}
