//! Step 2.2 replication correctness tests.
//!
//! Covers per-write sequence numbers, idempotency, out-of-order rejection,
//! committed-sequence quorum reads, per-volume leases with TTL and fencing
//! tokens, and rebuild fencing/sequence rules. All fixtures use temporary
//! directories and in-process agents; no host disks or kernel devices are
//! touched.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::RwLock;

use kubernetes_storage::agent::AgentApi;
use kubernetes_storage::agent::api::InProcessAgent;
use kubernetes_storage::agent::service::AgentService;
use kubernetes_storage::controlplane::{ControlPlane, ControlPlaneConfig};
use kubernetes_storage::core::config::AppConfig;
use kubernetes_storage::core::domain::{AccessMode, VolumeSpec};
use kubernetes_storage::core::error::AppError;
use kubernetes_storage::core::ids::{NodeId, ReplicaId, VolumeId};
use kubernetes_storage::engine::{PoolEngine, PoolOptions, VersionedRead, VersionedWrite};
use kubernetes_storage::nbd::backend::{BlockBackend, ReplicatedBlockBackend, errno_for};
use kubernetes_storage::nbd::protocol::NBD_ERR_EIO;
use kubernetes_storage::nbd::route::{
    InProcessRouteSource, RouteCache, VolumeRoute, VolumeRouteSource,
};
use kubernetes_storage::observability::Metrics;
use kubernetes_storage::proto::ksp::{
    AgentHealthResponse, CreateReplicaRequest, DeleteReplicaRequest, DeleteReplicaResponse,
    ExpandReplicaRequest, ListReplicasRequest, ListReplicasResponse, NodeInventory,
    ReadBlocksRequest, ReadBlocksResponse, RegisterNodeRequest, ReplicaDescriptor,
    ReplicaStatusRequest, ReplicaStatusResponse, SetLeaseRequest, SetLeaseResponse,
    WriteBlocksRequest, WriteBlocksResponse,
};
use kubernetes_storage::replication::{
    InProcessLeaseProvider, LeaseProvider, ReplicaTarget, ReplicationCoordinator,
};

const MIB: u64 = 1024 * 1024;
const BLOCK: usize = 4096;

struct TestNode {
    _dir: tempfile::TempDir,
    service: Arc<AgentService>,
    agent: Arc<dyn AgentApi>,
}

fn make_node(name: &str) -> TestNode {
    let dir = tempfile::tempdir().unwrap();
    let pool_dir = dir.path().join("pool");
    let engine = Arc::new(
        PoolEngine::create(
            &pool_dir,
            PoolOptions {
                pool_id: format!("pool-{name}"),
                node_name: name.to_string(),
                capacity_bytes: 16 * MIB,
                extent_size_bytes: 4 * MIB,
            },
        )
        .unwrap(),
    );
    let config = AppConfig {
        node_name: name.to_string(),
        ..Default::default()
    };
    let service = Arc::new(AgentService::new(
        &config,
        &pool_dir,
        engine,
        Arc::new(Metrics::new()),
    ));
    TestNode {
        _dir: dir,
        agent: Arc::new(InProcessAgent::new(Arc::clone(&service))),
        service,
    }
}

fn target(node: &TestNode, node_name: &str, replica_id: &str) -> ReplicaTarget {
    ReplicaTarget {
        node_id: NodeId::new(node_name).unwrap(),
        replica_id: ReplicaId::new(replica_id).unwrap(),
        agent: Arc::clone(&node.agent),
    }
}

fn spec(rf: u32) -> VolumeSpec {
    VolumeSpec {
        size_bytes: 2 * MIB,
        replication_factor: rf,
        storage_class: "standard".into(),
        access_mode: AccessMode::SingleNodeWriter,
        filesystem_type: "ext4".into(),
        allowed_nodes: Vec::new(),
    }
}

async fn register_node(control: &ControlPlane, name: &str, agent: Arc<dyn AgentApi>) {
    control
        .register_node(RegisterNodeRequest {
            node_name: name.to_string(),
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
    control.register_agent(NodeId::new(name).unwrap(), agent);
}

async fn cluster(node_count: usize, lease_ttl_ms: u64) -> (Vec<TestNode>, Arc<ControlPlane>) {
    let nodes: Vec<TestNode> = (0..node_count)
        .map(|index| make_node(&format!("node-{index}")))
        .collect();
    let control = Arc::new(
        ControlPlane::new(
            None,
            ControlPlaneConfig {
                lease_ttl_ms,
                ..Default::default()
            },
            Arc::new(Metrics::new()),
        )
        .unwrap(),
    );
    for (index, node) in nodes.iter().enumerate() {
        register_node(&control, &format!("node-{index}"), Arc::clone(&node.agent)).await;
    }
    (nodes, control)
}

async fn create_replicas(targets: &[ReplicaTarget], volume: &str, size: u64, epoch: u64) {
    for target in targets {
        target
            .agent
            .create_replica(CreateReplicaRequest {
                volume_id: volume.to_string(),
                replica_id: target.replica_id.to_string(),
                size_bytes: size,
                epoch,
            })
            .await
            .unwrap();
    }
}

async fn install_lease(targets: &[ReplicaTarget], volume: &str, epoch: u64) {
    for target in targets {
        let response = target
            .agent
            .set_lease(SetLeaseRequest {
                volume_id: volume.to_string(),
                epoch,
                owner_node: "node-0".into(),
                lease_id: "lease-1".into(),
                fencing_token: "token-1".into(),
            })
            .await
            .unwrap();
        assert!(response.ok);
    }
}

#[allow(clippy::too_many_arguments)]
fn versioned_read<'a>(
    volume: &'a str,
    epoch: u64,
    min_seq: u64,
    owner_node: &'a str,
    lease_id: &'a str,
    fencing_token: &'a str,
    offset: u64,
    length: usize,
) -> VersionedRead<'a> {
    VersionedRead {
        volume_id: volume,
        epoch,
        min_seq,
        owner_node,
        lease_id,
        fencing_token,
        offset,
        length,
    }
}

fn versioned<'a>(
    volume: &'a str,
    epoch: u64,
    seq: u64,
    request_id: &'a str,
    offset: u64,
    data: &'a [u8],
) -> VersionedWrite<'a> {
    VersionedWrite {
        volume_id: volume,
        epoch,
        seq,
        request_id,
        owner_node: "node-0",
        lease_id: "lease-1",
        fencing_token: "token-1",
        offset,
        data,
    }
}

// ---------------------------------------------------------------------------
// Engine sequence and lease semantics
// ---------------------------------------------------------------------------

#[test]
fn versioned_write_requires_an_installed_lease() {
    let dir = tempfile::tempdir().unwrap();
    let engine = PoolEngine::create(
        dir.path(),
        PoolOptions {
            pool_id: "pool-1".into(),
            node_name: "node-0".into(),
            capacity_bytes: 16 * MIB,
            extent_size_bytes: 4 * MIB,
        },
    )
    .unwrap();
    engine.create_volume("vol-1", 2 * MIB, 1).unwrap();
    let data = vec![1u8; BLOCK];
    let error = engine
        .write_versioned(&versioned("vol-1", 1, 1, "req-1", 0, &data))
        .unwrap_err();
    assert!(error.to_string().contains("no lease"));
}

#[test]
fn versioned_writes_advance_sequence_in_order() {
    let dir = tempfile::tempdir().unwrap();
    let engine = PoolEngine::create(
        dir.path(),
        PoolOptions {
            pool_id: "pool-1".into(),
            node_name: "node-0".into(),
            capacity_bytes: 16 * MIB,
            extent_size_bytes: 4 * MIB,
        },
    )
    .unwrap();
    engine.create_volume("vol-1", 2 * MIB, 1).unwrap();
    assert!(
        engine
            .set_lease("vol-1", 1, "node-0", "lease-1", "token-1")
            .unwrap()
    );
    let first = vec![1u8; BLOCK];
    let second = vec![2u8; BLOCK];
    let stats = engine
        .write_versioned(&versioned("vol-1", 1, 1, "req-1", 0, &first))
        .unwrap();
    assert_eq!(stats.applied_seq, 1);
    let stats = engine
        .write_versioned(&versioned("vol-1", 1, 2, "req-2", BLOCK as u64, &second))
        .unwrap();
    assert_eq!(stats.applied_seq, 2);
    assert_eq!(engine.commit_state("vol-1").unwrap(), (1, 2));
    assert_eq!(engine.read("vol-1", 0, BLOCK).unwrap(), first);
    assert_eq!(engine.read("vol-1", BLOCK as u64, BLOCK).unwrap(), second);
}

#[test]
fn duplicate_sequence_with_same_request_is_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let engine = PoolEngine::create(
        dir.path(),
        PoolOptions {
            pool_id: "pool-1".into(),
            node_name: "node-0".into(),
            capacity_bytes: 16 * MIB,
            extent_size_bytes: 4 * MIB,
        },
    )
    .unwrap();
    engine.create_volume("vol-1", 2 * MIB, 1).unwrap();
    engine
        .set_lease("vol-1", 1, "node-0", "lease-1", "token-1")
        .unwrap();
    let data = vec![7u8; BLOCK];
    engine
        .write_versioned(&versioned("vol-1", 1, 1, "req-1", 0, &data))
        .unwrap();
    let replay = engine
        .write_versioned(&versioned("vol-1", 1, 1, "req-1", 0, &data))
        .unwrap();
    assert_eq!(replay.applied_seq, 1);
    assert_eq!(replay.write.bytes_written, 0);
    assert_eq!(engine.commit_state("vol-1").unwrap(), (1, 1));
}

#[test]
fn duplicate_sequence_with_different_request_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let engine = PoolEngine::create(
        dir.path(),
        PoolOptions {
            pool_id: "pool-1".into(),
            node_name: "node-0".into(),
            capacity_bytes: 16 * MIB,
            extent_size_bytes: 4 * MIB,
        },
    )
    .unwrap();
    engine.create_volume("vol-1", 2 * MIB, 1).unwrap();
    engine
        .set_lease("vol-1", 1, "node-0", "lease-1", "token-1")
        .unwrap();
    let data = vec![7u8; BLOCK];
    engine
        .write_versioned(&versioned("vol-1", 1, 1, "req-1", 0, &data))
        .unwrap();
    let error = engine
        .write_versioned(&versioned("vol-1", 1, 1, "req-other", 0, &data))
        .unwrap_err();
    assert!(error.to_string().contains("duplicate sequence"));
}

#[test]
fn out_of_order_sequence_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let engine = PoolEngine::create(
        dir.path(),
        PoolOptions {
            pool_id: "pool-1".into(),
            node_name: "node-0".into(),
            capacity_bytes: 16 * MIB,
            extent_size_bytes: 4 * MIB,
        },
    )
    .unwrap();
    engine.create_volume("vol-1", 2 * MIB, 1).unwrap();
    engine
        .set_lease("vol-1", 1, "node-0", "lease-1", "token-1")
        .unwrap();
    let data = vec![7u8; BLOCK];
    let error = engine
        .write_versioned(&versioned("vol-1", 1, 2, "req-2", 0, &data))
        .unwrap_err();
    assert!(error.to_string().contains("out-of-order"));
    assert_eq!(engine.commit_state("vol-1").unwrap(), (1, 0));
}

#[test]
fn stale_epoch_versioned_write_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let engine = PoolEngine::create(
        dir.path(),
        PoolOptions {
            pool_id: "pool-1".into(),
            node_name: "node-0".into(),
            capacity_bytes: 16 * MIB,
            extent_size_bytes: 4 * MIB,
        },
    )
    .unwrap();
    engine.create_volume("vol-1", 2 * MIB, 2).unwrap();
    engine
        .set_lease("vol-1", 2, "node-0", "lease-1", "token-1")
        .unwrap();
    let data = vec![7u8; BLOCK];
    let error = engine
        .write_versioned(&versioned("vol-1", 1, 1, "req-1", 0, &data))
        .unwrap_err();
    assert!(error.to_string().contains("stale epoch"));
}

#[test]
fn wrong_fencing_token_is_rejected_on_write_and_read() {
    let dir = tempfile::tempdir().unwrap();
    let engine = PoolEngine::create(
        dir.path(),
        PoolOptions {
            pool_id: "pool-1".into(),
            node_name: "node-0".into(),
            capacity_bytes: 16 * MIB,
            extent_size_bytes: 4 * MIB,
        },
    )
    .unwrap();
    engine.create_volume("vol-1", 2 * MIB, 1).unwrap();
    engine
        .set_lease("vol-1", 1, "node-0", "lease-1", "token-1")
        .unwrap();
    let data = vec![7u8; BLOCK];
    let mut bad = versioned("vol-1", 1, 1, "req-1", 0, &data);
    bad.fencing_token = "wrong-token";
    let error = engine.write_versioned(&bad).unwrap_err();
    assert!(matches!(error, AppError::PermissionDenied(_)));

    let error = engine
        .read_versioned(&versioned_read(
            "vol-1",
            1,
            0,
            "node-0",
            "lease-1",
            "wrong-token",
            0,
            BLOCK,
        ))
        .unwrap_err();
    assert!(matches!(error, AppError::PermissionDenied(_)));
}

#[test]
fn wrong_owner_or_lease_id_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let engine = PoolEngine::create(
        dir.path(),
        PoolOptions {
            pool_id: "pool-1".into(),
            node_name: "node-0".into(),
            capacity_bytes: 16 * MIB,
            extent_size_bytes: 4 * MIB,
        },
    )
    .unwrap();
    engine.create_volume("vol-1", 2 * MIB, 1).unwrap();
    engine
        .set_lease("vol-1", 1, "node-0", "lease-1", "token-1")
        .unwrap();
    let data = vec![7u8; BLOCK];
    let mut wrong_owner = versioned("vol-1", 1, 1, "req-1", 0, &data);
    wrong_owner.owner_node = "node-1";
    assert!(matches!(
        engine.write_versioned(&wrong_owner).unwrap_err(),
        AppError::PermissionDenied(_)
    ));
    let mut wrong_lease = versioned("vol-1", 1, 1, "req-1", 0, &data);
    wrong_lease.lease_id = "lease-other";
    assert!(matches!(
        engine.write_versioned(&wrong_lease).unwrap_err(),
        AppError::PermissionDenied(_)
    ));
}

#[test]
fn lease_install_at_higher_epoch_fences_old_writer() {
    let dir = tempfile::tempdir().unwrap();
    let engine = PoolEngine::create(
        dir.path(),
        PoolOptions {
            pool_id: "pool-1".into(),
            node_name: "node-0".into(),
            capacity_bytes: 16 * MIB,
            extent_size_bytes: 4 * MIB,
        },
    )
    .unwrap();
    engine.create_volume("vol-1", 2 * MIB, 1).unwrap();
    engine
        .set_lease("vol-1", 1, "node-0", "lease-1", "token-1")
        .unwrap();
    let data = vec![1u8; BLOCK];
    engine
        .write_versioned(&versioned("vol-1", 1, 1, "req-1", 0, &data))
        .unwrap();
    assert!(
        engine
            .set_lease("vol-1", 2, "node-1", "lease-2", "token-2")
            .unwrap()
    );
    let error = engine
        .write_versioned(&versioned("vol-1", 1, 2, "req-2", 0, &data))
        .unwrap_err();
    assert!(error.to_string().contains("stale epoch"));
    // The new epoch starts a fresh sequence space.
    let mut new_write = versioned("vol-1", 2, 1, "req-new", 0, &data);
    new_write.owner_node = "node-1";
    new_write.lease_id = "lease-2";
    new_write.fencing_token = "token-2";
    assert_eq!(engine.write_versioned(&new_write).unwrap().applied_seq, 1);
}

#[test]
fn conflicting_lease_identity_at_same_epoch_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let engine = PoolEngine::create(
        dir.path(),
        PoolOptions {
            pool_id: "pool-1".into(),
            node_name: "node-0".into(),
            capacity_bytes: 16 * MIB,
            extent_size_bytes: 4 * MIB,
        },
    )
    .unwrap();
    engine.create_volume("vol-1", 2 * MIB, 1).unwrap();
    assert!(
        engine
            .set_lease("vol-1", 1, "node-0", "lease-1", "token-1")
            .unwrap()
    );
    assert!(
        !engine
            .set_lease("vol-1", 1, "node-1", "lease-2", "token-2")
            .unwrap()
    );
    assert!(
        engine
            .set_lease("vol-1", 1, "node-0", "lease-1", "token-1")
            .unwrap()
    );
}

#[test]
fn stale_lease_epoch_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let engine = PoolEngine::create(
        dir.path(),
        PoolOptions {
            pool_id: "pool-1".into(),
            node_name: "node-0".into(),
            capacity_bytes: 16 * MIB,
            extent_size_bytes: 4 * MIB,
        },
    )
    .unwrap();
    engine.create_volume("vol-1", 2 * MIB, 3).unwrap();
    assert!(
        !engine
            .set_lease("vol-1", 2, "node-0", "lease-1", "token-1")
            .unwrap()
    );
}

#[test]
fn sequence_and_lease_survive_engine_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let pool_dir = dir.path().join("pool");
    {
        let engine = PoolEngine::create(
            &pool_dir,
            PoolOptions {
                pool_id: "pool-1".into(),
                node_name: "node-0".into(),
                capacity_bytes: 16 * MIB,
                extent_size_bytes: 4 * MIB,
            },
        )
        .unwrap();
        engine.create_volume("vol-1", 2 * MIB, 1).unwrap();
        engine
            .set_lease("vol-1", 1, "node-0", "lease-1", "token-1")
            .unwrap();
        let data = vec![9u8; BLOCK];
        engine
            .write_versioned(&versioned("vol-1", 1, 1, "req-1", 0, &data))
            .unwrap();
    }
    let engine = PoolEngine::open(&pool_dir).unwrap();
    assert_eq!(engine.commit_state("vol-1").unwrap(), (1, 1));
    let lease = engine.lease_state("vol-1").unwrap().unwrap();
    assert_eq!(lease.lease_id, "lease-1");
    assert_eq!(lease.fencing_token, "token-1");
    // Duplicate replay after reopen is still idempotent.
    let data = vec![9u8; BLOCK];
    let replay = engine
        .write_versioned(&versioned("vol-1", 1, 1, "req-1", 0, &data))
        .unwrap();
    assert_eq!(replay.applied_seq, 1);
}

#[test]
fn versioned_read_rejects_stale_and_future_epochs() {
    let dir = tempfile::tempdir().unwrap();
    let engine = PoolEngine::create(
        dir.path(),
        PoolOptions {
            pool_id: "pool-1".into(),
            node_name: "node-0".into(),
            capacity_bytes: 16 * MIB,
            extent_size_bytes: 4 * MIB,
        },
    )
    .unwrap();
    engine.create_volume("vol-1", 2 * MIB, 2).unwrap();
    engine
        .set_lease("vol-1", 2, "node-0", "lease-1", "token-1")
        .unwrap();
    let stale = engine
        .read_versioned(&versioned_read(
            "vol-1", 1, 0, "node-0", "lease-1", "token-1", 0, BLOCK,
        ))
        .unwrap_err();
    assert!(stale.to_string().contains("stale read epoch"));
    let future = engine
        .read_versioned(&versioned_read(
            "vol-1", 3, 0, "node-0", "lease-1", "token-1", 0, BLOCK,
        ))
        .unwrap_err();
    assert!(future.to_string().contains("not installed"));
}

#[test]
fn versioned_read_returns_epoch_and_applied_sequence() {
    let dir = tempfile::tempdir().unwrap();
    let engine = PoolEngine::create(
        dir.path(),
        PoolOptions {
            pool_id: "pool-1".into(),
            node_name: "node-0".into(),
            capacity_bytes: 16 * MIB,
            extent_size_bytes: 4 * MIB,
        },
    )
    .unwrap();
    engine.create_volume("vol-1", 2 * MIB, 1).unwrap();
    engine
        .set_lease("vol-1", 1, "node-0", "lease-1", "token-1")
        .unwrap();
    let data = vec![4u8; BLOCK];
    engine
        .write_versioned(&versioned("vol-1", 1, 1, "req-1", 0, &data))
        .unwrap();
    let result = engine
        .read_versioned(&versioned_read(
            "vol-1", 1, 1, "node-0", "lease-1", "token-1", 0, BLOCK,
        ))
        .unwrap();
    assert_eq!(result.data, data);
    assert_eq!(result.epoch, 1);
    assert_eq!(result.applied_seq, 1);
}

// ---------------------------------------------------------------------------
// Coordinator: versioned writes, quorum reads, committed sequence
// ---------------------------------------------------------------------------

#[tokio::test]
async fn versioned_write_requires_quorum_and_advances_sequence() {
    let nodes = vec![
        make_node("node-0"),
        make_node("node-1"),
        make_node("node-2"),
    ];
    let targets: Vec<ReplicaTarget> = nodes
        .iter()
        .enumerate()
        .map(|(i, node)| target(node, &format!("node-{i}"), &format!("rep-{i}")))
        .collect();
    create_replicas(&targets, "vol-1", 2 * MIB, 1).await;
    install_lease(&targets, "vol-1", 1).await;
    let coordinator = ReplicationCoordinator::new(Arc::new(Metrics::new()));
    let volume = VolumeId::new("vol-1").unwrap();
    let data = vec![0x5a; BLOCK];
    let outcome = coordinator
        .write_versioned(
            &volume,
            1,
            1,
            "req-1",
            "node-0",
            "lease-1",
            "token-1",
            3,
            &targets,
            0,
            data.clone(),
        )
        .await
        .unwrap();
    assert_eq!(outcome.acknowledged, 3);
    assert_eq!(outcome.required, 2);
    for node in &nodes {
        assert_eq!(node.service.engine().commit_state("vol-1").unwrap(), (1, 1));
        assert_eq!(node.service.engine().read("vol-1", 0, BLOCK).unwrap(), data);
    }
}

#[tokio::test]
async fn versioned_write_below_quorum_fails() {
    let nodes = [
        make_node("node-0"),
        make_node("node-1"),
        make_node("node-2"),
    ];
    let targets: Vec<ReplicaTarget> = nodes
        .iter()
        .enumerate()
        .map(|(i, node)| target(node, &format!("node-{i}"), &format!("rep-{i}")))
        .collect();
    create_replicas(&targets[..1], "vol-1", 2 * MIB, 1).await;
    install_lease(&targets[..1], "vol-1", 1).await;
    let coordinator = ReplicationCoordinator::new(Arc::new(Metrics::new()));
    let volume = VolumeId::new("vol-1").unwrap();
    let error = coordinator
        .write_versioned(
            &volume,
            1,
            1,
            "req-1",
            "node-0",
            "lease-1",
            "token-1",
            3,
            &targets,
            0,
            vec![1u8; BLOCK],
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("below quorum"));
}

#[tokio::test]
async fn versioned_write_reports_out_of_order_replica() {
    let nodes = [
        make_node("node-0"),
        make_node("node-1"),
        make_node("node-2"),
    ];
    let targets: Vec<ReplicaTarget> = nodes
        .iter()
        .enumerate()
        .map(|(i, node)| target(node, &format!("node-{i}"), &format!("rep-{i}")))
        .collect();
    create_replicas(&targets, "vol-1", 2 * MIB, 1).await;
    install_lease(&targets, "vol-1", 1).await;
    let coordinator = ReplicationCoordinator::new(Arc::new(Metrics::new()));
    let volume = VolumeId::new("vol-1").unwrap();
    let error = coordinator
        .write_versioned(
            &volume,
            1,
            2,
            "req-2",
            "node-0",
            "lease-1",
            "token-1",
            3,
            &targets,
            0,
            vec![1u8; BLOCK],
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("below quorum"));
}

#[tokio::test]
async fn versioned_write_reports_stale_epoch_replicas() {
    let nodes = [
        make_node("node-0"),
        make_node("node-1"),
        make_node("node-2"),
    ];
    let targets: Vec<ReplicaTarget> = nodes
        .iter()
        .enumerate()
        .map(|(i, node)| target(node, &format!("node-{i}"), &format!("rep-{i}")))
        .collect();
    create_replicas(&targets, "vol-1", 2 * MIB, 2).await;
    install_lease(&targets, "vol-1", 2).await;
    let coordinator = ReplicationCoordinator::new(Arc::new(Metrics::new()));
    let volume = VolumeId::new("vol-1").unwrap();
    let error = coordinator
        .write_versioned(
            &volume,
            1,
            1,
            "req-1",
            "node-0",
            "lease-1",
            "token-1",
            3,
            &targets,
            0,
            vec![1u8; BLOCK],
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("below quorum"));
}

#[tokio::test]
async fn quorum_read_returns_majority_data() {
    let nodes = [
        make_node("node-0"),
        make_node("node-1"),
        make_node("node-2"),
    ];
    let targets: Vec<ReplicaTarget> = nodes
        .iter()
        .enumerate()
        .map(|(i, node)| target(node, &format!("node-{i}"), &format!("rep-{i}")))
        .collect();
    create_replicas(&targets, "vol-1", 2 * MIB, 1).await;
    install_lease(&targets, "vol-1", 1).await;
    let coordinator = ReplicationCoordinator::new(Arc::new(Metrics::new()));
    let volume = VolumeId::new("vol-1").unwrap();
    let data = vec![0x33; BLOCK];
    coordinator
        .write_versioned(
            &volume,
            1,
            1,
            "req-1",
            "node-0",
            "lease-1",
            "token-1",
            3,
            &targets,
            0,
            data.clone(),
        )
        .await
        .unwrap();
    let read = coordinator
        .read_quorum(
            &volume,
            1,
            1,
            "node-0",
            "lease-1",
            "token-1",
            2,
            &targets,
            0,
            BLOCK as u32,
        )
        .await
        .unwrap();
    assert_eq!(read, data);
}

#[tokio::test]
async fn quorum_read_rejects_divergent_data() {
    let nodes = [
        make_node("node-0"),
        make_node("node-1"),
        make_node("node-2"),
    ];
    let targets: Vec<ReplicaTarget> = nodes
        .iter()
        .enumerate()
        .map(|(i, node)| target(node, &format!("node-{i}"), &format!("rep-{i}")))
        .collect();
    create_replicas(&targets, "vol-1", 2 * MIB, 1).await;
    install_lease(&targets, "vol-1", 1).await;
    let coordinator = ReplicationCoordinator::new(Arc::new(Metrics::new()));
    let volume = VolumeId::new("vol-1").unwrap();
    let data = vec![0x33; BLOCK];
    coordinator
        .write_versioned(
            &volume,
            1,
            1,
            "req-1",
            "node-0",
            "lease-1",
            "token-1",
            3,
            &targets,
            0,
            data.clone(),
        )
        .await
        .unwrap();
    // Corrupt one replica's data behind the engine's back so its checksum
    // fails; the other two still agree and form a quorum.
    let path =
        kubernetes_storage::engine::pool::volume_data_path(nodes[0].service.pool_dir(), "vol-1");
    std::fs::write(&path, vec![0u8; 2 * MIB as usize]).unwrap();
    let read = coordinator
        .read_quorum(
            &volume,
            1,
            1,
            "node-0",
            "lease-1",
            "token-1",
            2,
            &targets,
            0,
            BLOCK as u32,
        )
        .await
        .unwrap();
    assert_eq!(read, data);

    // Now make the two remaining replicas disagree by writing different data
    // directly to one engine at the same sequence state.
    let other = vec![0x44; BLOCK];
    nodes[1].service.engine().write("vol-1", 0, &other).unwrap();
    let error = coordinator
        .read_quorum(
            &volume,
            1,
            1,
            "node-0",
            "lease-1",
            "token-1",
            2,
            &targets,
            0,
            BLOCK as u32,
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("divergent") || error.to_string().contains("quorum"));
}

#[tokio::test]
async fn quorum_read_rejects_stale_applied_sequence() {
    let nodes = [
        make_node("node-0"),
        make_node("node-1"),
        make_node("node-2"),
    ];
    let targets: Vec<ReplicaTarget> = nodes
        .iter()
        .enumerate()
        .map(|(i, node)| target(node, &format!("node-{i}"), &format!("rep-{i}")))
        .collect();
    create_replicas(&targets, "vol-1", 2 * MIB, 1).await;
    install_lease(&targets, "vol-1", 1).await;
    let coordinator = ReplicationCoordinator::new(Arc::new(Metrics::new()));
    let volume = VolumeId::new("vol-1").unwrap();
    coordinator
        .write_versioned(
            &volume,
            1,
            1,
            "req-1",
            "node-0",
            "lease-1",
            "token-1",
            3,
            &targets,
            0,
            vec![1u8; BLOCK],
        )
        .await
        .unwrap();
    // Ask for a sequence that no replica has applied.
    let error = coordinator
        .read_quorum(
            &volume,
            1,
            2,
            "node-0",
            "lease-1",
            "token-1",
            2,
            &targets,
            0,
            BLOCK as u32,
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("quorum read"));
}

#[tokio::test]
async fn quorum_read_rejects_wrong_epoch() {
    let nodes = [
        make_node("node-0"),
        make_node("node-1"),
        make_node("node-2"),
    ];
    let targets: Vec<ReplicaTarget> = nodes
        .iter()
        .enumerate()
        .map(|(i, node)| target(node, &format!("node-{i}"), &format!("rep-{i}")))
        .collect();
    create_replicas(&targets, "vol-1", 2 * MIB, 2).await;
    install_lease(&targets, "vol-1", 2).await;
    let coordinator = ReplicationCoordinator::new(Arc::new(Metrics::new()));
    let volume = VolumeId::new("vol-1").unwrap();
    let error = coordinator
        .read_quorum(
            &volume,
            1,
            0,
            "node-0",
            "lease-1",
            "token-1",
            2,
            &targets,
            0,
            BLOCK as u32,
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("quorum read"));
}

#[tokio::test]
async fn committed_sequence_requires_quorum_agreement() {
    let nodes = [
        make_node("node-0"),
        make_node("node-1"),
        make_node("node-2"),
    ];
    let targets: Vec<ReplicaTarget> = nodes
        .iter()
        .enumerate()
        .map(|(i, node)| target(node, &format!("node-{i}"), &format!("rep-{i}")))
        .collect();
    create_replicas(&targets, "vol-1", 2 * MIB, 1).await;
    install_lease(&targets, "vol-1", 1).await;
    let coordinator = ReplicationCoordinator::new(Arc::new(Metrics::new()));
    let volume = VolumeId::new("vol-1").unwrap();
    coordinator
        .write_versioned(
            &volume,
            1,
            1,
            "req-1",
            "node-0",
            "lease-1",
            "token-1",
            3,
            &targets,
            0,
            vec![1u8; BLOCK],
        )
        .await
        .unwrap();
    let seq = coordinator
        .committed_sequence(&volume, 1, 2, &targets)
        .await
        .unwrap();
    assert_eq!(seq, 1);
    // Only one target cannot form a quorum of two.
    let error = coordinator
        .committed_sequence(&volume, 1, 2, &targets[..1])
        .await
        .unwrap_err();
    assert!(error.to_string().contains("committed sequence"));
}

#[tokio::test]
async fn set_lease_replicas_installs_on_all_targets() {
    let nodes = vec![
        make_node("node-0"),
        make_node("node-1"),
        make_node("node-2"),
    ];
    let targets: Vec<ReplicaTarget> = nodes
        .iter()
        .enumerate()
        .map(|(i, node)| target(node, &format!("node-{i}"), &format!("rep-{i}")))
        .collect();
    create_replicas(&targets, "vol-1", 2 * MIB, 1).await;
    let coordinator = ReplicationCoordinator::new(Arc::new(Metrics::new()));
    let volume = VolumeId::new("vol-1").unwrap();
    let (acked, failures) = coordinator
        .set_lease_replicas(&volume, 1, "node-0", "lease-1", "token-1", &targets)
        .await;
    assert_eq!(acked, 3);
    assert!(failures.is_empty());
    for node in &nodes {
        let lease = node.service.engine().lease_state("vol-1").unwrap().unwrap();
        assert_eq!(lease.lease_id, "lease-1");
        assert_eq!(lease.fencing_token, "token-1");
    }
}

// ---------------------------------------------------------------------------
// Control plane leases
// ---------------------------------------------------------------------------

#[tokio::test]
async fn acquire_lease_grants_and_bumps_epoch() {
    let (_nodes, control) = cluster(3, 5_000).await;
    let volume = control.create_volume("data", spec(3)).await.unwrap();
    let lease = control
        .acquire_lease(volume.id.as_str(), "node-0", "req-1")
        .await
        .unwrap();
    assert_eq!(lease.owner_node, "node-0");
    assert!(lease.epoch > volume.epoch);
    assert!(!lease.lease_id.is_empty());
    assert!(lease.fencing_token.contains(&lease.epoch.to_string()));
    let updated = control
        .get_volume(volume.id.as_str())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(updated.epoch, lease.epoch);
}

#[tokio::test]
async fn acquire_lease_is_idempotent_for_same_request() {
    let (_nodes, control) = cluster(3, 5_000).await;
    let volume = control.create_volume("data", spec(3)).await.unwrap();
    let first = control
        .acquire_lease(volume.id.as_str(), "node-0", "req-1")
        .await
        .unwrap();
    let second = control
        .acquire_lease(volume.id.as_str(), "node-0", "req-1")
        .await
        .unwrap();
    assert_eq!(first, second);
}

#[tokio::test]
async fn second_node_cannot_acquire_active_lease() {
    let (_nodes, control) = cluster(3, 5_000).await;
    let volume = control.create_volume("data", spec(3)).await.unwrap();
    control
        .acquire_lease(volume.id.as_str(), "node-0", "req-1")
        .await
        .unwrap();
    let error = control
        .acquire_lease(volume.id.as_str(), "node-1", "req-2")
        .await
        .unwrap_err();
    assert!(error.to_string().contains("held by"));
}

#[tokio::test]
async fn lease_renew_extends_expiry_and_checks_identity() {
    let (_nodes, control) = cluster(3, 5_000).await;
    let volume = control.create_volume("data", spec(3)).await.unwrap();
    let lease = control
        .acquire_lease(volume.id.as_str(), "node-0", "req-1")
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    let renewed = control
        .renew_lease(volume.id.as_str(), "node-0", &lease.lease_id, 0)
        .await
        .unwrap();
    assert!(renewed.expires_at_ms >= lease.expires_at_ms);
    let error = control
        .renew_lease(volume.id.as_str(), "node-1", &lease.lease_id, 0)
        .await
        .unwrap_err();
    assert!(matches!(error, AppError::PermissionDenied(_)));
}

#[tokio::test]
async fn expired_lease_cannot_be_renewed() {
    let (_nodes, control) = cluster(3, 30).await;
    let volume = control.create_volume("data", spec(3)).await.unwrap();
    let lease = control
        .acquire_lease(volume.id.as_str(), "node-0", "req-1")
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(60)).await;
    let error = control
        .renew_lease(volume.id.as_str(), "node-0", &lease.lease_id, 0)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("expired"));
    assert!(
        control
            .get_lease(volume.id.as_str())
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn lease_expiry_allows_new_owner_at_higher_epoch() {
    let (_nodes, control) = cluster(3, 30).await;
    let volume = control.create_volume("data", spec(3)).await.unwrap();
    let first = control
        .acquire_lease(volume.id.as_str(), "node-0", "req-1")
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(60)).await;
    let second = control
        .acquire_lease(volume.id.as_str(), "node-1", "req-2")
        .await
        .unwrap();
    assert_eq!(second.owner_node, "node-1");
    assert!(second.epoch > first.epoch);
    assert_ne!(second.lease_id, first.lease_id);
}

#[tokio::test]
async fn release_lease_allows_new_owner_at_higher_epoch() {
    let (_nodes, control) = cluster(3, 5_000).await;
    let volume = control.create_volume("data", spec(3)).await.unwrap();
    let first = control
        .acquire_lease(volume.id.as_str(), "node-0", "req-1")
        .await
        .unwrap();
    let error = control
        .release_lease(volume.id.as_str(), "node-1", &first.lease_id)
        .await
        .unwrap_err();
    assert!(matches!(error, AppError::PermissionDenied(_)));
    control
        .release_lease(volume.id.as_str(), "node-0", &first.lease_id)
        .await
        .unwrap();
    let second = control
        .acquire_lease(volume.id.as_str(), "node-1", "req-2")
        .await
        .unwrap();
    assert!(second.epoch > first.epoch);
}

#[tokio::test]
async fn lease_install_requires_quorum() {
    let (nodes, control) = cluster(3, 5_000).await;
    let volume = control.create_volume("data", spec(3)).await.unwrap();
    // Replace two agents with failing transports so the lease cannot reach a
    // quorum of two replicas.
    for index in [1usize, 2] {
        control.register_agent(
            NodeId::new(format!("node-{index}")).unwrap(),
            Arc::new(FailingAgent {
                inner: Arc::clone(&nodes[index].agent),
                fail_writes: true,
                fail_status: false,
            }),
        );
    }
    let error = control
        .acquire_lease(volume.id.as_str(), "node-0", "req-1")
        .await
        .unwrap_err();
    assert!(error.to_string().contains("below quorum"));
    assert!(
        control
            .get_lease(volume.id.as_str())
            .await
            .unwrap()
            .is_none()
    );
}

// ---------------------------------------------------------------------------
// Rebuild fencing and sequence rules
// ---------------------------------------------------------------------------

async fn mark_one_node_offline(control: &ControlPlane, dead: &str) {
    assert!(
        control.mark_node_offline(dead).await.unwrap(),
        "{dead} must transition offline"
    );
}

#[tokio::test]
async fn rebuild_is_refused_while_lease_is_active() {
    let (_nodes, control) = cluster(4, 5_000).await;
    let volume = control.create_volume("data", spec(3)).await.unwrap();
    control
        .acquire_lease(volume.id.as_str(), "node-0", "req-1")
        .await
        .unwrap();
    let dead = volume.replicas[0].node_id.to_string();
    mark_one_node_offline(&control, &dead).await;
    let report = control.reconcile().await.unwrap();
    assert!(
        report
            .errors
            .iter()
            .any(|error| error.contains("rebuild refused while lease")),
        "errors: {:?}",
        report.errors
    );
    assert_eq!(report.replicas_rebuilt, 0);
}

#[tokio::test]
async fn rebuild_aborts_when_fence_quorum_fails() {
    let (nodes, control) = cluster(4, 5_000).await;
    let volume = control.create_volume("data", spec(3)).await.unwrap();
    let dead = volume.replicas[0].node_id.to_string();
    let healthy: Vec<String> = volume
        .replicas
        .iter()
        .map(|replica| replica.node_id.to_string())
        .filter(|node| node != &dead)
        .collect();
    // Make one healthy replica reject the fence write.
    let failing_node = &healthy[0];
    let index: usize = failing_node.strip_prefix("node-").unwrap().parse().unwrap();
    control.register_agent(
        NodeId::new(failing_node.clone()).unwrap(),
        Arc::new(FailingAgent {
            inner: Arc::clone(&nodes[index].agent),
            fail_writes: true,
            fail_status: false,
        }),
    );
    mark_one_node_offline(&control, &dead).await;
    let report = control.reconcile().await.unwrap();
    assert!(
        report
            .errors
            .iter()
            .any(|error| error.contains("fence") && error.contains("aborted")),
        "errors: {:?}",
        report.errors
    );
    assert_eq!(report.replicas_rebuilt, 0);
}

#[tokio::test]
async fn rebuild_aborts_without_committed_sequence_quorum() {
    let (nodes, control) = cluster(4, 5_000).await;
    let volume = control.create_volume("data", spec(3)).await.unwrap();
    let dead = volume.replicas[0].node_id.to_string();
    let healthy: Vec<String> = volume
        .replicas
        .iter()
        .map(|replica| replica.node_id.to_string())
        .filter(|node| node != &dead)
        .collect();
    // One healthy replica reports a different applied sequence, so no
    // sequence has two votes.
    let odd_node = &healthy[0];
    let index: usize = odd_node.strip_prefix("node-").unwrap().parse().unwrap();
    control.register_agent(
        NodeId::new(odd_node.clone()).unwrap(),
        Arc::new(FailingAgent {
            inner: Arc::clone(&nodes[index].agent),
            fail_writes: false,
            fail_status: true,
        }),
    );
    mark_one_node_offline(&control, &dead).await;
    let report = control.reconcile().await.unwrap();
    assert!(
        report
            .errors
            .iter()
            .any(|error| error.contains("committed sequence")),
        "errors: {:?}",
        report.errors
    );
    assert_eq!(report.replicas_rebuilt, 0);
}

#[tokio::test]
async fn rebuild_sources_from_fence_acked_replica_at_committed_sequence() {
    let (nodes, control) = cluster(4, 30).await;
    let volume = control.create_volume("data", spec(3)).await.unwrap();
    let lease = control
        .acquire_lease(volume.id.as_str(), "node-0", "req-1")
        .await
        .unwrap();
    let data = vec![0x77; BLOCK];
    // Write sequence 1 directly to every replica using the lease identity.
    for replica in &volume.replicas {
        let node = nodes
            .iter()
            .find(|node| node.service.node_name() == replica.node_id.as_str())
            .unwrap();
        let response = node
            .agent
            .write_blocks(WriteBlocksRequest {
                volume_id: volume.id.to_string(),
                replica_id: replica.id.to_string(),
                epoch: lease.epoch,
                offset: 0,
                data: data.clone(),
                seq: 1,
                request_id: "req-seq-1".into(),
                owner_node: "node-0".into(),
                lease_id: lease.lease_id.clone(),
                fencing_token: lease.fencing_token.clone(),
            })
            .await
            .unwrap();
        assert!(response.ok, "{}", response.error);
    }
    // Let the lease expire without renewing; the data and sequence remain.
    tokio::time::sleep(Duration::from_millis(60)).await;
    let dead = volume.replicas[0].node_id.to_string();
    mark_one_node_offline(&control, &dead).await;
    let report = control.reconcile().await.unwrap();
    assert_eq!(report.replicas_rebuilt, 1, "errors: {:?}", report.errors);
    assert_eq!(report.volumes_recovered, 1);

    let recovered = control
        .get_volume(volume.id.as_str())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(recovered.healthy_replicas(), 3);
    assert!(recovered.epoch > lease.epoch);
    for replica in &recovered.replicas {
        assert_eq!(replica.epoch, recovered.epoch);
        let node = nodes
            .iter()
            .find(|node| node.service.node_name() == replica.node_id.as_str())
            .unwrap();
        assert_eq!(
            node.service
                .engine()
                .read(volume.id.as_str(), 0, BLOCK)
                .unwrap(),
            data
        );
        assert_eq!(
            node.service
                .engine()
                .commit_state(volume.id.as_str())
                .unwrap(),
            (recovered.epoch, 0)
        );
    }
}

// ---------------------------------------------------------------------------
// Lease-aware NBD backend
// ---------------------------------------------------------------------------

async fn leased_backend(
    control: Arc<ControlPlane>,
    nodes: &[TestNode],
    volume_id: &str,
    node_name: &str,
    renew_interval: Duration,
) -> Arc<dyn BlockBackend> {
    let agents: Vec<(NodeId, Arc<dyn AgentApi>)> = nodes
        .iter()
        .enumerate()
        .map(|(index, node)| {
            (
                NodeId::new(format!("node-{index}")).unwrap(),
                Arc::clone(&node.agent),
            )
        })
        .collect();
    let source = Arc::new(InProcessRouteSource::new(Arc::clone(&control), agents));
    let route = source.fetch_route(volume_id).await.unwrap();
    let metrics = Arc::new(Metrics::new());
    let cache = Arc::new(RouteCache::new(
        source,
        Duration::from_secs(60),
        Duration::from_secs(2),
        Arc::clone(&metrics),
    ));
    let provider: Arc<dyn LeaseProvider> =
        Arc::new(InProcessLeaseProvider::new(Arc::clone(&control)));
    let backend = ReplicatedBlockBackend::new(
        VolumeId::new(volume_id).unwrap(),
        route,
        cache,
        ReplicationCoordinator::new(Arc::clone(&metrics)),
        Duration::from_secs(1),
        Arc::clone(&metrics),
    )
    .with_lease_provider(provider, node_name, renew_interval);
    Arc::new(backend)
}

#[tokio::test]
async fn leased_nbd_backend_writes_sequences_and_reads_quorum() {
    let (nodes, control) = cluster(3, 5_000).await;
    let volume = control.create_volume("data", spec(3)).await.unwrap();
    let backend = leased_backend(
        Arc::clone(&control),
        &nodes,
        volume.id.as_str(),
        "node-0",
        Duration::from_secs(10),
    )
    .await;
    let data = vec![0x42; BLOCK];
    backend.write(0, &data, true).await.unwrap();
    assert_eq!(backend.read(0, BLOCK).await.unwrap(), data);
    for node in &nodes {
        assert_eq!(
            node.service
                .engine()
                .read(volume.id.as_str(), 0, BLOCK)
                .unwrap(),
            data
        );
        assert_eq!(
            node.service
                .engine()
                .commit_state(volume.id.as_str())
                .unwrap()
                .1,
            1
        );
    }
    backend.flush().await.unwrap();
}

#[tokio::test]
async fn leased_nbd_backend_returns_eio_after_lease_expiry() {
    let (nodes, control) = cluster(3, 30).await;
    let volume = control.create_volume("data", spec(3)).await.unwrap();
    let backend = leased_backend(
        Arc::clone(&control),
        &nodes,
        volume.id.as_str(),
        "node-0",
        Duration::from_secs(10),
    )
    .await;
    backend.write(0, &vec![1u8; BLOCK], false).await.unwrap();
    tokio::time::sleep(Duration::from_millis(60)).await;
    let error = backend
        .write(0, &vec![2u8; BLOCK], false)
        .await
        .unwrap_err();
    assert_eq!(errno_for(&error), NBD_ERR_EIO);
    let error = backend.flush().await.unwrap_err();
    assert_eq!(errno_for(&error), NBD_ERR_EIO);
}

#[tokio::test]
async fn old_owner_cannot_write_after_lease_transfer() {
    let (nodes, control) = cluster(3, 80).await;
    let volume = control.create_volume("data", spec(3)).await.unwrap();
    let old_backend = leased_backend(
        Arc::clone(&control),
        &nodes,
        volume.id.as_str(),
        "node-0",
        Duration::from_secs(10),
    )
    .await;
    old_backend
        .write(0, &vec![1u8; BLOCK], false)
        .await
        .unwrap();
    // Wait for the old lease to expire, then let node-1 take over.
    tokio::time::sleep(Duration::from_millis(120)).await;
    let new_backend = leased_backend(
        Arc::clone(&control),
        &nodes,
        volume.id.as_str(),
        "node-1",
        Duration::from_millis(20),
    )
    .await;
    let new_data = vec![9u8; BLOCK];
    new_backend.write(0, &new_data, true).await.unwrap();
    assert_eq!(new_backend.read(0, BLOCK).await.unwrap(), new_data);

    // The old owner's lease is gone; its write must fail with EIO.
    let error = old_backend
        .write(0, &vec![3u8; BLOCK], false)
        .await
        .unwrap_err();
    assert_eq!(errno_for(&error), NBD_ERR_EIO);
    // The new owner's data is intact.
    assert_eq!(new_backend.read(0, BLOCK).await.unwrap(), new_data);
}

#[tokio::test]
async fn leased_nbd_backend_renews_lease_while_active() {
    let (nodes, control) = cluster(3, 80).await;
    let volume = control.create_volume("data", spec(3)).await.unwrap();
    let backend = leased_backend(
        Arc::clone(&control),
        &nodes,
        volume.id.as_str(),
        "node-0",
        Duration::from_millis(20),
    )
    .await;
    backend.write(0, &vec![1u8; BLOCK], false).await.unwrap();
    tokio::time::sleep(Duration::from_millis(140)).await;
    // Renewal kept the lease alive past the original TTL.
    backend.write(0, &vec![2u8; BLOCK], true).await.unwrap();
    assert_eq!(backend.read(0, BLOCK).await.unwrap(), vec![2u8; BLOCK]);
}

// ---------------------------------------------------------------------------
// Failing agent wrapper
// ---------------------------------------------------------------------------

struct FailingAgent {
    inner: Arc<dyn AgentApi>,
    fail_writes: bool,
    fail_status: bool,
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
        if self.fail_status {
            let mut response = self.inner.replica_status(request).await?;
            response.applied_seq = response.applied_seq.saturating_add(99);
            return Ok(response);
        }
        self.inner.replica_status(request).await
    }
    async fn list_replicas(
        &self,
        request: ListReplicasRequest,
    ) -> Result<ListReplicasResponse, AppError> {
        self.inner.list_replicas(request).await
    }
    async fn set_lease(&self, request: SetLeaseRequest) -> Result<SetLeaseResponse, AppError> {
        if self.fail_writes {
            return Err(AppError::Unavailable("injected lease failure".into()));
        }
        self.inner.set_lease(request).await
    }
}

// Keep the route type used in imports even if a helper changes.
#[allow(dead_code)]
type UnusedRoute = (VolumeRoute, RwLock<()>);
