//! Phase 3, Step 3.3: online resize tests.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use async_trait::async_trait;
use kubernetes_storage::agent::api::{AgentApi, InProcessAgent};
use kubernetes_storage::agent::service::AgentService;
use kubernetes_storage::controlplane::api::ControlApi;
use kubernetes_storage::controlplane::{ControlPlane, ControlPlaneConfig};
use kubernetes_storage::core::config::AppConfig;
use kubernetes_storage::core::domain::{MIB, VolumeSpec};
use kubernetes_storage::core::error::AppError;
use kubernetes_storage::core::ids::NodeId;
use kubernetes_storage::csi::CsiController;
use kubernetes_storage::engine::{PoolEngine, PoolOptions};
use kubernetes_storage::observability::Metrics;
use kubernetes_storage::proto::csi::controller_server::Controller;
use kubernetes_storage::proto::csi::{CapacityRange, ControllerExpandVolumeRequest};
use kubernetes_storage::proto::ksp::{
    AgentHealthResponse, CreateReplicaRequest, DeleteReplicaRequest, DeleteReplicaResponse,
    ExpandReplicaRequest, ListReplicasRequest, ListReplicasResponse, NodeInventory,
    ReadBlocksRequest, ReadBlocksResponse, RegisterNodeRequest, ReplicaDescriptor,
    ReplicaStatusRequest, ReplicaStatusResponse, RollbackExpandReplicaRequest, SetLeaseRequest,
    SetLeaseResponse, WriteBlocksRequest, WriteBlocksResponse,
};

const EXTENT: u64 = 64 * 1024;
const BLOCK: usize = 4096;

fn pattern(seed: u8, len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| seed.wrapping_add((i % 251) as u8))
        .collect()
}

fn engine_in(dir: &std::path::Path, extents: u64) -> PoolEngine {
    PoolEngine::create(
        dir,
        PoolOptions {
            pool_id: "pool-resize".into(),
            node_name: "node-a".into(),
            capacity_bytes: EXTENT * extents,
            extent_size_bytes: EXTENT,
        },
    )
    .unwrap()
}

#[test]
fn expand_engine_volume_keeps_data_and_allows_new_writes() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_in(dir.path(), 32);
    engine.create_volume("vol-1", EXTENT, 1).unwrap();
    let old = pattern(1, 8192);
    engine.write("vol-1", 0, &old).unwrap();
    let expanded = engine.expand_volume("vol-1", EXTENT * 2, 2).unwrap();
    assert_eq!(expanded.size_bytes, EXTENT * 2);
    assert_eq!(expanded.epoch, 2);
    assert_eq!(engine.read("vol-1", 0, 8192).unwrap(), old);
    engine.write("vol-1", EXTENT, &pattern(2, 4096)).unwrap();
    assert_eq!(
        engine.read("vol-1", EXTENT, 4096).unwrap(),
        pattern(2, 4096)
    );
    assert_eq!(engine.read("vol-1", 0, 8192).unwrap(), old);
}

#[test]
fn expand_engine_rejects_shrink_and_bad_sizes() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_in(dir.path(), 32);
    engine.create_volume("vol-1", EXTENT * 2, 1).unwrap();
    // Same size is idempotent.
    let same = engine.expand_volume("vol-1", EXTENT * 2, 1).unwrap();
    assert_eq!(same.size_bytes, EXTENT * 2);
    // Smaller size is a no-op at the engine layer (control plane rejects it).
    let smaller = engine.expand_volume("vol-1", EXTENT, 1).unwrap();
    assert_eq!(smaller.size_bytes, EXTENT * 2);
    assert!(engine.expand_volume("vol-1", 0, 1).is_err());
    assert!(engine.expand_volume("vol-1", 4097, 1).is_err());
    assert!(engine.expand_volume("missing", EXTENT * 2, 1).is_err());
}

#[test]
fn expand_engine_rollback_restores_original_size_and_data() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_in(dir.path(), 32);
    engine.create_volume("vol-1", EXTENT, 1).unwrap();
    let old = pattern(3, 8192);
    engine.write("vol-1", 0, &old).unwrap();
    engine.expand_volume("vol-1", EXTENT * 2, 2).unwrap();
    engine.write("vol-1", EXTENT, &pattern(4, 4096)).unwrap();
    let rolled = engine.rollback_expand_volume("vol-1", EXTENT).unwrap();
    assert_eq!(rolled.size_bytes, EXTENT);
    assert_eq!(engine.read("vol-1", 0, 8192).unwrap(), old);
    // Expanded region is gone.
    assert!(engine.read("vol-1", EXTENT, 4096).is_err());
    // Write inside original size still works.
    engine.write("vol-1", 4096, &pattern(5, 4096)).unwrap();
    assert_eq!(engine.read("vol-1", 4096, 4096).unwrap(), pattern(5, 4096));
}

#[test]
fn expand_engine_is_atomic_when_out_of_space() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_in(dir.path(), 2);
    engine.create_volume("vol-1", EXTENT, 1).unwrap();
    engine.write("vol-1", 0, &pattern(5, 4096)).unwrap();
    // Expand is allowed up to pool capacity; beyond it fails.
    assert!(engine.expand_volume("vol-1", EXTENT * 3, 2).is_err());
    assert_eq!(
        engine.get_volume("vol-1").unwrap().unwrap().size_bytes,
        EXTENT
    );
    assert_eq!(engine.read("vol-1", 0, 4096).unwrap(), pattern(5, 4096));
}

#[test]
fn expanded_volume_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = engine_in(dir.path(), 32);
        engine.create_volume("vol-1", EXTENT, 1).unwrap();
        engine.write("vol-1", 0, &pattern(6, 4096)).unwrap();
        engine.expand_volume("vol-1", EXTENT * 3, 2).unwrap();
        engine
            .write("vol-1", EXTENT * 2, &pattern(7, 4096))
            .unwrap();
    }
    let engine = PoolEngine::open(dir.path()).unwrap();
    let info = engine.get_volume("vol-1").unwrap().unwrap();
    assert_eq!(info.size_bytes, EXTENT * 3);
    assert_eq!(engine.read("vol-1", 0, 4096).unwrap(), pattern(6, 4096));
    assert_eq!(
        engine.read("vol-1", EXTENT * 2, 4096).unwrap(),
        pattern(7, 4096)
    );
}

#[test]
fn concurrent_writes_and_online_resize_do_not_lose_data() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(engine_in(dir.path(), 32));
    engine.create_volume("vol-1", EXTENT, 1).unwrap();
    let writer_engine = Arc::clone(&engine);
    let writer = thread::spawn(move || {
        for i in 0..16u64 {
            writer_engine
                .write("vol-1", i * 4096, &pattern(i as u8, BLOCK))
                .unwrap();
        }
    });
    // Resize while the writer thread is doing I/O.
    let expanded = engine.expand_volume("vol-1", EXTENT * 2, 2).unwrap();
    assert_eq!(expanded.size_bytes, EXTENT * 2);
    writer.join().unwrap();
    for i in 0..16u64 {
        assert_eq!(
            engine.read("vol-1", i * 4096, BLOCK).unwrap(),
            pattern(i as u8, BLOCK)
        );
    }
}

#[test]
fn resize_keeps_existing_snapshots_at_original_size() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_in(dir.path(), 32);
    engine.create_volume("vol-1", EXTENT, 1).unwrap();
    let old = pattern(8, 8192);
    engine.write("vol-1", 0, &old).unwrap();
    let snapshot = engine.create_snapshot("snap-1", "vol-1", 0).unwrap();
    assert_eq!(snapshot.size_bytes, EXTENT);
    engine.expand_volume("vol-1", EXTENT * 2, 2).unwrap();
    engine.write("vol-1", EXTENT, &pattern(9, 4096)).unwrap();
    assert_eq!(engine.read_from_snapshot("snap-1", 0, 8192).unwrap(), old);
    assert_eq!(snapshot.size_bytes, EXTENT);
    assert!(engine.read_from_snapshot("snap-1", EXTENT, 4096).is_err());
    // CoW still works in the original range after expansion.
    engine.write("vol-1", 0, &pattern(10, 4096)).unwrap();
    assert_eq!(engine.read_from_snapshot("snap-1", 0, 8192).unwrap(), old);
}

#[test]
fn resize_preserves_refcount_scrub_cleanliness() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_in(dir.path(), 32);
    engine.create_volume("vol-1", EXTENT, 1).unwrap();
    engine.write("vol-1", 0, &pattern(11, 4096)).unwrap();
    engine.create_snapshot("snap-1", "vol-1", 0).unwrap();
    engine.expand_volume("vol-1", EXTENT * 2, 2).unwrap();
    assert_eq!(engine.scrub_refcounts().unwrap().mismatched_extents, 0);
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

struct ResizeFailAgent {
    inner: Arc<dyn AgentApi>,
    fail_expand: Arc<AtomicBool>,
    fail_rollback: Arc<AtomicBool>,
}

#[async_trait]
impl AgentApi for ResizeFailAgent {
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
        if self.fail_expand.load(Ordering::SeqCst) {
            return Err(AppError::Unavailable("injected expand failure".into()));
        }
        self.inner.expand_replica(request).await
    }
    async fn rollback_expand_replica(
        &self,
        request: RollbackExpandReplicaRequest,
    ) -> Result<ReplicaDescriptor, AppError> {
        if self.fail_rollback.load(Ordering::SeqCst) {
            return Err(AppError::Unavailable("injected rollback failure".into()));
        }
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
}

#[tokio::test]
async fn resize_volume_with_replication_grows_all_replicas() {
    let (nodes, control) = cluster(3, EXTENT * 256).await;
    let volume = control.create_volume("data", volume_spec(3)).await.unwrap();
    let volume_id = volume.id.to_string();
    let old = pattern(12, 8192);
    control
        .write_data(&volume_id, 0, old.clone())
        .await
        .unwrap();
    let expanded = control.expand_volume(&volume_id, 4 * MIB).await.unwrap();
    assert_eq!(expanded.spec.size_bytes, 4 * MIB);
    for replica in &expanded.replicas {
        assert_eq!(replica.size_bytes, 4 * MIB);
        assert!(replica.status.is_available());
    }
    // Data intact on all replicas and new region is usable.
    assert_eq!(control.read_data(&volume_id, 0, 8192).await.unwrap(), old);
    control
        .write_data(&volume_id, 2 * MIB, pattern(13, 4096))
        .await
        .unwrap();
    assert_eq!(
        control.read_data(&volume_id, 2 * MIB, 4096).await.unwrap(),
        pattern(13, 4096)
    );
    for (_, agent) in &nodes {
        let status = agent
            .replica_status(ReplicaStatusRequest {
                volume_id: volume_id.clone(),
                replica_id: "rep".into(),
            })
            .await
            .unwrap();
        assert_eq!(status.replica.unwrap().size_bytes, 4 * MIB);
    }
}

#[tokio::test]
async fn resize_rejects_shrink_and_non_mib_sizes() {
    let (_nodes, control) = cluster(1, EXTENT * 256).await;
    let volume = control.create_volume("data", volume_spec(1)).await.unwrap();
    let id = volume.id.to_string();
    let error = control.expand_volume(&id, MIB).await.unwrap_err();
    assert!(error.to_string().contains("shrink"));
    let error = control.expand_volume(&id, 3 * MIB + 1).await.unwrap_err();
    assert!(error.to_string().contains("multiple of 1 MiB"));
    let error = control.expand_volume(&id, 0).await.unwrap_err();
    assert!(error.to_string().contains("multiple of 1 MiB"));
    // Same size is idempotent.
    let same = control.expand_volume(&id, 2 * MIB).await.unwrap();
    assert_eq!(same.spec.size_bytes, 2 * MIB);
    let _ = control.expand_volume("missing", 4 * MIB).await.unwrap_err();
}

#[tokio::test]
async fn resize_fails_when_capacity_is_insufficient() {
    let (_nodes, control) = cluster(1, EXTENT * 256).await;
    let volume = control.create_volume("data", volume_spec(1)).await.unwrap();
    let id = volume.id.to_string();
    // Re-register the node with 3 MiB capacity: 2 MiB used, 1 MiB free.
    control
        .register_node(RegisterNodeRequest {
            node_name: "node-0".into(),
            address: "inproc://node-0".into(),
            inventory: None,
            storage_capacity_bytes: 3 * MIB,
            pool_dir: String::new(),
            host: String::new(),
            rack: String::new(),
            availability_zone: String::new(),
        })
        .await
        .unwrap();
    let error = control.expand_volume(&id, 4 * MIB).await.unwrap_err();
    assert!(error.to_string().contains("insufficient capacity"));
    assert_eq!(
        control
            .get_volume(&id)
            .await
            .unwrap()
            .unwrap()
            .spec
            .size_bytes,
        2 * MIB
    );
}

#[tokio::test]
async fn resize_rolls_back_all_replicas_when_one_fails() {
    let (nodes, control) = cluster(3, EXTENT * 256).await;
    let fail_flag = Arc::new(AtomicBool::new(true));
    let wrapped = ResizeFailAgent {
        inner: Arc::clone(&nodes[2].1),
        fail_expand: Arc::clone(&fail_flag),
        fail_rollback: Arc::new(AtomicBool::new(false)),
    };
    control.register_agent(NodeId::new("node-2").unwrap(), Arc::new(wrapped));
    let volume = control.create_volume("data", volume_spec(3)).await.unwrap();
    let id = volume.id.to_string();
    let old = pattern(14, 8192);
    control.write_data(&id, 0, old.clone()).await.unwrap();
    let error = control.expand_volume(&id, 4 * MIB).await.unwrap_err();
    assert!(error.to_string().contains("rolled back"));
    let current = control.get_volume(&id).await.unwrap().unwrap();
    assert_eq!(current.spec.size_bytes, 2 * MIB);
    assert_eq!(control.read_data(&id, 0, 8192).await.unwrap(), old);
    // Every replica (including the two that expanded first) is back at 2 MiB.
    for (_, agent) in &nodes {
        let status = agent
            .replica_status(ReplicaStatusRequest {
                volume_id: id.clone(),
                replica_id: "rep".into(),
            })
            .await
            .unwrap();
        assert_eq!(status.replica.unwrap().size_bytes, 2 * MIB);
    }
    // After clearing the injected failure, a retry succeeds.
    fail_flag.store(false, Ordering::SeqCst);
    let expanded = control.expand_volume(&id, 4 * MIB).await.unwrap();
    assert_eq!(expanded.spec.size_bytes, 4 * MIB);
    assert_eq!(control.read_data(&id, 0, 8192).await.unwrap(), old);
}

#[tokio::test]
async fn resize_reports_rollback_failures_and_retry_heals() {
    let (nodes, control) = cluster(3, EXTENT * 256).await;
    // node-0 expands but fails to roll back; node-2 refuses to expand.
    control.register_agent(
        NodeId::new("node-0").unwrap(),
        Arc::new(ResizeFailAgent {
            inner: Arc::clone(&nodes[0].1),
            fail_expand: Arc::new(AtomicBool::new(false)),
            fail_rollback: Arc::new(AtomicBool::new(true)),
        }),
    );
    let fail_expand = Arc::new(AtomicBool::new(true));
    control.register_agent(
        NodeId::new("node-2").unwrap(),
        Arc::new(ResizeFailAgent {
            inner: Arc::clone(&nodes[2].1),
            fail_expand: Arc::clone(&fail_expand),
            fail_rollback: Arc::new(AtomicBool::new(false)),
        }),
    );
    let volume = control.create_volume("data", volume_spec(3)).await.unwrap();
    let id = volume.id.to_string();
    let error = control.expand_volume(&id, 4 * MIB).await.unwrap_err();
    assert!(error.to_string().contains("rollback failed"));
    let current = control.get_volume(&id).await.unwrap().unwrap();
    assert_eq!(current.spec.size_bytes, 2 * MIB);
    let failed = current
        .replicas
        .iter()
        .find(|replica| replica.node_id.as_str() == "node-0")
        .unwrap();
    assert!(failed.error.contains("rollback failed"));
    // node-0 really is still expanded because the rollback was rejected.
    let status = nodes[0]
        .1
        .replica_status(ReplicaStatusRequest {
            volume_id: id.clone(),
            replica_id: "rep".into(),
        })
        .await
        .unwrap();
    assert_eq!(status.replica.unwrap().size_bytes, 4 * MIB);

    // Clearing the expand fault lets a retry converge to the requested size;
    // the stale rollback failure is irrelevant once every replica succeeds.
    fail_expand.store(false, Ordering::SeqCst);
    let expanded = control.expand_volume(&id, 4 * MIB).await.unwrap();
    assert_eq!(expanded.spec.size_bytes, 4 * MIB);
}

#[tokio::test]
async fn resize_is_allowed_while_a_lease_is_active() {
    let (_nodes, control) = cluster(3, EXTENT * 256).await;
    let volume = control.create_volume("data", volume_spec(3)).await.unwrap();
    let id = volume.id.to_string();
    let lease = control
        .acquire_lease(&id, "node-0", "req-resize")
        .await
        .unwrap();
    let expanded = control.expand_volume(&id, 4 * MIB).await.unwrap();
    assert_eq!(expanded.spec.size_bytes, 4 * MIB);
    let still = control.get_lease(&id).await.unwrap().unwrap();
    assert_eq!(still.lease_id, lease.lease_id);
    assert_eq!(still.owner_node, "node-0");
    control
        .release_lease(&id, "node-0", &lease.lease_id)
        .await
        .unwrap();
}

#[tokio::test]
async fn resize_with_active_replicated_writes_keeps_data_intact() {
    let (_nodes, control) = cluster(3, EXTENT * 256).await;
    let volume = control.create_volume("data", volume_spec(3)).await.unwrap();
    let id = volume.id.to_string();
    for i in 0..8u64 {
        control
            .write_data(&id, i * 4096, pattern(i as u8, BLOCK))
            .await
            .unwrap();
    }
    // Resize between writes, then continue writing.
    control.expand_volume(&id, 4 * MIB).await.unwrap();
    control
        .write_data(&id, 2 * MIB, pattern(77, 8192))
        .await
        .unwrap();
    for i in 0..8u64 {
        assert_eq!(
            control
                .read_data(&id, i * 4096, BLOCK as u32)
                .await
                .unwrap(),
            pattern(i as u8, BLOCK)
        );
    }
    assert_eq!(
        control.read_data(&id, 2 * MIB, 8192).await.unwrap(),
        pattern(77, 8192)
    );
}

#[tokio::test]
async fn replicated_resize_with_snapshot_preserves_snapshot() {
    let (_nodes, control) = cluster(3, EXTENT * 256).await;
    let volume = control.create_volume("data", volume_spec(3)).await.unwrap();
    let id = volume.id.to_string();
    control.write_data(&id, 0, pattern(15, 8192)).await.unwrap();
    let snapshot = control.create_snapshot(&id, "snap").await.unwrap();
    control.expand_volume(&id, 4 * MIB).await.unwrap();
    control.write_data(&id, 0, pattern(16, 8192)).await.unwrap();
    let listed = control.list_snapshots(&id).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].snapshot_id, snapshot.snapshot_id);
    assert_eq!(
        control.read_data(&id, 0, 8192).await.unwrap(),
        pattern(16, 8192)
    );
}

#[tokio::test]
async fn csi_controller_expand_updates_replicated_volume() {
    let (_nodes, control) = cluster(3, EXTENT * 256).await;
    let volume = control.create_volume("data", volume_spec(3)).await.unwrap();
    let id = volume.id.to_string();
    let lease = control
        .acquire_lease(&id, "node-1", "req-csi-resize")
        .await
        .unwrap();
    let controller = CsiController::new(
        Arc::clone(&control) as Arc<dyn ControlApi>,
        Arc::new(Metrics::new()),
    );
    let response = controller
        .controller_expand_volume(tonic::Request::new(ControllerExpandVolumeRequest {
            volume_id: id.clone(),
            capacity_range: Some(CapacityRange {
                required_bytes: (3 * MIB + 1) as i64,
                limit_bytes: 0,
            }),
            secrets: Default::default(),
            volume_capability: None,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(response.capacity_bytes, 4 * MIB as i64);
    assert!(response.node_expansion_required);
    assert_eq!(
        control
            .get_volume(&id)
            .await
            .unwrap()
            .unwrap()
            .spec
            .size_bytes,
        4 * MIB
    );
    assert_eq!(
        control.get_lease(&id).await.unwrap().unwrap().lease_id,
        lease.lease_id
    );
}

#[tokio::test]
async fn resize_persists_across_control_plane_restart() {
    let dir = tempfile::tempdir().unwrap();
    let (_node_dir, agent) = make_node("node-a");
    let state_path = dir.path().join("state.bin");
    let volume_id = {
        let control = Arc::new(
            ControlPlane::new(
                Some(state_path.clone()),
                ControlPlaneConfig::default(),
                Arc::new(Metrics::new()),
            )
            .unwrap(),
        );
        control
            .register_node(RegisterNodeRequest {
                node_name: "node-a".into(),
                address: "inproc://node-a".into(),
                inventory: None,
                storage_capacity_bytes: EXTENT * 256,
                pool_dir: String::new(),
                host: String::new(),
                rack: String::new(),
                availability_zone: String::new(),
            })
            .await
            .unwrap();
        control.register_agent(NodeId::new("node-a").unwrap(), Arc::clone(&agent));
        let volume = control.create_volume("data", volume_spec(1)).await.unwrap();
        let id = volume.id.to_string();
        control.write_data(&id, 0, pattern(17, 4096)).await.unwrap();
        control.expand_volume(&id, 4 * MIB).await.unwrap();
        id
    };
    let reopened = ControlPlane::new(
        Some(state_path),
        ControlPlaneConfig::default(),
        Arc::new(Metrics::new()),
    )
    .unwrap();
    let volume = reopened.get_volume(&volume_id).await.unwrap().unwrap();
    assert_eq!(volume.spec.size_bytes, 4 * MIB);
    reopened.register_agent(NodeId::new("node-a").unwrap(), Arc::clone(&agent));
    assert_eq!(
        reopened.read_data(&volume_id, 0, 4096).await.unwrap(),
        pattern(17, 4096)
    );
}

#[tokio::test]
async fn resize_missing_volume_is_not_found() {
    let (_nodes, control) = cluster(1, EXTENT * 256).await;
    let error = control.expand_volume("missing", 4 * MIB).await.unwrap_err();
    assert!(matches!(error, AppError::NotFound(_)));
}

#[tokio::test]
async fn resize_does_not_require_or_drop_a_snapshot_feature_flag() {
    // Resize works when snapshots are disabled (default).
    let control = Arc::new(
        ControlPlane::new(
            None,
            ControlPlaneConfig::default(),
            Arc::new(Metrics::new()),
        )
        .unwrap(),
    );
    let (_node_dir, agent) = make_node("node-a");
    control
        .register_node(RegisterNodeRequest {
            node_name: "node-a".into(),
            address: "inproc://node-a".into(),
            inventory: None,
            storage_capacity_bytes: EXTENT * 256,
            pool_dir: String::new(),
            host: String::new(),
            rack: String::new(),
            availability_zone: String::new(),
        })
        .await
        .unwrap();
    control.register_agent(NodeId::new("node-a").unwrap(), Arc::clone(&agent));
    let volume = control.create_volume("data", volume_spec(1)).await.unwrap();
    let id = volume.id.to_string();
    control.write_data(&id, 0, pattern(18, 4096)).await.unwrap();
    let expanded = control.expand_volume(&id, 4 * MIB).await.unwrap();
    assert_eq!(expanded.spec.size_bytes, 4 * MIB);
    assert_eq!(
        control.read_data(&id, 0, 4096).await.unwrap(),
        pattern(18, 4096)
    );
}

#[test]
fn expand_sparse_volume_does_not_allocate_extents() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_in(dir.path(), 32);
    engine.create_volume("vol-1", EXTENT, 1).unwrap();
    let before = engine.stats().unwrap().used_extents;
    engine.expand_volume("vol-1", EXTENT * 4, 2).unwrap();
    assert_eq!(engine.stats().unwrap().used_extents, before);
    // Writing in the expanded range allocates the extent.
    engine
        .write("vol-1", EXTENT * 3, &pattern(20, 4096))
        .unwrap();
    assert_eq!(
        engine.read("vol-1", EXTENT * 3, 4096).unwrap(),
        pattern(20, 4096)
    );
    assert_eq!(engine.scrub_refcounts().unwrap().mismatched_extents, 0);
}

#[test]
fn expand_volume_epoch_increases_monotonically() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_in(dir.path(), 32);
    engine.create_volume("vol-1", EXTENT, 1).unwrap();
    let first = engine.expand_volume("vol-1", EXTENT * 2, 2).unwrap();
    let second = engine.expand_volume("vol-1", EXTENT * 3, 3).unwrap();
    assert_eq!(first.epoch, 2);
    assert_eq!(second.epoch, 3);
    assert_eq!(second.size_bytes, EXTENT * 3);
}

#[tokio::test]
async fn csi_expand_unknown_volume_returns_not_found() {
    let (_nodes, control) = cluster(1, EXTENT * 256).await;
    let controller = CsiController::new(
        Arc::clone(&control) as Arc<dyn ControlApi>,
        Arc::new(Metrics::new()),
    );
    let error = controller
        .controller_expand_volume(tonic::Request::new(ControllerExpandVolumeRequest {
            volume_id: "missing".into(),
            capacity_range: Some(CapacityRange {
                required_bytes: (4 * MIB) as i64,
                limit_bytes: 0,
            }),
            secrets: Default::default(),
            volume_capability: None,
        }))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound);
}

#[tokio::test]
async fn resize_same_size_is_idempotent_and_keeps_epoch() {
    let (_nodes, control) = cluster(1, EXTENT * 256).await;
    let volume = control.create_volume("data", volume_spec(1)).await.unwrap();
    let id = volume.id.to_string();
    let before = control.get_volume(&id).await.unwrap().unwrap();
    let same = control.expand_volume(&id, 2 * MIB).await.unwrap();
    assert_eq!(same.epoch, before.epoch);
    assert_eq!(same.spec.size_bytes, 2 * MIB);
}

#[test]
fn rollback_expand_unknown_volume_errors() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_in(dir.path(), 8);
    assert!(engine.rollback_expand_volume("missing", EXTENT).is_err());
}

#[test]
fn expand_with_multiple_snapshots_preserves_all_snapshots() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_in(dir.path(), 32);
    engine.create_volume("vol-1", EXTENT, 1).unwrap();
    engine.write("vol-1", 0, &pattern(1, 4096)).unwrap();
    engine.create_snapshot("snap-a", "vol-1", 0).unwrap();
    engine.write("vol-1", 0, &pattern(2, 4096)).unwrap();
    engine.create_snapshot("snap-b", "vol-1", 0).unwrap();
    engine.expand_volume("vol-1", EXTENT * 2, 2).unwrap();
    engine.write("vol-1", 0, &pattern(3, 4096)).unwrap();
    assert_eq!(
        engine.read_from_snapshot("snap-a", 0, 4096).unwrap(),
        pattern(1, 4096)
    );
    assert_eq!(
        engine.read_from_snapshot("snap-b", 0, 4096).unwrap(),
        pattern(2, 4096)
    );
    engine.delete_snapshot("snap-a").unwrap();
    assert_eq!(
        engine.read_from_snapshot("snap-b", 0, 4096).unwrap(),
        pattern(2, 4096)
    );
    assert_eq!(engine.scrub_refcounts().unwrap().mismatched_extents, 0);
}
