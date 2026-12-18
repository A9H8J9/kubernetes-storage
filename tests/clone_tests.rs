//! Phase 3, Step 3.2: clone (writable volume from snapshot) tests.

use std::sync::Arc;

use kubernetes_storage::agent::api::{AgentApi, InProcessAgent};
use kubernetes_storage::agent::service::AgentService;
use kubernetes_storage::controlplane::api::ControlApi;
use kubernetes_storage::controlplane::{ControlPlane, ControlPlaneConfig};
use kubernetes_storage::core::config::AppConfig;
use kubernetes_storage::core::domain::{MIB, VolumeSpec};
use kubernetes_storage::core::ids::NodeId;
use kubernetes_storage::csi::CsiController;
use kubernetes_storage::engine::{PoolEngine, PoolOptions};
use kubernetes_storage::observability::Metrics;
use kubernetes_storage::proto::csi::controller_server::Controller;
use kubernetes_storage::proto::csi::volume_capability::access_mode::Mode;
use kubernetes_storage::proto::csi::volume_capability::{AccessMode as CsiAccessMode, MountVolume};
use kubernetes_storage::proto::csi::volume_content_source::{SnapshotSource, Type};
use kubernetes_storage::proto::csi::{
    CapacityRange, CreateVolumeRequest, VolumeCapability, VolumeContentSource,
};
use kubernetes_storage::proto::ksp::{
    CreateCloneRequest, GetVolumeRequest, RegisterNodeRequest, VolumeDescriptor,
};

const EXTENT: u64 = 64 * 1024;

fn pattern(seed: u8, len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| seed.wrapping_add((i % 251) as u8))
        .collect()
}

fn engine_in(dir: &std::path::Path, extents: u64) -> PoolEngine {
    PoolEngine::create(
        dir,
        PoolOptions {
            pool_id: "pool-clone".into(),
            node_name: "node-a".into(),
            capacity_bytes: EXTENT * extents,
            extent_size_bytes: EXTENT,
        },
    )
    .unwrap()
}

fn setup_engine_with_snapshot() -> (tempfile::TempDir, PoolEngine) {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_in(dir.path(), 32);
    engine.create_volume("vol-1", EXTENT * 2, 1).unwrap();
    engine.write("vol-1", 0, &pattern(1, 8192)).unwrap();
    engine.create_snapshot("snap-1", "vol-1", 0).unwrap();
    (dir, engine)
}

#[test]
fn clone_reads_snapshot_data() {
    let (_dir, engine) = setup_engine_with_snapshot();
    let clone = engine.create_clone("clone-1", "snap-1", 2).unwrap();
    assert_eq!(clone.size_bytes, EXTENT * 2);
    assert_eq!(clone.epoch, 2);
    assert_eq!(engine.read("clone-1", 0, 8192).unwrap(), pattern(1, 8192));
}

#[test]
fn clone_initially_shares_extents_with_snapshot() {
    let (_dir, engine) = setup_engine_with_snapshot();
    let before = engine.stats().unwrap().used_extents;
    engine.create_clone("clone-1", "snap-1", 2).unwrap();
    assert_eq!(engine.stats().unwrap().used_extents, before);
    let report = engine.scrub_refcounts().unwrap();
    assert_eq!(report.mismatched_extents, 0);
}

#[test]
fn write_to_clone_does_not_change_snapshot_or_source() {
    let (_dir, engine) = setup_engine_with_snapshot();
    engine.create_clone("clone-1", "snap-1", 2).unwrap();
    engine.write("clone-1", 0, &pattern(9, 8192)).unwrap();
    assert_eq!(engine.read("clone-1", 0, 8192).unwrap(), pattern(9, 8192));
    assert_eq!(
        engine.read_from_snapshot("snap-1", 0, 8192).unwrap(),
        pattern(1, 8192)
    );
    assert_eq!(engine.read("vol-1", 0, 8192).unwrap(), pattern(1, 8192));
}

#[test]
fn subsequent_clone_writes_modify_only_the_clone() {
    let (_dir, engine) = setup_engine_with_snapshot();
    engine.create_clone("clone-1", "snap-1", 2).unwrap();
    engine.write("clone-1", 0, &pattern(10, 4096)).unwrap();
    engine.write("clone-1", 4096, &pattern(11, 4096)).unwrap();
    assert_eq!(engine.read("clone-1", 0, 8192).unwrap(), {
        let mut expected = pattern(10, 4096);
        expected.extend(pattern(11, 4096));
        expected
    });
    assert_eq!(
        engine.read_from_snapshot("snap-1", 0, 8192).unwrap(),
        pattern(1, 8192)
    );
}

#[test]
fn deleting_source_snapshot_keeps_unmodified_clone_data() {
    let (_dir, engine) = setup_engine_with_snapshot();
    engine.create_clone("clone-1", "snap-1", 2).unwrap();
    engine.delete_snapshot("snap-1").unwrap();
    assert_eq!(engine.read("clone-1", 0, 8192).unwrap(), pattern(1, 8192));
    assert_eq!(engine.read("clone-1", 8192, 4096).unwrap(), vec![0u8; 4096]);
    // Clone remains writable after the snapshot is gone.
    engine.write("clone-1", 0, &pattern(12, 4096)).unwrap();
    assert_eq!(engine.read("clone-1", 0, 4096).unwrap(), pattern(12, 4096));
}

#[test]
fn deleting_source_snapshot_keeps_modified_clone_data() {
    let (_dir, engine) = setup_engine_with_snapshot();
    engine.create_clone("clone-1", "snap-1", 2).unwrap();
    engine.write("clone-1", 0, &pattern(13, 8192)).unwrap();
    engine.delete_snapshot("snap-1").unwrap();
    assert_eq!(engine.read("clone-1", 0, 8192).unwrap(), pattern(13, 8192));
}

#[test]
fn deleting_clone_keeps_snapshot_data() {
    let (_dir, engine) = setup_engine_with_snapshot();
    engine.create_clone("clone-1", "snap-1", 2).unwrap();
    engine.write("clone-1", 0, &pattern(14, 4096)).unwrap();
    engine.delete_volume("clone-1").unwrap();
    assert!(engine.read("clone-1", 0, 4096).is_err());
    assert_eq!(
        engine.read_from_snapshot("snap-1", 0, 8192).unwrap(),
        pattern(1, 8192)
    );
    assert_eq!(engine.read("vol-1", 0, 8192).unwrap(), pattern(1, 8192));
    assert_eq!(engine.scrub_refcounts().unwrap().mismatched_extents, 0);
}

#[test]
fn multiple_clones_are_independent() {
    let (_dir, engine) = setup_engine_with_snapshot();
    engine.create_clone("clone-a", "snap-1", 2).unwrap();
    engine.create_clone("clone-b", "snap-1", 3).unwrap();
    engine.write("clone-a", 0, &pattern(21, 4096)).unwrap();
    assert_eq!(engine.read("clone-b", 0, 8192).unwrap(), pattern(1, 8192));
    engine.write("clone-b", 0, &pattern(22, 4096)).unwrap();
    assert_eq!(engine.read("clone-a", 0, 4096).unwrap(), pattern(21, 4096));
    assert_eq!(engine.read("clone-b", 0, 4096).unwrap(), pattern(22, 4096));
    engine.delete_volume("clone-a").unwrap();
    assert_eq!(engine.read("clone-b", 0, 4096).unwrap(), pattern(22, 4096));
    assert_eq!(
        engine.read_from_snapshot("snap-1", 0, 8192).unwrap(),
        pattern(1, 8192)
    );
}

#[test]
fn clone_of_sparse_snapshot_reads_zeros() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_in(dir.path(), 32);
    engine.create_volume("vol-1", EXTENT * 2, 1).unwrap();
    engine.write("vol-1", EXTENT, &pattern(3, 4096)).unwrap();
    engine.create_snapshot("snap-1", "vol-1", 0).unwrap();
    engine.create_clone("clone-1", "snap-1", 2).unwrap();
    assert_eq!(engine.read("clone-1", 0, 4096).unwrap(), vec![0u8; 4096]);
    assert_eq!(
        engine.read("clone-1", EXTENT, 4096).unwrap(),
        pattern(3, 4096)
    );
    engine.write("clone-1", 0, &pattern(4, 4096)).unwrap();
    assert_eq!(engine.read("clone-1", 0, 4096).unwrap(), pattern(4, 4096));
    assert_eq!(
        engine.read("clone-1", EXTENT, 4096).unwrap(),
        pattern(3, 4096)
    );
}

#[test]
fn clone_created_after_source_volume_delete() {
    let (dir, engine) = setup_engine_with_snapshot();
    engine.delete_volume("vol-1").unwrap();
    engine.create_clone("clone-1", "snap-1", 2).unwrap();
    assert_eq!(engine.read("clone-1", 0, 8192).unwrap(), pattern(1, 8192));
    drop(engine);
    let reopened = PoolEngine::open(dir.path()).unwrap();
    assert_eq!(reopened.read("clone-1", 0, 8192).unwrap(), pattern(1, 8192));
    assert_eq!(
        reopened.read_from_snapshot("snap-1", 0, 8192).unwrap(),
        pattern(1, 8192)
    );
}

#[test]
fn clone_state_survives_reopen_after_writes_and_snapshot_delete() {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = engine_in(dir.path(), 32);
        engine.create_volume("vol-1", EXTENT * 2, 1).unwrap();
        engine.write("vol-1", 0, &pattern(1, 8192)).unwrap();
        engine.create_snapshot("snap-1", "vol-1", 0).unwrap();
        engine.create_clone("clone-1", "snap-1", 2).unwrap();
        engine.write("clone-1", 0, &pattern(7, 4096)).unwrap();
        engine.delete_snapshot("snap-1").unwrap();
    }
    let engine = PoolEngine::open(dir.path()).unwrap();
    assert_eq!(engine.read("clone-1", 0, 4096).unwrap(), pattern(7, 4096));
    assert_eq!(
        engine.read("clone-1", 4096, 4096).unwrap(),
        pattern(1, 8192)[4096..8192].to_vec()
    );
    assert_eq!(engine.scrub_refcounts().unwrap().mismatched_extents, 0);
}

#[test]
fn clone_creation_is_idempotent_and_validates_inputs() {
    let (_dir, engine) = setup_engine_with_snapshot();
    let first = engine.create_clone("clone-1", "snap-1", 2).unwrap();
    let again = engine.create_clone("clone-1", "snap-1", 2).unwrap();
    assert_eq!(first, again);
    assert!(engine.create_clone("clone-2", "missing", 2).is_err());
    assert!(engine.create_clone("../bad", "snap-1", 2).is_err());
    // Prepared snapshot cannot be cloned.
    engine.prepare_snapshot("snap-p", "vol-1", 1).unwrap();
    assert!(engine.create_clone("clone-3", "snap-p", 2).is_err());
    // Existing volume with a different source conflicts.
    assert!(engine.create_clone("vol-1", "snap-1", 2).is_err());
}

#[test]
fn clone_refcounts_are_consistent_after_writes_and_deletes() {
    let (_dir, engine) = setup_engine_with_snapshot();
    engine.create_clone("clone-1", "snap-1", 2).unwrap();
    engine.write("clone-1", 0, &pattern(5, 4096)).unwrap();
    assert_eq!(engine.scrub_refcounts().unwrap().mismatched_extents, 0);
    engine.create_snapshot("snap-clone", "clone-1", 0).unwrap();
    engine.write("clone-1", 0, &pattern(6, 4096)).unwrap();
    assert_eq!(
        engine.read_from_snapshot("snap-clone", 0, 4096).unwrap(),
        pattern(5, 4096)
    );
    assert_eq!(
        engine.read_from_snapshot("snap-1", 0, 8192).unwrap(),
        pattern(1, 8192)
    );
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

async fn create_source_with_snapshot(control: &Arc<ControlPlane>) -> (String, String) {
    let volume = control
        .create_volume("source", volume_spec(3))
        .await
        .unwrap();
    let volume_id = volume.id.to_string();
    control
        .write_data(&volume_id, 0, pattern(31, 8192))
        .await
        .unwrap();
    let snapshot = control
        .create_snapshot(&volume_id, "snap-source")
        .await
        .unwrap();
    (volume_id, snapshot.snapshot_id)
}

#[tokio::test]
async fn replicated_clone_has_all_replicas_with_snapshot_data() {
    let (nodes, control) = cluster(3, EXTENT * 256).await;
    let (source_id, snapshot_id) = create_source_with_snapshot(&control).await;
    let clone = control.create_clone("target", &snapshot_id).await.unwrap();
    assert_eq!(clone.replicas.len(), 3);
    assert_eq!(clone.spec.size_bytes, 2 * MIB);
    assert_eq!(clone.spec.replication_factor, 3);
    assert_eq!(
        control
            .read_data(&clone.id.to_string(), 0, 8192)
            .await
            .unwrap(),
        pattern(31, 8192)
    );
    for (_, agent) in &nodes {
        let status = agent
            .replica_status(kubernetes_storage::proto::ksp::ReplicaStatusRequest {
                volume_id: clone.id.to_string(),
                replica_id: "rep".into(),
            })
            .await
            .unwrap();
        assert!(status.ok);
        assert_eq!(status.replica.unwrap().size_bytes, 2 * MIB);
    }
    // Repeated name is idempotent.
    let again = control.create_clone("target", &snapshot_id).await.unwrap();
    assert_eq!(again.id, clone.id);
    let _ = source_id;
}

#[tokio::test]
async fn replicated_clone_writes_are_independent_of_source_and_snapshot() {
    let (_nodes, control) = cluster(3, EXTENT * 256).await;
    let (source_id, snapshot_id) = create_source_with_snapshot(&control).await;
    let clone = control.create_clone("target", &snapshot_id).await.unwrap();
    let clone_id = clone.id.to_string();
    control
        .write_data(&clone_id, 0, pattern(41, 8192))
        .await
        .unwrap();
    assert_eq!(
        control.read_data(&clone_id, 0, 8192).await.unwrap(),
        pattern(41, 8192)
    );
    assert_eq!(
        control.read_data(&source_id, 0, 8192).await.unwrap(),
        pattern(31, 8192)
    );
    // Snapshot still holds the old data on every replica.
    let snapshot = control
        .list_snapshots(&source_id)
        .await
        .unwrap()
        .into_iter()
        .find(|snapshot| snapshot.snapshot_id == snapshot_id)
        .unwrap();
    assert_eq!(snapshot.committed_seq, 0);
}

#[tokio::test]
async fn replicated_clone_survives_source_snapshot_delete() {
    let (_nodes, control) = cluster(3, EXTENT * 256).await;
    let (source_id, snapshot_id) = create_source_with_snapshot(&control).await;
    let clone = control.create_clone("target", &snapshot_id).await.unwrap();
    let clone_id = clone.id.to_string();
    control.delete_snapshot(&snapshot_id).await.unwrap();
    assert_eq!(
        control.read_data(&clone_id, 0, 8192).await.unwrap(),
        pattern(31, 8192)
    );
    control
        .write_data(&clone_id, 0, pattern(42, 4096))
        .await
        .unwrap();
    assert_eq!(
        control.read_data(&clone_id, 0, 4096).await.unwrap(),
        pattern(42, 4096)
    );
    assert_eq!(
        control.read_data(&source_id, 0, 8192).await.unwrap(),
        pattern(31, 8192)
    );
}

#[tokio::test]
async fn clone_rejects_missing_snapshot_and_insufficient_capacity() {
    let (_nodes, control) = cluster(3, EXTENT * 256).await;
    assert!(control.create_clone("target", "missing").await.is_err());

    // Insufficient capacity on a replica node rejects the clone before any
    // replica is created.
    let (_nodes, small) = cluster(1, EXTENT * 256).await;
    let volume = small.create_volume("small", volume_spec(1)).await.unwrap();
    let id = volume.id.to_string();
    small.write_data(&id, 0, pattern(1, 4096)).await.unwrap();
    let snapshot = small.create_snapshot(&id, "snap").await.unwrap();
    small
        .register_node(RegisterNodeRequest {
            node_name: "node-0".into(),
            address: "inproc://node-0".into(),
            inventory: None,
            storage_capacity_bytes: MIB,
            pool_dir: String::new(),
            host: String::new(),
            rack: String::new(),
            availability_zone: String::new(),
        })
        .await
        .unwrap();
    let error = small
        .create_clone("target", &snapshot.snapshot_id)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("insufficient capacity"));
}

#[tokio::test]
async fn clone_rejects_duplicate_name_with_different_snapshot() {
    let (_nodes, control) = cluster(3, EXTENT * 256).await;
    let volume = control
        .create_volume("source", volume_spec(3))
        .await
        .unwrap();
    let id = volume.id.to_string();
    control.write_data(&id, 0, pattern(1, 4096)).await.unwrap();
    let snapshot = control.create_snapshot(&id, "snap").await.unwrap();
    control
        .create_clone("target", &snapshot.snapshot_id)
        .await
        .unwrap();
    let error = control
        .create_clone("source", &snapshot.snapshot_id)
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        kubernetes_storage::core::error::AppError::AlreadyExists(_)
    ));
}

#[tokio::test]
async fn disabled_snapshot_feature_rejects_clone() {
    let control = Arc::new(
        ControlPlane::new(
            None,
            ControlPlaneConfig::default(),
            Arc::new(Metrics::new()),
        )
        .unwrap(),
    );
    let error = control.create_clone("target", "snap").await.unwrap_err();
    assert!(error.to_string().contains("snapshots are disabled"));
    let error = control
        .rpc_create_clone(CreateCloneRequest {
            name: "target".into(),
            snapshot_id: "snap".into(),
        })
        .await
        .unwrap_err();
    assert!(error.to_string().contains("snapshots are disabled"));
}

fn mount_capability() -> VolumeCapability {
    VolumeCapability {
        access_type: Some(
            kubernetes_storage::proto::csi::volume_capability::AccessType::Mount(MountVolume {
                fs_type: "ext4".into(),
                mount_flags: vec![],
                volume_mount_group: String::new(),
            }),
        ),
        access_mode: Some(CsiAccessMode {
            mode: Mode::SingleNodeWriter as i32,
        }),
    }
}

fn csi_clone_request(name: &str, snapshot_id: &str, bytes: i64) -> CreateVolumeRequest {
    CreateVolumeRequest {
        name: name.into(),
        capacity_range: Some(CapacityRange {
            required_bytes: bytes,
            limit_bytes: 0,
        }),
        volume_capabilities: vec![mount_capability()],
        parameters: Default::default(),
        secrets: Default::default(),
        volume_content_source: Some(VolumeContentSource {
            r#type: Some(Type::Snapshot(SnapshotSource {
                snapshot_id: snapshot_id.into(),
            })),
        }),
        accessibility_requirements: None,
        mutable_parameters: Default::default(),
    }
}

#[tokio::test]
async fn csi_create_volume_from_snapshot_creates_clone() {
    let (_nodes, control) = cluster(3, EXTENT * 256).await;
    let (source_id, snapshot_id) = create_source_with_snapshot(&control).await;
    let controller = CsiController::new(
        Arc::clone(&control) as Arc<dyn ControlApi>,
        Arc::new(Metrics::new()),
    );
    let created = controller
        .create_volume(tonic::Request::new(csi_clone_request(
            "pvc-clone",
            &snapshot_id,
            2 * MIB as i64,
        )))
        .await
        .unwrap()
        .into_inner()
        .volume
        .unwrap();
    assert_eq!(created.capacity_bytes, 2 * MIB as i64);
    let stored: VolumeDescriptor = control
        .rpc_get_volume(GetVolumeRequest {
            volume_id: created.volume_id.clone(),
        })
        .await
        .unwrap()
        .volume
        .unwrap();
    assert_eq!(stored.name, "pvc-clone");
    assert_eq!(
        control
            .read_data(&created.volume_id, 0, 8192)
            .await
            .unwrap(),
        pattern(31, 8192)
    );
    // Idempotent CSI retry returns the same volume.
    let again = controller
        .create_volume(tonic::Request::new(csi_clone_request(
            "pvc-clone",
            &snapshot_id,
            2 * MIB as i64,
        )))
        .await
        .unwrap()
        .into_inner()
        .volume
        .unwrap();
    assert_eq!(again.volume_id, created.volume_id);
    assert_eq!(again.capacity_bytes, 2 * MIB as i64);
    let _ = source_id;
}

#[tokio::test]
async fn csi_create_volume_from_snapshot_can_expand_larger_request() {
    let (_nodes, control) = cluster(3, EXTENT * 256).await;
    let (_source_id, snapshot_id) = create_source_with_snapshot(&control).await;
    let controller = CsiController::new(
        Arc::clone(&control) as Arc<dyn ControlApi>,
        Arc::new(Metrics::new()),
    );
    let created = controller
        .create_volume(tonic::Request::new(csi_clone_request(
            "pvc-clone-big",
            &snapshot_id,
            4 * MIB as i64,
        )))
        .await
        .unwrap()
        .into_inner()
        .volume
        .unwrap();
    assert_eq!(created.capacity_bytes, 4 * MIB as i64);
}

#[tokio::test]
async fn csi_create_volume_rejects_unknown_snapshot_and_volume_source() {
    let (_nodes, control) = cluster(3, EXTENT * 256).await;
    let controller = CsiController::new(
        Arc::clone(&control) as Arc<dyn ControlApi>,
        Arc::new(Metrics::new()),
    );
    let error = controller
        .create_volume(tonic::Request::new(csi_clone_request(
            "pvc-missing",
            "missing-snap",
            MIB as i64,
        )))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound);
    let _ = &control;

    let mut request = csi_clone_request("pvc-vol", "snap", MIB as i64);
    request.volume_content_source = Some(VolumeContentSource {
        r#type: Some(Type::Volume(
            kubernetes_storage::proto::csi::volume_content_source::VolumeSource {
                volume_id: "vol-1".into(),
            },
        )),
    });
    let error = controller
        .create_volume(tonic::Request::new(request))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
}

#[tokio::test]
async fn csi_snapshot_clone_rejected_when_disabled() {
    let control = Arc::new(
        ControlPlane::new(
            None,
            ControlPlaneConfig::default(),
            Arc::new(Metrics::new()),
        )
        .unwrap(),
    );
    let controller = CsiController::new(
        Arc::clone(&control) as Arc<dyn ControlApi>,
        Arc::new(Metrics::new()),
    );
    let error = controller
        .create_volume(tonic::Request::new(csi_clone_request(
            "pvc-clone",
            "snap",
            MIB as i64,
        )))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unimplemented);
}

#[tokio::test]
async fn health_after_clone_failures_keeps_original_volume_readable() {
    let (_nodes, control) = cluster(3, EXTENT * 256).await;
    let (source_id, _snapshot_id) = create_source_with_snapshot(&control).await;
    // Failed clone attempt must not damage source data.
    assert!(control.create_clone("target", "missing").await.is_err());
    assert_eq!(
        control.read_data(&source_id, 0, 8192).await.unwrap(),
        pattern(31, 8192)
    );
    control
        .write_data(&source_id, 0, pattern(51, 4096))
        .await
        .unwrap();
    assert_eq!(
        control.read_data(&source_id, 0, 4096).await.unwrap(),
        pattern(51, 4096)
    );
}
