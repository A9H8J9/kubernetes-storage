//! Step 2.3 fencing enforcement tests.
//!
//! Covers agent-side epoch checks on reads, fencing token validation on writes
//! and reads, and CSI NodeStageVolume attachment lease enforcement including
//! rejection of expired/missing leases and concurrent pod mounts.

use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use tonic::Code;

use kubernetes_storage::agent::AgentApi;
use kubernetes_storage::agent::api::InProcessAgent;
use kubernetes_storage::agent::service::AgentService;
use kubernetes_storage::controlplane::{ControlPlane, ControlPlaneConfig};
use kubernetes_storage::core::config::AppConfig;
use kubernetes_storage::core::domain::{AccessMode as DomainAccessMode, VolumeSpec};
use kubernetes_storage::core::error::AppError;
use kubernetes_storage::core::ids::NodeId;
use kubernetes_storage::csi::CsiNode;
use kubernetes_storage::csi::node::InProcessLeaseValidator;
use kubernetes_storage::csi::node_mount::{MountBackend, VolumeStats};
use kubernetes_storage::engine::{PoolEngine, PoolOptions};
use kubernetes_storage::nbd::{BlockExporter, ExportedDevice};
use kubernetes_storage::observability::Metrics;
use kubernetes_storage::proto::csi::node_server::Node as CsiNodeRpc;
use kubernetes_storage::proto::csi::volume_capability::access_mode::Mode;
use kubernetes_storage::proto::csi::volume_capability::{AccessMode, MountVolume};
use kubernetes_storage::proto::csi::{
    NodePublishVolumeRequest, NodeStageVolumeRequest, NodeUnpublishVolumeRequest, VolumeCapability,
};
use kubernetes_storage::proto::ksp::{
    CreateReplicaRequest, ReadBlocksRequest, RegisterNodeRequest, SetLeaseRequest,
    WriteBlocksRequest,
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
        enable_loop_mounts: true,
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

async fn register(control: &ControlPlane, name: &str, agent: Arc<dyn AgentApi>) {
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

fn spec(rf: u32) -> VolumeSpec {
    VolumeSpec {
        size_bytes: 2 * MIB,
        replication_factor: rf,
        storage_class: "standard".into(),
        access_mode: DomainAccessMode::SingleNodeWriter,
        filesystem_type: "ext4".into(),
        allowed_nodes: Vec::new(),
    }
}

fn capability() -> Option<VolumeCapability> {
    Some(VolumeCapability {
        access_type: Some(
            kubernetes_storage::proto::csi::volume_capability::AccessType::Mount(MountVolume {
                fs_type: "ext4".into(),
                mount_flags: vec![],
                volume_mount_group: String::new(),
            }),
        ),
        access_mode: Some(AccessMode {
            mode: Mode::SingleNodeWriter as i32,
        }),
    })
}

fn stage_request(volume_id: &str) -> NodeStageVolumeRequest {
    NodeStageVolumeRequest {
        volume_id: volume_id.to_string(),
        publish_context: Default::default(),
        staging_target_path: format!("/var/lib/kubelet/staging/{volume_id}"),
        volume_capability: capability(),
        secrets: Default::default(),
        volume_context: Default::default(),
    }
}

fn publish_request(volume_id: &str, target: &str) -> NodePublishVolumeRequest {
    NodePublishVolumeRequest {
        volume_id: volume_id.to_string(),
        publish_context: Default::default(),
        staging_target_path: format!("/var/lib/kubelet/staging/{volume_id}"),
        target_path: target.to_string(),
        volume_capability: capability(),
        readonly: false,
        secrets: Default::default(),
        volume_context: Default::default(),
    }
}

#[derive(Default)]
struct FakeBackend {
    mounted: Mutex<HashSet<String>>,
    staged_devices: Mutex<Vec<String>>,
}

impl MountBackend for FakeBackend {
    fn is_mounted(&self, path: &str) -> bool {
        self.mounted.lock().unwrap().contains(path)
    }
    fn stage(&self, _image: &str, staging: &str, _fs_type: &str) -> Result<(), AppError> {
        self.mounted.lock().unwrap().insert(staging.to_string());
        Ok(())
    }
    fn unstage(&self, _image: &str, staging: &str) -> Result<(), AppError> {
        self.mounted.lock().unwrap().remove(staging);
        Ok(())
    }
    fn publish(&self, _staging: &str, target: &str, _readonly: bool) -> Result<(), AppError> {
        self.mounted.lock().unwrap().insert(target.to_string());
        Ok(())
    }
    fn unpublish(&self, target: &str) -> Result<(), AppError> {
        self.mounted.lock().unwrap().remove(target);
        Ok(())
    }
    fn expand(&self, _image: &str, _path: &str, _fs_type: &str) -> Result<(), AppError> {
        Ok(())
    }
    fn stats(&self, _path: &str) -> Result<VolumeStats, AppError> {
        Ok(VolumeStats {
            total_bytes: 2 * MIB,
            available_bytes: MIB,
            used_bytes: MIB,
            total_inodes: 10,
            free_inodes: 5,
        })
    }
    fn stage_device(
        &self,
        device_path: &str,
        staging_path: &str,
        _fs_type: &str,
    ) -> Result<(), AppError> {
        self.staged_devices
            .lock()
            .unwrap()
            .push(device_path.to_string());
        self.mounted
            .lock()
            .unwrap()
            .insert(staging_path.to_string());
        Ok(())
    }
    fn unstage_device(&self, _device_path: &str, staging_path: &str) -> Result<(), AppError> {
        self.mounted.lock().unwrap().remove(staging_path);
        Ok(())
    }
}

#[derive(Default)]
struct FakeExporter {
    exports: Mutex<BTreeMap<String, ExportedDevice>>,
}

#[async_trait]
impl BlockExporter for FakeExporter {
    async fn export(&self, volume_id: &str) -> Result<ExportedDevice, AppError> {
        let mut exports = self.exports.lock().unwrap();
        let device = exports
            .entry(volume_id.to_string())
            .or_insert_with(|| ExportedDevice {
                volume_id: volume_id.to_string(),
                device_path: "/dev/nbd0".into(),
                socket_path: None,
            })
            .clone();
        Ok(device)
    }
    async fn unexport(&self, volume_id: &str) -> Result<(), AppError> {
        self.exports.lock().unwrap().remove(volume_id);
        Ok(())
    }
    fn exported(&self, volume_id: &str) -> Option<ExportedDevice> {
        self.exports.lock().unwrap().get(volume_id).cloned()
    }
}

struct Fixture {
    _dir: tempfile::TempDir,
    control: Arc<ControlPlane>,
    node: CsiNode,
    exporter: Arc<FakeExporter>,
    backend: Arc<FakeBackend>,
    volume_id: String,
}

async fn fixture(node_name: &str, lease_ttl_ms: u64) -> Fixture {
    let node = make_node(node_name);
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
    register(&control, node_name, Arc::clone(&node.agent)).await;
    let volume = control.create_volume("data", spec(1)).await.unwrap();
    let backend = Arc::new(FakeBackend::default());
    let exporter = Arc::new(FakeExporter::default());
    let csi = CsiNode::new(
        node_name,
        node.service.pool_dir(),
        Arc::clone(&node.service),
        Arc::clone(&backend) as Arc<dyn MountBackend>,
        Arc::new(Metrics::new()),
    )
    .with_exporter(Arc::clone(&exporter) as Arc<dyn BlockExporter>)
    .with_lease_validator(Arc::new(InProcessLeaseValidator::new(Arc::clone(&control))));
    Fixture {
        _dir: node._dir,
        control,
        node: csi,
        exporter,
        backend,
        volume_id: volume.id.to_string(),
    }
}

async fn agent_with_lease(epoch: u64) -> (TestNode, String) {
    let node = make_node("node-0");
    let volume = "vol-1";
    node.agent
        .create_replica(CreateReplicaRequest {
            volume_id: volume.into(),
            replica_id: "rep-0".into(),
            size_bytes: 2 * MIB,
            epoch,
        })
        .await
        .unwrap();
    let response = node
        .agent
        .set_lease(SetLeaseRequest {
            volume_id: volume.into(),
            epoch,
            owner_node: "node-0".into(),
            lease_id: "lease-1".into(),
            fencing_token: "token-1".into(),
        })
        .await
        .unwrap();
    assert!(response.ok);
    (node, volume.to_string())
}

fn read_request(volume: &str, epoch: u64, lease_id: &str, token: &str) -> ReadBlocksRequest {
    ReadBlocksRequest {
        volume_id: volume.to_string(),
        replica_id: "rep-0".into(),
        offset: 0,
        length: BLOCK as u32,
        epoch,
        min_seq: 0,
        owner_node: "node-0".into(),
        lease_id: lease_id.to_string(),
        fencing_token: token.to_string(),
    }
}

fn write_request(
    volume: &str,
    epoch: u64,
    seq: u64,
    lease_id: &str,
    token: &str,
) -> WriteBlocksRequest {
    WriteBlocksRequest {
        volume_id: volume.to_string(),
        replica_id: "rep-0".into(),
        epoch,
        offset: 0,
        data: vec![0x5a; BLOCK],
        seq,
        request_id: format!("req-{seq}"),
        owner_node: "node-0".into(),
        lease_id: lease_id.to_string(),
        fencing_token: token.to_string(),
    }
}

// ---------------------------------------------------------------------------
// Agent epoch and fencing token enforcement
// ---------------------------------------------------------------------------

#[tokio::test]
async fn agent_rejects_read_with_stale_epoch() {
    let (node, volume) = agent_with_lease(2).await;
    let response = node
        .agent
        .read_blocks(read_request(&volume, 1, "lease-1", "token-1"))
        .await
        .unwrap();
    assert!(!response.ok);
    assert!(
        response.error.contains("stale read epoch"),
        "{}",
        response.error
    );
}

#[tokio::test]
async fn agent_rejects_read_with_future_epoch() {
    let (node, volume) = agent_with_lease(2).await;
    let response = node
        .agent
        .read_blocks(read_request(&volume, 3, "lease-1", "token-1"))
        .await
        .unwrap();
    assert!(!response.ok);
    assert!(
        response.error.contains("not installed"),
        "{}",
        response.error
    );
}

#[tokio::test]
async fn agent_rejects_read_with_invalid_fencing_token() {
    let (node, volume) = agent_with_lease(2).await;
    let response = node
        .agent
        .read_blocks(read_request(&volume, 2, "lease-1", "bad-token"))
        .await
        .unwrap();
    assert!(!response.ok);
    assert!(
        response
            .error
            .contains("invalid lease identity or fencing token"),
        "{}",
        response.error
    );
}

#[tokio::test]
async fn agent_accepts_read_with_valid_lease_and_epoch() {
    let (node, volume) = agent_with_lease(2).await;
    let write = node
        .agent
        .write_blocks(write_request(&volume, 2, 1, "lease-1", "token-1"))
        .await
        .unwrap();
    assert!(write.ok, "{}", write.error);
    let response = node
        .agent
        .read_blocks(read_request(&volume, 2, "lease-1", "token-1"))
        .await
        .unwrap();
    assert!(response.ok, "{}", response.error);
    assert_eq!(response.epoch, 2);
    assert_eq!(response.applied_seq, 1);
    assert_eq!(response.data, vec![0x5a; BLOCK]);
}

#[tokio::test]
async fn agent_rejects_write_with_invalid_fencing_token() {
    let (node, volume) = agent_with_lease(2).await;
    let error = node
        .agent
        .write_blocks(write_request(&volume, 2, 1, "lease-1", "bad-token"))
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("invalid lease identity or fencing token"),
        "{error}"
    );
    assert_eq!(node.service.engine().commit_state(&volume).unwrap(), (2, 0));
}

#[tokio::test]
async fn agent_rejects_write_with_wrong_lease_id() {
    let (node, volume) = agent_with_lease(2).await;
    let error = node
        .agent
        .write_blocks(write_request(&volume, 2, 1, "lease-other", "token-1"))
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("invalid lease identity"),
        "{error}"
    );
}

#[tokio::test]
async fn agent_rejects_write_with_stale_epoch() {
    let (node, volume) = agent_with_lease(2).await;
    let response = node
        .agent
        .write_blocks(write_request(&volume, 1, 1, "lease-1", "token-1"))
        .await
        .unwrap();
    assert!(!response.ok);
    assert!(response.stale_epoch);
}

#[tokio::test]
async fn lease_token_propagates_from_control_plane_to_agent() {
    let node = make_node("node-0");
    let control = Arc::new(
        ControlPlane::new(
            None,
            ControlPlaneConfig::default(),
            Arc::new(Metrics::new()),
        )
        .unwrap(),
    );
    register(&control, "node-0", Arc::clone(&node.agent)).await;
    let volume = control.create_volume("data", spec(1)).await.unwrap();
    let lease = control
        .acquire_lease(volume.id.as_str(), "node-0", "req-1")
        .await
        .unwrap();
    let write = node
        .agent
        .write_blocks(WriteBlocksRequest {
            volume_id: volume.id.to_string(),
            replica_id: volume.replicas[0].id.to_string(),
            epoch: lease.epoch,
            offset: 0,
            data: vec![0x11; BLOCK],
            seq: 1,
            request_id: "req-1".into(),
            owner_node: "node-0".into(),
            lease_id: lease.lease_id.clone(),
            fencing_token: lease.fencing_token.clone(),
        })
        .await
        .unwrap();
    assert!(write.ok, "{}", write.error);

    // A wrong token is rejected even at the right epoch.
    let error = node
        .agent
        .write_blocks(WriteBlocksRequest {
            volume_id: volume.id.to_string(),
            replica_id: volume.replicas[0].id.to_string(),
            epoch: lease.epoch,
            offset: 0,
            data: vec![0x22; BLOCK],
            seq: 2,
            request_id: "req-2".into(),
            owner_node: "node-0".into(),
            lease_id: lease.lease_id.clone(),
            fencing_token: "wrong".into(),
        })
        .await
        .unwrap_err();
    assert!(error.to_string().contains("invalid lease identity"));
}

#[tokio::test]
async fn lease_release_fences_old_token_on_agent() {
    let node = make_node("node-0");
    let control = Arc::new(
        ControlPlane::new(
            None,
            ControlPlaneConfig::default(),
            Arc::new(Metrics::new()),
        )
        .unwrap(),
    );
    register(&control, "node-0", Arc::clone(&node.agent)).await;
    let volume = control.create_volume("data", spec(1)).await.unwrap();
    let lease = control
        .acquire_lease(volume.id.as_str(), "node-0", "req-1")
        .await
        .unwrap();
    control
        .release_lease(volume.id.as_str(), "node-0", &lease.lease_id)
        .await
        .unwrap();
    let response = node
        .agent
        .write_blocks(WriteBlocksRequest {
            volume_id: volume.id.to_string(),
            replica_id: volume.replicas[0].id.to_string(),
            epoch: lease.epoch,
            offset: 0,
            data: vec![0x11; BLOCK],
            seq: 1,
            request_id: "req-1".into(),
            owner_node: "node-0".into(),
            lease_id: lease.lease_id.clone(),
            fencing_token: lease.fencing_token.clone(),
        })
        .await
        .unwrap();
    assert!(!response.ok);
    assert!(response.stale_epoch);
}

// ---------------------------------------------------------------------------
// CSI NodeStageVolume attachment lease enforcement
// ---------------------------------------------------------------------------

#[tokio::test]
async fn node_stage_requires_a_lease() {
    let fixture = fixture("node-a", 5_000).await;
    let error = fixture
        .node
        .node_stage_volume(tonic::Request::new(stage_request(&fixture.volume_id)))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("no attachment lease"));
    assert!(fixture.exporter.exported(&fixture.volume_id).is_none());
}

#[tokio::test]
async fn node_stage_rejects_expired_lease() {
    let fixture = fixture("node-a", 30).await;
    fixture
        .control
        .acquire_lease(&fixture.volume_id, "node-a", "req-1")
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(60)).await;
    let error = fixture
        .node
        .node_stage_volume(tonic::Request::new(stage_request(&fixture.volume_id)))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("expired"));
    assert!(fixture.exporter.exported(&fixture.volume_id).is_none());
}

#[tokio::test]
async fn node_stage_rejects_lease_held_by_another_node() {
    let fixture = fixture("node-a", 5_000).await;
    fixture
        .control
        .acquire_lease(&fixture.volume_id, "node-a", "req-1")
        .await
        .unwrap();
    // Build a second node plugin for node-b pointing at the same control
    // plane and volume.
    let node_b = make_node("node-b");
    register(&fixture.control, "node-b", Arc::clone(&node_b.agent)).await;
    let backend = Arc::new(FakeBackend::default());
    let exporter = Arc::new(FakeExporter::default());
    let csi_b = CsiNode::new(
        "node-b",
        node_b.service.pool_dir(),
        Arc::clone(&node_b.service),
        Arc::clone(&backend) as Arc<dyn MountBackend>,
        Arc::new(Metrics::new()),
    )
    .with_exporter(Arc::clone(&exporter) as Arc<dyn BlockExporter>)
    .with_lease_validator(Arc::new(InProcessLeaseValidator::new(Arc::clone(
        &fixture.control,
    ))));
    let error = csi_b
        .node_stage_volume(tonic::Request::new(stage_request(&fixture.volume_id)))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::PermissionDenied);
    assert!(error.message().contains("held by node-a"));
    assert!(exporter.exported(&fixture.volume_id).is_none());
}

#[tokio::test]
async fn node_stage_succeeds_with_valid_lease() {
    let fixture = fixture("node-a", 5_000).await;
    fixture
        .control
        .acquire_lease(&fixture.volume_id, "node-a", "req-1")
        .await
        .unwrap();
    fixture
        .node
        .node_stage_volume(tonic::Request::new(stage_request(&fixture.volume_id)))
        .await
        .unwrap();
    assert!(fixture.exporter.exported(&fixture.volume_id).is_some());
    assert_eq!(
        *fixture.backend.staged_devices.lock().unwrap(),
        vec!["/dev/nbd0".to_string()]
    );
}

#[tokio::test]
async fn two_nodes_cannot_stage_the_same_volume_simultaneously() {
    let fixture = fixture("node-a", 5_000).await;
    fixture
        .control
        .acquire_lease(&fixture.volume_id, "node-a", "req-1")
        .await
        .unwrap();
    fixture
        .node
        .node_stage_volume(tonic::Request::new(stage_request(&fixture.volume_id)))
        .await
        .unwrap();

    let node_b = make_node("node-b");
    register(&fixture.control, "node-b", Arc::clone(&node_b.agent)).await;
    let exporter_b = Arc::new(FakeExporter::default());
    let csi_b = CsiNode::new(
        "node-b",
        node_b.service.pool_dir(),
        Arc::clone(&node_b.service),
        Arc::new(FakeBackend::default()) as Arc<dyn MountBackend>,
        Arc::new(Metrics::new()),
    )
    .with_exporter(Arc::clone(&exporter_b) as Arc<dyn BlockExporter>)
    .with_lease_validator(Arc::new(InProcessLeaseValidator::new(Arc::clone(
        &fixture.control,
    ))));
    let error = csi_b
        .node_stage_volume(tonic::Request::new(stage_request(&fixture.volume_id)))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::PermissionDenied);
    assert!(exporter_b.exported(&fixture.volume_id).is_none());
    assert!(fixture.exporter.exported(&fixture.volume_id).is_some());
}

#[tokio::test]
async fn second_pod_target_on_the_same_node_is_rejected() {
    let fixture = fixture("node-a", 5_000).await;
    fixture
        .control
        .acquire_lease(&fixture.volume_id, "node-a", "req-1")
        .await
        .unwrap();
    fixture
        .node
        .node_stage_volume(tonic::Request::new(stage_request(&fixture.volume_id)))
        .await
        .unwrap();
    fixture
        .node
        .node_publish_volume(tonic::Request::new(publish_request(
            &fixture.volume_id,
            "/var/lib/kubelet/pods/pod-1/volumes/data",
        )))
        .await
        .unwrap();
    let error = fixture
        .node
        .node_publish_volume(tonic::Request::new(publish_request(
            &fixture.volume_id,
            "/var/lib/kubelet/pods/pod-2/volumes/data",
        )))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("already published"));

    // After unpublishing pod-1, pod-2 can publish.
    fixture
        .node
        .node_unpublish_volume(tonic::Request::new(NodeUnpublishVolumeRequest {
            volume_id: fixture.volume_id.clone(),
            target_path: "/var/lib/kubelet/pods/pod-1/volumes/data".into(),
        }))
        .await
        .unwrap();
    fixture
        .node
        .node_publish_volume(tonic::Request::new(publish_request(
            &fixture.volume_id,
            "/var/lib/kubelet/pods/pod-2/volumes/data",
        )))
        .await
        .unwrap();
}

#[tokio::test]
async fn stage_without_validator_keeps_legacy_behavior() {
    let node = make_node("node-a");
    let backend = Arc::new(FakeBackend::default());
    let exporter = Arc::new(FakeExporter::default());
    let csi = CsiNode::new(
        "node-a",
        node.service.pool_dir(),
        Arc::clone(&node.service),
        Arc::clone(&backend) as Arc<dyn MountBackend>,
        Arc::new(Metrics::new()),
    )
    .with_exporter(Arc::clone(&exporter) as Arc<dyn BlockExporter>);
    csi.node_stage_volume(tonic::Request::new(stage_request("vol-legacy")))
        .await
        .unwrap();
    assert!(exporter.exported("vol-legacy").is_some());
}
