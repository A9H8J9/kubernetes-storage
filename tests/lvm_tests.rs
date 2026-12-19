//! LVM storage layer integration tests.
//!
//! The tests use `FileLvmOps`, which implements the same volume, snapshot,
//! clone, resize and I/O contract as `LvmManager` but stores each logical
//! volume as a file in a temporary directory. No host devices are touched.

use std::path::Path;
use std::sync::{Arc, Mutex};

use kubernetes_storage::agent::service::AgentService;
use kubernetes_storage::core::config::AppConfig;
use kubernetes_storage::core::error::AppError;
use kubernetes_storage::csi::node::CsiNode;
use kubernetes_storage::csi::node_mount::{MountBackend, VolumeStats};
use kubernetes_storage::engine::{PoolEngine, PoolOptions};
use kubernetes_storage::observability::Metrics;
use kubernetes_storage::proto::csi::volume_capability::access_mode::Mode;
use kubernetes_storage::proto::csi::volume_capability::{AccessMode, MountVolume};
use kubernetes_storage::proto::csi::{
    NodeExpandVolumeRequest, NodeStageVolumeRequest, VolumeCapability,
};
use kubernetes_storage::storage::lvm::{FileLvmOps, LvmConfig, LvmVolumeOps};

const MIB: u64 = 1024 * 1024;

fn lvm_config() -> LvmConfig {
    LvmConfig {
        vg: "ksp-test".into(),
        thin_pool: "thin".into(),
        prefix: "ksp".into(),
        devices: vec!["/dev/sdb".into()],
        thin_pool_size_bytes: 0,
    }
}

fn lvm_engine_at(dir: &Path, capacity: u64) -> (Arc<PoolEngine>, Arc<dyn LvmVolumeOps>) {
    let ops: Arc<dyn LvmVolumeOps> =
        Arc::new(FileLvmOps::new(lvm_config(), dir.join("pool/lvm"), capacity).unwrap());
    let engine = PoolEngine::create_lvm_with_ops(
        dir.join("pool"),
        PoolOptions {
            pool_id: "pool-1".into(),
            node_name: "node-a".into(),
            capacity_bytes: capacity,
            extent_size_bytes: 4 * MIB,
        },
        Arc::clone(&ops),
    )
    .unwrap();
    (Arc::new(engine), ops)
}

fn lvm_engine() -> (tempfile::TempDir, Arc<PoolEngine>, Arc<dyn LvmVolumeOps>) {
    let dir = tempfile::tempdir().unwrap();
    let (engine, ops) = lvm_engine_at(dir.path(), 16 * MIB);
    (dir, engine, ops)
}

#[test]
fn creates_volume_as_thin_lv_and_routes_io_to_the_device() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, ops) = lvm_engine_at(dir.path(), 16 * MIB);
    assert!(engine.is_lvm());
    let info = engine.create_volume("vol-1", MIB, 1).unwrap();
    assert_eq!(info.size_bytes, MIB);
    assert_eq!(info.epoch, 1);

    let device = engine.replica_path("vol-1");
    assert_eq!(device, ops.device_path("ksp-v-vol-1"));
    assert!(device.starts_with(dir.path().join("pool/lvm")));
    assert!(!dir.path().join("pool/volumes/vol-1.img").exists());

    let mut data = vec![0u8; 4096];
    for (index, chunk) in data.chunks_mut(4).enumerate() {
        chunk.copy_from_slice(&(index as u32).to_le_bytes());
    }
    engine.write("vol-1", 4096, &data).unwrap();
    assert_eq!(engine.read("vol-1", 4096, 4096).unwrap(), data);
    assert_eq!(engine.read("vol-1", 0, 4096).unwrap(), vec![0u8; 4096]);
}

#[test]
fn pool_stats_come_from_lvm_usage() {
    let (_dir, engine, _ops) = lvm_engine();
    engine.create_volume("vol-1", 2 * MIB, 1).unwrap();
    let stats = engine.stats().unwrap();
    // FileLvmOps reports backing file lengths as used bytes.
    assert_eq!(stats.capacity_bytes, 16 * MIB);
    assert_eq!(stats.used_bytes, 2 * MIB);
    assert_eq!(stats.free_bytes, 14 * MIB);
    assert_eq!(stats.volume_count, 1);
}

#[test]
fn snapshot_uses_lvm_snapshot_and_stays_isolated_from_later_writes() {
    let (_dir, engine, ops) = lvm_engine();
    engine.create_volume("vol-1", MIB, 1).unwrap();
    let original = vec![0xABu8; 4096];
    engine.write("vol-1", 0, &original).unwrap();

    let snapshot = engine.create_snapshot("snap-1", "vol-1", 1).unwrap();
    assert!(snapshot.committed);
    assert_eq!(snapshot.volume_id, "vol-1");

    let changed = vec![0xCDu8; 4096];
    engine.write("vol-1", 0, &changed).unwrap();
    assert_eq!(engine.read("vol-1", 0, 4096).unwrap(), changed);
    assert_eq!(
        engine.read_from_snapshot("snap-1", 0, 4096).unwrap(),
        original
    );
    // The snapshot device exists under the snapshot LV name.
    assert!(ops.device_path("ksp-s-snap-1").exists());
}

#[test]
fn prepare_snapshot_gates_reads_until_commit() {
    let (_dir, engine, _ops) = lvm_engine();
    engine.create_volume("vol-1", MIB, 1).unwrap();
    engine.write("vol-1", 0, &[1u8; 4096]).unwrap();
    let prepared = engine.prepare_snapshot("snap-prep", "vol-1", 1).unwrap();
    assert!(!prepared.committed);
    let error = engine.read_from_snapshot("snap-prep", 0, 4096).unwrap_err();
    assert!(matches!(error, AppError::FailedPrecondition(_)));

    let committed = engine.commit_snapshot("snap-prep").unwrap();
    assert!(committed.committed);
    assert_eq!(
        engine.read_from_snapshot("snap-prep", 0, 4096).unwrap(),
        vec![1u8; 4096]
    );
}

#[test]
fn clone_is_independent_and_survives_snapshot_deletion() {
    let (_dir, engine, _ops) = lvm_engine();
    engine.create_volume("vol-1", MIB, 1).unwrap();
    engine.write("vol-1", 0, &[0x11u8; 4096]).unwrap();
    engine.create_snapshot("snap-1", "vol-1", 1).unwrap();
    let clone = engine.create_clone("vol-clone", "snap-1", 2).unwrap();
    assert_eq!(clone.volume_id, "vol-clone");
    assert_eq!(clone.size_bytes, MIB);
    assert_eq!(
        engine.read("vol-clone", 0, 4096).unwrap(),
        vec![0x11u8; 4096]
    );

    engine.write("vol-clone", 0, &[0x22u8; 4096]).unwrap();
    assert_eq!(
        engine.read("vol-clone", 0, 4096).unwrap(),
        vec![0x22u8; 4096]
    );
    assert_eq!(
        engine.read_from_snapshot("snap-1", 0, 4096).unwrap(),
        vec![0x11u8; 4096]
    );

    assert!(engine.delete_snapshot("snap-1").unwrap());
    assert_eq!(
        engine.read("vol-clone", 0, 4096).unwrap(),
        vec![0x22u8; 4096]
    );
    assert!(!engine.delete_snapshot("snap-1").unwrap());
}

#[test]
fn deleting_volume_keeps_snapshot_readable() {
    let (_dir, engine, _ops) = lvm_engine();
    engine.create_volume("vol-1", MIB, 1).unwrap();
    engine.write("vol-1", 0, &[0x33u8; 4096]).unwrap();
    engine.create_snapshot("snap-1", "vol-1", 1).unwrap();
    assert!(engine.delete_volume("vol-1").unwrap());
    assert!(engine.get_volume("vol-1").unwrap().is_none());
    assert_eq!(
        engine.read_from_snapshot("snap-1", 0, 4096).unwrap(),
        vec![0x33u8; 4096]
    );
}

#[test]
fn resize_grows_and_rolls_back_the_logical_volume() {
    let (_dir, engine, _ops) = lvm_engine();
    engine.create_volume("vol-1", MIB, 1).unwrap();
    let grown = engine.expand_volume("vol-1", 2 * MIB, 2).unwrap();
    assert_eq!(grown.size_bytes, 2 * MIB);
    assert_eq!(grown.epoch, 2);
    let tail = vec![0x7Eu8; 4096];
    engine.write("vol-1", 2 * MIB - 4096, &tail).unwrap();
    assert_eq!(engine.read("vol-1", 2 * MIB - 4096, 4096).unwrap(), tail);

    let rolled = engine.rollback_expand_volume("vol-1", MIB).unwrap();
    assert_eq!(rolled.size_bytes, MIB);
    let error = engine.read("vol-1", 2 * MIB - 4096, 4096).unwrap_err();
    assert!(matches!(error, AppError::InvalidArgument(_)));
}

#[test]
fn delete_volume_is_idempotent_on_lvm() {
    let (_dir, engine, _ops) = lvm_engine();
    engine.create_volume("vol-1", MIB, 1).unwrap();
    assert!(engine.delete_volume("vol-1").unwrap());
    assert!(!engine.delete_volume("vol-1").unwrap());
}

#[test]
fn lvm_pool_reopens_with_injected_backend_and_keeps_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, ops) = lvm_engine_at(dir.path(), 16 * MIB);
    engine.create_volume("vol-1", MIB, 3).unwrap();
    engine.write("vol-1", 0, &[0x44u8; 4096]).unwrap();
    engine.create_snapshot("snap-1", "vol-1", 1).unwrap();
    assert!(dir.path().join("pool/lvm.json").exists());
    drop(engine);

    let reopened =
        PoolEngine::open_with_lvm_ops(dir.path().join("pool"), Arc::clone(&ops)).unwrap();
    assert!(reopened.is_lvm());
    assert_eq!(reopened.get_volume("vol-1").unwrap().unwrap().epoch, 3);
    assert_eq!(reopened.read("vol-1", 0, 4096).unwrap(), vec![0x44u8; 4096]);
    assert_eq!(
        reopened.read_from_snapshot("snap-1", 0, 4096).unwrap(),
        vec![0x44u8; 4096]
    );
    let snapshot = reopened.get_snapshot("snap-1").unwrap().unwrap();
    assert!(snapshot.committed);
    // Refcount scrub is a no-op because the thin pool owns refcounts.
    let report = reopened.scrub_refcounts().unwrap();
    assert_eq!(report.mismatched_extents, 0);
}

#[test]
fn reopen_removes_orphaned_managed_lvs_from_a_crash() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, ops) = lvm_engine_at(dir.path(), 16 * MIB);
    engine.create_volume("vol-1", MIB, 1).unwrap();
    engine.write("vol-1", 0, &[0x42u8; 4096]).unwrap();
    // Simulate a crash after lvcreate but before the journal record.
    ops.create_volume("ksp-v-orphan", MIB).unwrap();
    // An unrelated LV (not matching the pool prefix) must be left alone.
    ops.create_volume("other-tool-data", MIB).unwrap();
    drop(engine);

    let reopened =
        PoolEngine::open_with_lvm_ops(dir.path().join("pool"), Arc::clone(&ops)).unwrap();
    assert_eq!(reopened.read("vol-1", 0, 4096).unwrap(), vec![0x42u8; 4096]);
    assert!(!ops.volume_exists("ksp-v-orphan").unwrap());
    assert!(ops.volume_exists("other-tool-data").unwrap());
}

#[test]
fn reopen_fails_when_metadata_lv_is_missing_or_too_small() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, ops) = lvm_engine_at(dir.path(), 16 * MIB);
    engine.create_volume("vol-1", MIB, 1).unwrap();
    drop(engine);
    ops.delete_volume("ksp-v-vol-1").unwrap();
    let error =
        PoolEngine::open_with_lvm_ops(dir.path().join("pool"), Arc::clone(&ops)).unwrap_err();
    assert!(matches!(error, AppError::Storage(_)));
    assert!(error.to_string().contains("missing"));

    let dir = tempfile::tempdir().unwrap();
    let (engine, ops) = lvm_engine_at(dir.path(), 16 * MIB);
    engine.create_volume("vol-1", MIB, 1).unwrap();
    drop(engine);
    ops.resize_volume("ksp-v-vol-1", MIB / 2, true).unwrap();
    let error =
        PoolEngine::open_with_lvm_ops(dir.path().join("pool"), Arc::clone(&ops)).unwrap_err();
    assert!(matches!(error, AppError::Storage(_)));
    assert!(error.to_string().contains("smaller"));
}

#[test]
fn lvm_devices_are_referenced_from_lvm_json() {
    let dir = tempfile::tempdir().unwrap();
    let (_engine, _ops) = lvm_engine_at(dir.path(), 16 * MIB);
    let json = std::fs::read_to_string(dir.path().join("pool/lvm.json")).unwrap();
    let saved: LvmConfig = serde_json::from_str(&json).unwrap();
    assert_eq!(saved, lvm_config());
}

#[test]
fn versioned_writes_and_fencing_work_on_lvm() {
    let (_dir, engine, _ops) = lvm_engine();
    engine.create_volume("vol-1", MIB, 1).unwrap();
    assert!(
        engine
            .set_lease("vol-1", 1, "node-a", "lease-1", "tok-1")
            .unwrap()
    );
    let write = kubernetes_storage::engine::VersionedWrite {
        volume_id: "vol-1",
        epoch: 1,
        seq: 1,
        request_id: "req-1",
        owner_node: "node-a",
        lease_id: "lease-1",
        fencing_token: "tok-1",
        offset: 0,
        data: &[0x55u8; 4096],
    };
    let applied = engine.write_versioned(&write).unwrap();
    assert_eq!(applied.applied_seq, 1);
    // Duplicate request identity is idempotent.
    let repeated = engine.write_versioned(&write).unwrap();
    assert_eq!(repeated.applied_seq, 1);
    assert_eq!(engine.read("vol-1", 0, 4096).unwrap(), vec![0x55u8; 4096]);

    let read = kubernetes_storage::engine::VersionedRead {
        volume_id: "vol-1",
        epoch: 1,
        min_seq: 1,
        owner_node: "node-a",
        lease_id: "lease-1",
        fencing_token: "tok-1",
        offset: 0,
        length: 4096,
    };
    let result = engine.read_versioned(&read).unwrap();
    assert_eq!(result.applied_seq, 1);
    assert_eq!(result.data, vec![0x55u8; 4096]);

    let stale = kubernetes_storage::engine::VersionedWrite { epoch: 0, ..write };
    assert!(matches!(
        engine.write_versioned(&stale).unwrap_err(),
        AppError::FailedPrecondition(_)
    ));
    let bad_token = kubernetes_storage::engine::VersionedWrite {
        fencing_token: "wrong",
        ..write
    };
    assert!(matches!(
        engine.write_versioned(&bad_token).unwrap_err(),
        AppError::PermissionDenied(_)
    ));
}

#[test]
fn content_checksum_reads_the_logical_volume() {
    let (_dir, engine, _ops) = lvm_engine();
    engine.create_volume("vol-1", MIB, 1).unwrap();
    engine.write("vol-1", 0, &[0x66u8; 4096]).unwrap();
    let first = engine.content_checksum("vol-1").unwrap();
    engine.write("vol-1", 0, &[0x77u8; 4096]).unwrap();
    let second = engine.content_checksum("vol-1").unwrap();
    assert_ne!(first, second);
}

#[test]
fn agent_reports_lv_device_path_as_replica_path() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, ops) = lvm_engine_at(dir.path(), 16 * MIB);
    let config = AppConfig {
        node_name: "node-a".into(),
        enable_loop_mounts: true,
        ..Default::default()
    };
    let agent = AgentService::new(
        &config,
        dir.path().join("pool"),
        Arc::clone(&engine),
        Arc::new(Metrics::new()),
    );
    let created = agent
        .do_create_replica(&kubernetes_storage::proto::ksp::CreateReplicaRequest {
            volume_id: "vol-1".into(),
            replica_id: "rep-1".into(),
            size_bytes: MIB,
            epoch: 1,
        })
        .unwrap();
    assert_eq!(
        created.pool_path,
        ops.device_path("ksp-v-vol-1").to_string_lossy()
    );
    assert_eq!(
        agent.replica_path("vol-1"),
        ops.device_path("ksp-v-vol-1").to_string_lossy()
    );

    let write = agent
        .do_write_blocks(&kubernetes_storage::proto::ksp::WriteBlocksRequest {
            volume_id: "vol-1".into(),
            replica_id: "rep-1".into(),
            offset: 0,
            data: vec![0x88u8; 4096],
            epoch: 1,
            seq: 0,
            request_id: String::new(),
            owner_node: String::new(),
            lease_id: String::new(),
            fencing_token: String::new(),
        })
        .unwrap();
    assert!(write.ok);
    let read = agent
        .do_read_blocks(&kubernetes_storage::proto::ksp::ReadBlocksRequest {
            volume_id: "vol-1".into(),
            replica_id: "rep-1".into(),
            offset: 0,
            length: 4096,
            epoch: 0,
            min_seq: 0,
            owner_node: String::new(),
            lease_id: String::new(),
            fencing_token: String::new(),
        })
        .unwrap();
    assert!(read.ok);
    assert_eq!(read.data, vec![0x88u8; 4096]);
}

#[test]
fn agent_snapshot_flow_on_lvm() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, _ops) = lvm_engine_at(dir.path(), 16 * MIB);
    let config = AppConfig {
        node_name: "node-a".into(),
        ..Default::default()
    };
    let agent = AgentService::new(
        &config,
        dir.path().join("pool"),
        Arc::clone(&engine),
        Arc::new(Metrics::new()),
    );
    agent
        .do_create_replica(&kubernetes_storage::proto::ksp::CreateReplicaRequest {
            volume_id: "vol-1".into(),
            replica_id: "rep-1".into(),
            size_bytes: MIB,
            epoch: 1,
        })
        .unwrap();
    engine.write("vol-1", 0, &[0x99u8; 4096]).unwrap();
    agent
        .do_prepare_snapshot(&kubernetes_storage::proto::ksp::PrepareSnapshotRequest {
            snapshot_id: "snap-1".into(),
            volume_id: "vol-1".into(),
            committed_seq: 4,
        })
        .unwrap();
    agent
        .do_commit_snapshot(&kubernetes_storage::proto::ksp::CommitSnapshotRequest {
            snapshot_id: "snap-1".into(),
        })
        .unwrap();
    let read = agent
        .do_read_snapshot(&kubernetes_storage::proto::ksp::ReadSnapshotRequest {
            snapshot_id: "snap-1".into(),
            offset: 0,
            length: 4096,
        })
        .unwrap();
    assert!(read.ok);
    assert_eq!(read.data, vec![0x99u8; 4096]);
    assert_eq!(read.committed_seq, 4);
}

#[derive(Default)]
struct LvmFakeBackend {
    staged_lvs: Mutex<Vec<(String, String, String)>>,
    expanded_lvs: Mutex<Vec<(String, String, String)>>,
}

impl MountBackend for LvmFakeBackend {
    fn is_mounted(&self, _path: &str) -> bool {
        false
    }
    fn publish(&self, _staging: &str, _target: &str, _readonly: bool) -> Result<(), AppError> {
        Ok(())
    }
    fn unpublish(&self, _target: &str) -> Result<(), AppError> {
        Ok(())
    }
    fn stats(&self, _path: &str) -> Result<VolumeStats, AppError> {
        Ok(VolumeStats::default())
    }
    fn stage_lv(&self, device: &str, staging: &str, fs_type: &str) -> Result<(), AppError> {
        self.staged_lvs.lock().unwrap().push((
            device.to_string(),
            staging.to_string(),
            fs_type.to_string(),
        ));
        Ok(())
    }
    fn unstage_lv(&self, _device: &str, _staging: &str) -> Result<(), AppError> {
        Ok(())
    }
    fn expand_lv(&self, device: &str, path: &str, fs_type: &str) -> Result<(), AppError> {
        self.expanded_lvs.lock().unwrap().push((
            device.to_string(),
            path.to_string(),
            fs_type.to_string(),
        ));
        Ok(())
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

#[test]
fn csi_node_stages_and_expands_the_lv_device_in_lvm_mode() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, _ops) = lvm_engine_at(dir.path(), 16 * MIB);
    engine.create_volume("vol-1", MIB, 1).unwrap();
    let config = AppConfig {
        node_name: "node-a".into(),
        enable_loop_mounts: true,
        ..Default::default()
    };
    let agent = Arc::new(AgentService::new(
        &config,
        dir.path().join("pool"),
        Arc::clone(&engine),
        Arc::new(Metrics::new()),
    ));
    let backend = Arc::new(LvmFakeBackend::default());
    let service = CsiNode::new(
        "node-a",
        agent,
        Arc::clone(&backend) as Arc<dyn MountBackend>,
        Arc::new(Metrics::new()),
    )
    .with_lvm(lvm_config());

    service
        .do_stage(&NodeStageVolumeRequest {
            volume_id: "vol-1".into(),
            publish_context: Default::default(),
            staging_target_path: "/var/lib/kubelet/staging/vol-1".into(),
            volume_capability: capability(),
            secrets: Default::default(),
            volume_context: Default::default(),
        })
        .unwrap();
    {
        let staged = backend.staged_lvs.lock().unwrap();
        assert_eq!(staged.len(), 1);
        assert_eq!(staged[0].0, "/dev/ksp-test/ksp-v-vol-1");
        assert_eq!(staged[0].1, "/var/lib/kubelet/staging/vol-1");
        assert_eq!(staged[0].2, "ext4");
    }

    service
        .do_expand(&NodeExpandVolumeRequest {
            volume_id: "vol-1".into(),
            volume_path: "/var/lib/kubelet/staging/vol-1".into(),
            capacity_range: None,
            staging_target_path: String::new(),
            volume_capability: capability(),
            secrets: Default::default(),
        })
        .unwrap();
    let expanded = backend.expanded_lvs.lock().unwrap();
    assert_eq!(expanded.len(), 1);
    assert_eq!(expanded[0].0, "/dev/ksp-test/ksp-v-vol-1");
    assert_eq!(expanded[0].2, "ext4");
}

#[test]
fn csi_node_in_lvm_mode_requires_an_existing_agent_policy() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, _ops) = lvm_engine_at(dir.path(), 16 * MIB);
    engine.create_volume("vol-1", MIB, 1).unwrap();
    let config = AppConfig {
        node_name: "node-a".into(),
        enable_loop_mounts: false,
        ..Default::default()
    };
    let agent = Arc::new(AgentService::new(
        &config,
        dir.path().join("pool"),
        Arc::clone(&engine),
        Arc::new(Metrics::new()),
    ));
    let backend = Arc::new(LvmFakeBackend::default());
    let service = CsiNode::new(
        "node-a",
        agent,
        Arc::clone(&backend) as Arc<dyn MountBackend>,
        Arc::new(Metrics::new()),
    )
    .with_lvm(lvm_config());
    let error = service
        .do_stage(&NodeStageVolumeRequest {
            volume_id: "vol-1".into(),
            publish_context: Default::default(),
            staging_target_path: "/var/lib/kubelet/staging/vol-1".into(),
            volume_capability: capability(),
            secrets: Default::default(),
            volume_context: Default::default(),
        })
        .unwrap_err();
    assert!(matches!(error, AppError::PermissionDenied(_)));
    assert!(backend.staged_lvs.lock().unwrap().is_empty());
}

#[test]
fn lvm_stage_rejects_bad_volume_ids_before_touching_the_backend() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, _ops) = lvm_engine_at(dir.path(), 16 * MIB);
    let config = AppConfig {
        node_name: "node-a".into(),
        enable_loop_mounts: true,
        ..Default::default()
    };
    let agent = Arc::new(AgentService::new(
        &config,
        dir.path().join("pool"),
        Arc::clone(&engine),
        Arc::new(Metrics::new()),
    ));
    let backend = Arc::new(LvmFakeBackend::default());
    let service = CsiNode::new(
        "node-a",
        agent,
        Arc::clone(&backend) as Arc<dyn MountBackend>,
        Arc::new(Metrics::new()),
    )
    .with_lvm(lvm_config());
    let error = service
        .do_stage(&NodeStageVolumeRequest {
            volume_id: "../escape".into(),
            publish_context: Default::default(),
            staging_target_path: "/var/lib/kubelet/staging/vol-1".into(),
            volume_capability: capability(),
            secrets: Default::default(),
            volume_context: Default::default(),
        })
        .unwrap_err();
    assert!(matches!(error, AppError::InvalidArgument(_)));
    assert!(backend.staged_lvs.lock().unwrap().is_empty());
}

#[test]
fn lvm_config_defaults_and_ignores_the_removed_backend_field() {
    let config = AppConfig::default();
    assert_eq!(config.lvm_vg, "ksp");
    assert_eq!(config.lvm_thin_pool, "thin");
    assert_eq!(config.lvm_lv_prefix, "ksp");
    assert_eq!(config.lvm_config(), lvm_config_with_defaults());

    let mut value = serde_json::to_value(AppConfig::default()).unwrap();
    let object = value.as_object_mut().unwrap();
    assert!(object.get("storage_backend").is_none());
    for field in [
        "lvm_vg",
        "lvm_thin_pool",
        "lvm_lv_prefix",
        "lvm_devices",
        "lvm_thin_pool_size_bytes",
    ] {
        object.remove(field);
    }
    object.insert("storage_backend".into(), "file".into());
    let loaded: AppConfig = serde_json::from_value(value).unwrap();
    assert_eq!(loaded.lvm_vg, "ksp");
    assert_eq!(loaded.lvm_config(), lvm_config_with_defaults());
}

#[test]
fn open_lvm_rejects_a_non_lvm_pool() {
    let dir = tempfile::tempdir().unwrap();
    let pool_dir = dir.path().join("pool");
    PoolEngine::create(
        &pool_dir,
        PoolOptions {
            pool_id: "pool-legacy".into(),
            node_name: "node-a".into(),
            capacity_bytes: 16 * MIB,
            extent_size_bytes: MIB,
        },
    )
    .unwrap();
    let error = PoolEngine::open_lvm(&pool_dir).unwrap_err();
    assert!(matches!(error, AppError::Configuration(_)));
}

fn lvm_config_with_defaults() -> LvmConfig {
    LvmConfig {
        vg: "ksp".into(),
        thin_pool: "thin".into(),
        prefix: "ksp".into(),
        devices: Vec::new(),
        thin_pool_size_bytes: 0,
    }
}

#[test]
fn invalid_lvm_names_are_rejected_by_the_config() {
    let bad_vg = AppConfig {
        lvm_vg: "../bad".into(),
        ..Default::default()
    };
    assert!(bad_vg.lvm_config().validate().is_err());
    let bad_device = AppConfig {
        lvm_devices: vec![relative_device()],
        ..Default::default()
    };
    assert!(bad_device.lvm_config().validate().is_err());
}

fn relative_device() -> String {
    "sdb".to_string()
}
