//! Phase 3, Step 3.1: snapshot (copy-on-write) tests.

use std::sync::Arc;
use std::time::Instant;

use kubernetes_storage::agent::api::{AgentApi, InProcessAgent};
use kubernetes_storage::agent::service::AgentService;
use kubernetes_storage::controlplane::api::ControlApi;
use kubernetes_storage::controlplane::{ControlPlane, ControlPlaneConfig};
use kubernetes_storage::core::config::AppConfig;
use kubernetes_storage::core::domain::{MIB, VolumeSpec};
use kubernetes_storage::core::ids::NodeId;
use kubernetes_storage::csi::CsiController;
use kubernetes_storage::engine::scrub::scrub_pool_refcounts;
use kubernetes_storage::engine::{PoolEngine, PoolOptions};
use kubernetes_storage::observability::Metrics;
use kubernetes_storage::proto::csi::controller_server::Controller;
use kubernetes_storage::proto::csi::{
    CreateSnapshotRequest, DeleteSnapshotRequest, ListSnapshotsRequest,
};
use kubernetes_storage::proto::ksp::{
    CreateSnapshotRequest as KspCreateSnapshotRequest,
    ListSnapshotsRequest as KspListSnapshotsRequest, RegisterNodeRequest, SnapshotInfo,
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
            pool_id: "pool-snap".into(),
            node_name: "node-a".into(),
            capacity_bytes: EXTENT * extents,
            extent_size_bytes: EXTENT,
        },
    )
    .unwrap()
}

#[test]
fn snapshot_captures_point_in_time_data() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_in(dir.path(), 32);
    engine.create_volume("vol-1", EXTENT * 2, 1).unwrap();
    let old = pattern(1, 8192);
    engine.write("vol-1", 0, &old).unwrap();
    let snap = engine.create_snapshot("snap-1", "vol-1", 0).unwrap();
    assert!(snap.committed);
    assert_eq!(snap.size_bytes, EXTENT * 2);
    assert_eq!(engine.read_from_snapshot("snap-1", 0, 8192).unwrap(), old);
}

#[test]
fn write_after_snapshot_does_not_change_snapshot_data() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_in(dir.path(), 32);
    engine.create_volume("vol-1", EXTENT * 2, 1).unwrap();
    let old = pattern(2, 8192);
    let new = pattern(9, 8192);
    engine.write("vol-1", 0, &old).unwrap();
    engine.create_snapshot("snap-1", "vol-1", 0).unwrap();
    engine.write("vol-1", 0, &new).unwrap();
    assert_eq!(engine.read("vol-1", 0, 8192).unwrap(), new);
    assert_eq!(engine.read_from_snapshot("snap-1", 0, 8192).unwrap(), old);
}

#[test]
fn cow_allocates_new_extent_and_keeps_snapshot_reference() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_in(dir.path(), 32);
    engine.create_volume("vol-1", EXTENT, 1).unwrap();
    engine.write("vol-1", 0, &pattern(3, 4096)).unwrap();
    assert_eq!(engine.stats().unwrap().used_extents, 1);
    engine.create_snapshot("snap-1", "vol-1", 0).unwrap();
    // Snapshot shares the extent: still one used extent, two references.
    assert_eq!(engine.stats().unwrap().used_extents, 1);
    engine.write("vol-1", 0, &pattern(4, 4096)).unwrap();
    assert_eq!(engine.stats().unwrap().used_extents, 2);
    let report = engine.scrub_refcounts().unwrap();
    assert_eq!(report.mismatched_extents, 0);
}

#[test]
fn repeated_cow_writes_do_not_copy_the_same_extent_twice() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_in(dir.path(), 32);
    engine.create_volume("vol-1", EXTENT * 2, 1).unwrap();
    engine.write("vol-1", 0, &pattern(5, 4096)).unwrap();
    engine.create_snapshot("snap-1", "vol-1", 0).unwrap();
    engine.write("vol-1", 0, &pattern(6, 4096)).unwrap();
    let after_first = engine.stats().unwrap().used_extents;
    engine.write("vol-1", 0, &pattern(7, 4096)).unwrap();
    engine.write("vol-1", 4096, &pattern(8, 4096)).unwrap();
    assert_eq!(engine.stats().unwrap().used_extents, after_first);
    assert_eq!(
        engine.read_from_snapshot("snap-1", 0, 4096).unwrap(),
        pattern(5, 4096)
    );
}

#[test]
fn sparse_extent_written_after_snapshot_reads_zero_in_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_in(dir.path(), 32);
    engine.create_volume("vol-1", EXTENT, 1).unwrap();
    engine.create_snapshot("snap-1", "vol-1", 0).unwrap();
    engine.write("vol-1", 0, &pattern(11, 4096)).unwrap();
    let snap = engine.read_from_snapshot("snap-1", 0, 4096).unwrap();
    assert!(snap.iter().all(|b| *b == 0));
    assert_eq!(engine.read("vol-1", 0, 4096).unwrap(), pattern(11, 4096));
}

#[test]
fn multiple_snapshots_keep_separate_versions_and_refcounts() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_in(dir.path(), 32);
    engine.create_volume("vol-1", EXTENT * 2, 1).unwrap();
    for (seed, snap) in [(1u8, "snap-1"), (2, "snap-2"), (3, "snap-3")] {
        engine.write("vol-1", 0, &pattern(seed, 4096)).unwrap();
        engine.create_snapshot(snap, "vol-1", seed as u64).unwrap();
    }
    engine.write("vol-1", 0, &pattern(4, 4096)).unwrap();
    assert_eq!(
        engine.read_from_snapshot("snap-1", 0, 4096).unwrap(),
        pattern(1, 4096)
    );
    assert_eq!(
        engine.read_from_snapshot("snap-2", 0, 4096).unwrap(),
        pattern(2, 4096)
    );
    assert_eq!(
        engine.read_from_snapshot("snap-3", 0, 4096).unwrap(),
        pattern(3, 4096)
    );
    assert_eq!(engine.read("vol-1", 0, 4096).unwrap(), pattern(4, 4096));
    let report = engine.scrub_refcounts().unwrap();
    assert_eq!(report.mismatched_extents, 0);
    assert_eq!(report.expected_total, 4);
}

#[test]
fn delete_snapshot_frees_unreferenced_extents() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_in(dir.path(), 32);
    engine.create_volume("vol-1", EXTENT, 1).unwrap();
    engine.write("vol-1", 0, &pattern(1, 4096)).unwrap();
    engine.create_snapshot("snap-1", "vol-1", 0).unwrap();
    engine.write("vol-1", 0, &pattern(2, 4096)).unwrap();
    assert_eq!(engine.stats().unwrap().used_extents, 2);
    assert!(engine.delete_snapshot("snap-1").unwrap());
    assert_eq!(engine.stats().unwrap().used_extents, 1);
    assert_eq!(engine.read("vol-1", 0, 4096).unwrap(), pattern(2, 4096));
    assert_eq!(engine.scrub_refcounts().unwrap().mismatched_extents, 0);
}

#[test]
fn delete_snapshot_is_idempotent_and_read_fails_after_delete() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_in(dir.path(), 32);
    engine.create_volume("vol-1", EXTENT, 1).unwrap();
    engine.create_snapshot("snap-1", "vol-1", 0).unwrap();
    assert!(engine.delete_snapshot("snap-1").unwrap());
    assert!(!engine.delete_snapshot("snap-1").unwrap());
    assert!(engine.read_from_snapshot("snap-1", 0, 4096).is_err());
}

#[test]
fn snapshot_survives_source_volume_delete() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_in(dir.path(), 32);
    engine.create_volume("vol-1", EXTENT * 2, 1).unwrap();
    engine.write("vol-1", 0, &pattern(13, 8192)).unwrap();
    engine.create_snapshot("snap-1", "vol-1", 0).unwrap();
    engine.delete_volume("vol-1").unwrap();
    assert_eq!(
        engine.read_from_snapshot("snap-1", 0, 8192).unwrap(),
        pattern(13, 8192)
    );
    assert_eq!(
        engine.read_from_snapshot("snap-1", 8192, 4096).unwrap(),
        vec![0u8; 4096]
    );
}

#[test]
fn snapshot_and_cow_state_survive_engine_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = engine_in(dir.path(), 32);
        engine.create_volume("vol-1", EXTENT, 1).unwrap();
        engine.write("vol-1", 0, &pattern(1, 4096)).unwrap();
        engine.create_snapshot("snap-1", "vol-1", 0).unwrap();
        engine.write("vol-1", 0, &pattern(2, 4096)).unwrap();
    }
    let engine = PoolEngine::open(dir.path()).unwrap();
    assert_eq!(
        engine.read_from_snapshot("snap-1", 0, 4096).unwrap(),
        pattern(1, 4096)
    );
    assert_eq!(engine.read("vol-1", 0, 4096).unwrap(), pattern(2, 4096));
    assert_eq!(engine.list_snapshots().unwrap().len(), 1);
    assert_eq!(engine.scrub_refcounts().unwrap().mismatched_extents, 0);
}

#[test]
fn prepared_snapshot_is_not_readable_until_committed() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_in(dir.path(), 32);
    engine.create_volume("vol-1", EXTENT, 1).unwrap();
    engine.write("vol-1", 0, &pattern(3, 4096)).unwrap();
    let prepared = engine.prepare_snapshot("snap-p", "vol-1", 7).unwrap();
    assert!(!prepared.committed);
    assert!(engine.read_from_snapshot("snap-p", 0, 4096).is_err());
    let committed = engine.commit_snapshot("snap-p").unwrap();
    assert!(committed.committed);
    assert_eq!(
        engine.read_from_snapshot("snap-p", 0, 4096).unwrap(),
        pattern(3, 4096)
    );
    // Deleting a prepared snapshot releases it without affecting the volume.
    assert!(engine.delete_snapshot("snap-p").unwrap());
    assert_eq!(engine.read("vol-1", 0, 4096).unwrap(), pattern(3, 4096));
}

#[test]
fn snapshot_creation_is_idempotent_and_rejects_conflicting_ids() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_in(dir.path(), 32);
    engine.create_volume("vol-1", EXTENT, 1).unwrap();
    let first = engine.create_snapshot("snap-1", "vol-1", 4).unwrap();
    let again = engine.create_snapshot("snap-1", "vol-1", 4).unwrap();
    assert_eq!(first, again);
    assert!(engine.create_snapshot("snap-1", "vol-1", 5).is_err());
    engine.create_volume("vol-2", EXTENT, 1).unwrap();
    assert!(engine.create_snapshot("snap-1", "vol-2", 4).is_err());
    assert!(engine.create_snapshot("../bad", "vol-1", 4).is_err());
    assert!(engine.create_snapshot("snap-x", "../bad", 4).is_err());
}

#[test]
fn corrupt_snapshot_extent_is_detected_on_read() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_in(dir.path(), 32);
    engine.create_volume("vol-1", EXTENT, 1).unwrap();
    engine.write("vol-1", 0, &pattern(1, 4096)).unwrap();
    engine.create_snapshot("snap-1", "vol-1", 0).unwrap();
    engine.write("vol-1", 0, &pattern(2, 4096)).unwrap();
    let path = kubernetes_storage::engine::pool::snapshot_data_path(dir.path(), "snap-1");
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[0] ^= 0xff;
    std::fs::write(&path, bytes).unwrap();
    let error = engine.read_from_snapshot("snap-1", 0, 4096).unwrap_err();
    assert!(error.to_string().contains("checksum mismatch"));
}

#[test]
fn refcount_scrub_reports_clean_and_detects_injected_anomalies() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_in(dir.path(), 32);
    engine.create_volume("vol-1", EXTENT, 1).unwrap();
    engine.write("vol-1", 0, &pattern(7, 4096)).unwrap();
    engine.create_snapshot("snap-1", "vol-1", 0).unwrap();
    let clean = scrub_pool_refcounts(&engine).unwrap();
    assert_eq!(clean.mismatched_extents, 0);
    assert_eq!(clean.checked_extents, 1);

    // Corrupt the stored count for physical extent 0.
    engine.debug_set_extent_refcount(0, 99).unwrap();
    let report = scrub_pool_refcounts(&engine).unwrap();
    assert_eq!(report.mismatched_extents, 1);
    assert_eq!(report.stored_total, 99);
    assert_eq!(report.expected_total, 2);

    // An unreferenced non-zero count is also reported.
    engine.debug_set_extent_refcount(0, 2).unwrap();
    engine.debug_set_extent_refcount(7, 1).unwrap();
    let orphan = scrub_pool_refcounts(&engine).unwrap();
    assert_eq!(orphan.unreferenced_nonzero, vec![7]);
    assert_eq!(orphan.mismatched_extents, 1);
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
    enable_snapshots: bool,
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
                enable_snapshots,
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
                storage_capacity_bytes: EXTENT * 256,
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

#[tokio::test]
async fn replicated_snapshot_exists_on_all_replicas_at_same_sequence() {
    let (_nodes, control) = cluster(3, true).await;
    let volume = control.create_volume("data", volume_spec(3)).await.unwrap();
    let old = pattern(21, 8192);
    control
        .write_data(&volume.id.to_string(), 0, old.clone())
        .await
        .unwrap();
    let snapshot = control
        .create_snapshot(&volume.id.to_string(), "snap-1")
        .await
        .unwrap();
    assert_eq!(snapshot.committed_seq, 0);
    assert_eq!(snapshot.size_bytes, 2 * MIB);
    assert_eq!(snapshot.volume_id, volume.id.to_string());
    // Idempotent by name.
    let again = control
        .create_snapshot(&volume.id.to_string(), "snap-1")
        .await
        .unwrap();
    assert_eq!(again.snapshot_id, snapshot.snapshot_id);

    // Every replica has the snapshot and returns the same old data.
    for (_, agent) in &_nodes {
        let response = agent
            .read_snapshot(kubernetes_storage::proto::ksp::ReadSnapshotRequest {
                snapshot_id: snapshot.snapshot_id.clone(),
                offset: 0,
                length: 8192,
            })
            .await
            .unwrap();
        assert!(response.ok, "{}", response.error);
        assert_eq!(response.data, old);
    }
    let listed = control
        .list_snapshots(&volume.id.to_string())
        .await
        .unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].snapshot_id, snapshot.snapshot_id);
}

#[tokio::test]
async fn replicated_snapshot_keeps_old_data_after_copy_on_write() {
    let (nodes, control) = cluster(3, true).await;
    let volume = control.create_volume("data", volume_spec(3)).await.unwrap();
    let old = pattern(31, 8192);
    let new = pattern(32, 8192);
    let volume_id = volume.id.to_string();
    control
        .write_data(&volume_id, 0, old.clone())
        .await
        .unwrap();
    let snapshot = control.create_snapshot(&volume_id, "snap-1").await.unwrap();
    control
        .write_data(&volume_id, 0, new.clone())
        .await
        .unwrap();
    for (_, agent) in &nodes {
        let response = agent
            .read_snapshot(kubernetes_storage::proto::ksp::ReadSnapshotRequest {
                snapshot_id: snapshot.snapshot_id.clone(),
                offset: 0,
                length: 8192,
            })
            .await
            .unwrap();
        assert!(response.ok, "{}", response.error);
        assert_eq!(response.data, old);
        assert_eq!(response.committed_seq, snapshot.committed_seq);
    }
    assert_eq!(control.read_data(&volume_id, 0, 8192).await.unwrap(), new);
}

#[tokio::test]
async fn snapshot_and_delete_are_replicated_to_all_replicas() {
    let (nodes, control) = cluster(3, true).await;
    let volume = control.create_volume("data", volume_spec(3)).await.unwrap();
    let volume_id = volume.id.to_string();
    control
        .write_data(&volume_id, 0, pattern(41, 4096))
        .await
        .unwrap();
    let snapshot = control.create_snapshot(&volume_id, "snap-1").await.unwrap();
    for (_, agent) in &nodes {
        let response = agent
            .read_snapshot(kubernetes_storage::proto::ksp::ReadSnapshotRequest {
                snapshot_id: snapshot.snapshot_id.clone(),
                offset: 0,
                length: 4096,
            })
            .await
            .unwrap();
        assert!(response.ok);
    }
    control
        .delete_snapshot(&snapshot.snapshot_id)
        .await
        .unwrap();
    assert!(control.list_snapshots(&volume_id).await.unwrap().is_empty());
    for (_, agent) in &nodes {
        let response = agent
            .read_snapshot(kubernetes_storage::proto::ksp::ReadSnapshotRequest {
                snapshot_id: snapshot.snapshot_id.clone(),
                offset: 0,
                length: 4096,
            })
            .await
            .unwrap();
        assert!(!response.ok);
    }
}

#[tokio::test]
async fn disabled_snapshots_are_rejected_but_volume_io_keeps_working() {
    let (_nodes, control) = cluster(1, false).await;
    let volume = control.create_volume("data", volume_spec(1)).await.unwrap();
    let volume_id = volume.id.to_string();
    control
        .write_data(&volume_id, 0, pattern(51, 4096))
        .await
        .unwrap();
    let error = control
        .create_snapshot(&volume_id, "snap-1")
        .await
        .unwrap_err();
    assert!(error.to_string().contains("snapshots are disabled"));
    assert_eq!(
        control.read_data(&volume_id, 0, 4096).await.unwrap(),
        pattern(51, 4096)
    );
    assert!(
        control
            .list_snapshots("")
            .await
            .unwrap_err()
            .to_string()
            .contains("disabled")
    );
}

#[tokio::test]
async fn csi_snapshot_create_list_delete_lifecycle() {
    let (_nodes, control) = cluster(1, true).await;
    let volume = control.create_volume("data", volume_spec(1)).await.unwrap();
    let volume_id = volume.id.to_string();
    control
        .write_data(&volume_id, 0, pattern(61, 4096))
        .await
        .unwrap();
    let controller = CsiController::new(
        Arc::clone(&control) as Arc<dyn ControlApi>,
        Arc::new(Metrics::new()),
    );
    let created = controller
        .create_snapshot(tonic::Request::new(CreateSnapshotRequest {
            source_volume_id: volume_id.clone(),
            name: "snap-1".into(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner()
        .snapshot
        .unwrap();
    assert_eq!(created.source_volume_id, volume_id);
    assert_eq!(created.size_bytes, 2 * MIB as i64);
    assert!(created.ready_to_use);
    assert!(created.creation_time.is_some());

    let listed = controller
        .list_snapshots(tonic::Request::new(ListSnapshotsRequest {
            source_volume_id: volume_id.clone(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(listed.entries.len(), 1);
    assert_eq!(
        listed.entries[0].snapshot.as_ref().unwrap().snapshot_id,
        created.snapshot_id
    );

    controller
        .delete_snapshot(tonic::Request::new(DeleteSnapshotRequest {
            snapshot_id: created.snapshot_id.clone(),
            ..Default::default()
        }))
        .await
        .unwrap();
    // Idempotent delete.
    controller
        .delete_snapshot(tonic::Request::new(DeleteSnapshotRequest {
            snapshot_id: created.snapshot_id,
            ..Default::default()
        }))
        .await
        .unwrap();
    let empty = controller
        .list_snapshots(tonic::Request::new(ListSnapshotsRequest::default()))
        .await
        .unwrap()
        .into_inner();
    assert!(empty.entries.is_empty());
}

#[tokio::test]
async fn snapshot_list_filters_by_volume_and_paginates() {
    let (_nodes, control) = cluster(1, true).await;
    let _ = control.list_snapshots("").await.unwrap();
    let volume = control.create_volume("data", volume_spec(1)).await.unwrap();
    let volume_id = volume.id.to_string();
    control.create_snapshot(&volume_id, "snap-1").await.unwrap();
    control.create_snapshot(&volume_id, "snap-2").await.unwrap();
    let controller = CsiController::new(
        Arc::clone(&control) as Arc<dyn ControlApi>,
        Arc::new(Metrics::new()),
    );
    let page = controller
        .list_snapshots(tonic::Request::new(ListSnapshotsRequest {
            max_entries: 1,
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(page.entries.len(), 1);
    assert!(!page.next_token.is_empty());
    let page2 = controller
        .list_snapshots(tonic::Request::new(ListSnapshotsRequest {
            max_entries: 1,
            starting_token: page.next_token,
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(page2.entries.len(), 1);
    assert!(page2.next_token.is_empty());
}

#[tokio::test]
async fn snapshot_metadata_persists_across_control_plane_restart() {
    let dir = tempfile::tempdir().unwrap();
    let (_node_dir, agent) = make_node("node-a");
    let state_path = dir.path().join("state.bin");
    let snapshot_id = {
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
        control
            .create_snapshot(&volume.id.to_string(), "snap-1")
            .await
            .unwrap()
            .snapshot_id
    };
    let reopened = ControlPlane::new(
        Some(state_path),
        ControlPlaneConfig {
            enable_snapshots: true,
            ..Default::default()
        },
        Arc::new(Metrics::new()),
    )
    .unwrap();
    let snapshots = reopened.list_snapshots("").await.unwrap();
    assert_eq!(snapshots.len(), 1);
    assert_eq!(snapshots[0].snapshot_id, snapshot_id);
    assert_eq!(snapshots[0].name, "snap-1");
}

#[tokio::test]
async fn control_plane_snapshot_rejects_missing_volume() {
    let (_nodes, control) = cluster(1, true).await;
    let error = control
        .create_snapshot("missing", "snap")
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        kubernetes_storage::core::error::AppError::NotFound(_)
    ));
    let volume = control.create_volume("data", volume_spec(1)).await.unwrap();
    control
        .create_snapshot(&volume.id.to_string(), "snap-1")
        .await
        .unwrap();
    let error = control.delete_snapshot("missing").await.unwrap_err();
    assert!(matches!(
        error,
        kubernetes_storage::core::error::AppError::NotFound(_)
    ));
}

#[tokio::test]
async fn grpc_control_plane_snapshot_round_trip_through_in_process_api() {
    let (_nodes, control) = cluster(1, true).await;
    let volume = control.create_volume("data", volume_spec(1)).await.unwrap();
    let volume_id = volume.id.to_string();
    control
        .write_data(&volume_id, 0, pattern(71, 4096))
        .await
        .unwrap();
    let snapshot: SnapshotInfo = control
        .rpc_create_snapshot(KspCreateSnapshotRequest {
            volume_id: volume_id.clone(),
            name: "snap-api".into(),
        })
        .await
        .unwrap();
    assert_eq!(snapshot.name, "snap-api");
    let listed = control
        .rpc_list_snapshots(KspListSnapshotsRequest {
            volume_id: volume_id.clone(),
        })
        .await
        .unwrap();
    assert_eq!(listed.snapshots.len(), 1);
    control
        .rpc_delete_snapshot(kubernetes_storage::proto::ksp::DeleteSnapshotRequest {
            snapshot_id: snapshot.snapshot_id,
        })
        .await
        .unwrap();
    assert!(control.list_snapshots(&volume_id).await.unwrap().is_empty());
}

#[tokio::test]
async fn write_latency_benchmark_zero_one_ten_snapshots() {
    // Each engine performs 2500 writes in interleaved batches. We use the
    // minimum observed per-write latency (the uncontended fsync floor) so
    // host scheduling jitter does not hide or invent a regression.
    fn min_write_latency(
        engine: &PoolEngine,
        volume: &str,
        payloads: &[Vec<u8>],
        start: &mut f64,
    ) -> f64 {
        for payload in payloads {
            let t = Instant::now();
            engine.write(volume, 0, payload).unwrap();
            let elapsed = t.elapsed().as_secs_f64();
            if elapsed < *start {
                *start = elapsed;
            }
        }
        *start
    }
    let payloads: Vec<Vec<u8>> = (0..25).map(|i| pattern((i % 200) as u8, BLOCK)).collect();

    // 0 snapshots: baseline fast path.
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_in(dir.path(), 64);
    engine.create_volume("vol-0", EXTENT * 2, 1).unwrap();
    engine.write("vol-0", 0, &pattern(1, BLOCK)).unwrap();

    // 1 snapshot: first write copies the extent, later writes use the CoW
    // path with one snapshot checked.
    let dir1 = tempfile::tempdir().unwrap();
    let engine1 = engine_in(dir1.path(), 64);
    engine1.create_volume("vol-1", EXTENT * 2, 1).unwrap();
    engine1.write("vol-1", 0, &pattern(1, BLOCK)).unwrap();
    engine1.create_snapshot("snap-1", "vol-1", 0).unwrap();
    engine1.write("vol-1", 0, &pattern(2, BLOCK)).unwrap();

    // 10 snapshots: all already copied for this extent.
    let dir10 = tempfile::tempdir().unwrap();
    let engine10 = engine_in(dir10.path(), 64);
    engine10.create_volume("vol-10", EXTENT * 2, 1).unwrap();
    engine10.write("vol-10", 0, &pattern(1, BLOCK)).unwrap();
    for i in 0..10 {
        engine10
            .create_snapshot(&format!("snap-{i}"), "vol-10", i as u64)
            .unwrap();
    }
    engine10.write("vol-10", 0, &pattern(3, BLOCK)).unwrap();

    for payload in payloads.iter().take(10) {
        engine.write("vol-0", 0, payload).unwrap();
        engine1.write("vol-1", 0, payload).unwrap();
        engine10.write("vol-10", 0, payload).unwrap();
    }
    let mut best0 = f64::INFINITY;
    let mut best1 = f64::INFINITY;
    let mut best10 = f64::INFINITY;
    for round in 0..100usize {
        match round % 3 {
            0 => {
                min_write_latency(&engine, "vol-0", &payloads, &mut best0);
                min_write_latency(&engine1, "vol-1", &payloads, &mut best1);
                min_write_latency(&engine10, "vol-10", &payloads, &mut best10);
            }
            1 => {
                min_write_latency(&engine1, "vol-1", &payloads, &mut best1);
                min_write_latency(&engine10, "vol-10", &payloads, &mut best10);
                min_write_latency(&engine, "vol-0", &payloads, &mut best0);
            }
            _ => {
                min_write_latency(&engine10, "vol-10", &payloads, &mut best10);
                min_write_latency(&engine, "vol-0", &payloads, &mut best0);
                min_write_latency(&engine1, "vol-1", &payloads, &mut best1);
            }
        }
    }
    assert!(
        best0 > 0.0 && best1 > 0.0 && best10 > 0.0,
        "benchmark samples must be positive"
    );
    let one_ratio = best1 / best0;
    let ten_ratio = best10 / best0;
    println!(
        "write latency benchmark (minimum): baseline {:.1}us, 1 snapshot {:.1}us ({one_ratio:.2}x), 10 snapshots {:.1}us ({ten_ratio:.2}x)",
        best0 * 1e6,
        best1 * 1e6,
        best10 * 1e6
    );
    // Latency ratio comparisons on shared CI hosts are noisy at microsecond
    // scale; keep a generous ceiling while still catching order-of-magnitude
    // regressions from snapshot bookkeeping.
    assert!(
        one_ratio < 1.5 && ten_ratio < 1.5,
        "write latency regression too high: 1 snapshot {one_ratio:.2}x, 10 snapshots {ten_ratio:.2}x (baseline {best0:.6}s, one {best1:.6}s, ten {best10:.6}s)"
    );
}
