//! Step 2.4 failure-domain placement tests.
//!
//! Covers failure-domain fields on nodes, topology-aware placement across
//! hosts, racks and availability zones, fallback when a domain cannot be
//! satisfied, and control-plane registration/status/rebuild behavior.

use std::sync::Arc;

use kubernetes_storage::agent::AgentApi;
use kubernetes_storage::agent::api::InProcessAgent;
use kubernetes_storage::agent::service::AgentService;
use kubernetes_storage::controlplane::scheduler::{PlacementEngine, PlacementRequest};
use kubernetes_storage::controlplane::state::ClusterState;
use kubernetes_storage::controlplane::{ControlPlane, ControlPlaneConfig};
use kubernetes_storage::core::config::AppConfig;
use kubernetes_storage::core::domain::{AccessMode, MIB, NodeStatus, StorageNode, VolumeSpec};
use kubernetes_storage::core::ids::NodeId;
use kubernetes_storage::engine::{PoolEngine, PoolOptions};
use kubernetes_storage::observability::Metrics;
use kubernetes_storage::proto::ksp::RegisterNodeRequest;

struct TestNode {
    name: String,
    _dir: tempfile::TempDir,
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
        name: name.to_string(),
        _dir: dir,
        agent: Arc::new(InProcessAgent::new(service)),
    }
}

fn node(name: &str, host: &str, rack: &str, az: &str) -> StorageNode {
    StorageNode {
        id: NodeId::new(name).unwrap(),
        address: format!("{name}:7001"),
        status: NodeStatus::Ready,
        capacity_bytes: 100 * MIB,
        used_bytes: 0,
        device_count: 1,
        last_heartbeat_ms: 1,
        registered_at_ms: 1,
        agent_version: "0.1.0".into(),
        host: host.to_string(),
        rack: rack.to_string(),
        availability_zone: az.to_string(),
    }
}

fn state_with(nodes: Vec<StorageNode>) -> ClusterState {
    let mut state = ClusterState::new();
    for node in nodes {
        state.nodes.insert(node.id.to_string(), node);
    }
    state
}

fn request(count: usize) -> PlacementRequest {
    PlacementRequest {
        size_bytes: 10 * MIB,
        count,
        allowed_nodes: Vec::new(),
        exclude_nodes: Vec::new(),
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

async fn register(control: &ControlPlane, node: &TestNode, host: &str, rack: &str, az: &str) {
    control
        .register_node(RegisterNodeRequest {
            node_name: node.name.clone(),
            address: "inproc://test".into(),
            inventory: None,
            storage_capacity_bytes: 16 * MIB,
            pool_dir: String::new(),
            host: host.to_string(),
            rack: rack.to_string(),
            availability_zone: az.to_string(),
        })
        .await
        .unwrap();
    control.register_agent(
        NodeId::new(node.name.clone()).unwrap(),
        Arc::clone(&node.agent),
    );
}

#[test]
fn empty_failure_domains_fall_back_to_node_id() {
    let node = node("worker-a", "", "", "");
    assert_eq!(node.host_key(), "worker-a");
    assert_eq!(node.rack_key(), "worker-a");
    assert_eq!(node.availability_zone_key(), "worker-a");
}

#[test]
fn explicit_failure_domains_are_exposed() {
    let node = node("worker-a", "host-1", "rack-1", "az-1");
    assert_eq!(node.host_key(), "host-1");
    assert_eq!(node.rack_key(), "rack-1");
    assert_eq!(node.availability_zone_key(), "az-1");
}

#[test]
fn placement_spreads_replicas_across_distinct_hosts() {
    let state = state_with(vec![
        node("worker-a", "host-1", "rack-1", "az-1"),
        node("worker-b", "host-1", "rack-1", "az-1"),
        node("worker-c", "host-2", "rack-1", "az-1"),
        node("worker-d", "host-3", "rack-1", "az-1"),
    ]);
    let selected = PlacementEngine::select_nodes(&state, &request(3)).unwrap();
    let hosts: std::collections::HashSet<_> = selected
        .iter()
        .map(|id| state.nodes[id.as_str()].host.clone())
        .collect();
    assert_eq!(hosts.len(), 3);
}

#[test]
fn placement_spreads_replicas_across_distinct_racks() {
    let state = state_with(vec![
        node("worker-a", "host-1", "rack-1", "az-1"),
        node("worker-b", "host-2", "rack-1", "az-1"),
        node("worker-c", "host-3", "rack-2", "az-1"),
        node("worker-d", "host-4", "rack-3", "az-1"),
    ]);
    let selected = PlacementEngine::select_nodes(&state, &request(3)).unwrap();
    let racks: std::collections::HashSet<_> = selected
        .iter()
        .map(|id| state.nodes[id.as_str()].rack.clone())
        .collect();
    assert_eq!(racks.len(), 3);
}

#[test]
fn placement_spreads_replicas_across_distinct_availability_zones() {
    let state = state_with(vec![
        node("worker-a", "host-1", "rack-1", "az-a"),
        node("worker-b", "host-2", "rack-2", "az-a"),
        node("worker-c", "host-3", "rack-3", "az-b"),
        node("worker-d", "host-4", "rack-4", "az-b"),
        node("worker-e", "host-5", "rack-5", "az-c"),
        node("worker-f", "host-6", "rack-6", "az-c"),
    ]);
    let selected = PlacementEngine::select_nodes(&state, &request(3)).unwrap();
    let zones: std::collections::HashSet<_> = selected
        .iter()
        .map(|id| state.nodes[id.as_str()].availability_zone.clone())
        .collect();
    assert_eq!(zones.len(), 3);
}

#[test]
fn placement_prefers_free_space_within_zone_constraints() {
    let mut small = node("worker-a1", "host-1", "rack-1", "az-a");
    small.used_bytes = 90 * MIB;
    let mut large = node("worker-a2", "host-2", "rack-2", "az-a");
    large.used_bytes = 10 * MIB;
    let state = state_with(vec![
        small,
        large,
        node("worker-b", "host-3", "rack-3", "az-b"),
        node("worker-c", "host-4", "rack-4", "az-c"),
    ]);
    let selected = PlacementEngine::select_nodes(&state, &request(3)).unwrap();
    assert!(selected.iter().any(|id| id.as_str() == "worker-a2"));
    assert!(!selected.iter().any(|id| id.as_str() == "worker-a1"));
}

#[test]
fn placement_falls_back_when_zones_are_insufficient() {
    let state = state_with(vec![
        node("worker-a", "host-1", "rack-1", "az-a"),
        node("worker-b", "host-2", "rack-2", "az-a"),
        node("worker-c", "host-3", "rack-3", "az-b"),
    ]);
    let selected = PlacementEngine::select_nodes(&state, &request(3)).unwrap();
    assert_eq!(selected.len(), 3);
    let unique: std::collections::HashSet<_> = selected.iter().collect();
    assert_eq!(unique.len(), 3);
}

#[test]
fn placement_falls_back_when_racks_are_insufficient() {
    let state = state_with(vec![
        node("worker-a", "host-1", "rack-1", "az-a"),
        node("worker-b", "host-2", "rack-1", "az-a"),
        node("worker-c", "host-3", "rack-1", "az-a"),
    ]);
    let selected = PlacementEngine::select_nodes(&state, &request(3)).unwrap();
    assert_eq!(selected.len(), 3);
    let hosts: std::collections::HashSet<_> = selected
        .iter()
        .map(|id| state.nodes[id.as_str()].host.clone())
        .collect();
    assert_eq!(hosts.len(), 3);
}

#[test]
fn placement_keeps_node_anti_affinity_when_domains_match() {
    let state = state_with(vec![
        node("worker-a", "host-1", "rack-1", "az-a"),
        node("worker-b", "host-1", "rack-1", "az-a"),
    ]);
    let selected = PlacementEngine::select_nodes(&state, &request(2)).unwrap();
    assert_eq!(selected.len(), 2);
    assert_ne!(selected[0], selected[1]);
}

#[test]
fn placement_honours_allowed_nodes_with_domains() {
    let state = state_with(vec![
        node("worker-a", "host-1", "rack-1", "az-a"),
        node("worker-b", "host-2", "rack-2", "az-b"),
        node("worker-c", "host-3", "rack-3", "az-c"),
    ]);
    let mut placement = request(2);
    placement.allowed_nodes = vec![
        NodeId::new("worker-a").unwrap(),
        NodeId::new("worker-b").unwrap(),
    ];
    let selected = PlacementEngine::select_nodes(&state, &placement).unwrap();
    assert_eq!(selected.len(), 2);
    assert!(
        selected
            .iter()
            .all(|id| id.as_str() == "worker-a" || id.as_str() == "worker-b")
    );
}

#[test]
fn placement_ignores_not_ready_nodes_in_domains() {
    let mut not_ready = node("worker-a", "host-1", "rack-1", "az-a");
    not_ready.status = NodeStatus::NotReady;
    let state = state_with(vec![
        not_ready,
        node("worker-b", "host-2", "rack-2", "az-b"),
        node("worker-c", "host-3", "rack-3", "az-c"),
    ]);
    let selected = PlacementEngine::select_nodes(&state, &request(2)).unwrap();
    assert!(!selected.iter().any(|id| id.as_str() == "worker-a"));
}

#[tokio::test]
async fn register_node_persists_and_reports_failure_domains() {
    let control = Arc::new(
        ControlPlane::new(
            None,
            ControlPlaneConfig::default(),
            Arc::new(Metrics::new()),
        )
        .unwrap(),
    );
    let node = make_node("worker-a");
    register(&control, &node, "host-1", "rack-1", "az-1").await;
    let nodes = control.list_nodes().await.unwrap();
    assert_eq!(nodes.len(), 1);
    assert_eq!(nodes[0].host, "host-1");
    assert_eq!(nodes[0].rack, "rack-1");
    assert_eq!(nodes[0].availability_zone, "az-1");

    let status = control.cluster_status().await.unwrap();
    assert_eq!(status.nodes.len(), 1);
    assert_eq!(status.nodes[0].host, "host-1");
    assert_eq!(status.nodes[0].rack, "rack-1");
    assert_eq!(status.nodes[0].availability_zone, "az-1");
}

#[tokio::test]
async fn create_volume_places_replicas_across_availability_zones() {
    let control = Arc::new(
        ControlPlane::new(
            None,
            ControlPlaneConfig::default(),
            Arc::new(Metrics::new()),
        )
        .unwrap(),
    );
    let nodes = [
        ("worker-a1", "host-1", "rack-1", "az-a"),
        ("worker-a2", "host-2", "rack-2", "az-a"),
        ("worker-b1", "host-3", "rack-3", "az-b"),
        ("worker-b2", "host-4", "rack-4", "az-b"),
        ("worker-c1", "host-5", "rack-5", "az-c"),
        ("worker-c2", "host-6", "rack-6", "az-c"),
    ];
    let mut test_nodes = Vec::new();
    for (name, host, rack, az) in nodes {
        let node = make_node(name);
        register(&control, &node, host, rack, az).await;
        test_nodes.push(node);
    }
    let volume = control.create_volume("data", spec(3)).await.unwrap();
    assert_eq!(volume.replicas.len(), 3);
    let zones: std::collections::HashSet<_> = volume
        .replicas
        .iter()
        .map(|replica| {
            test_nodes
                .iter()
                .find(|node| node.name == replica.node_id.as_str())
                .map(|node| match node.name.as_str() {
                    "worker-a1" | "worker-a2" => "az-a",
                    "worker-b1" | "worker-b2" => "az-b",
                    _ => "az-c",
                })
                .unwrap()
        })
        .collect();
    assert_eq!(zones.len(), 3);
}

#[tokio::test]
async fn rebuild_places_replacement_in_a_different_failure_domain() {
    let control = Arc::new(
        ControlPlane::new(
            None,
            ControlPlaneConfig::default(),
            Arc::new(Metrics::new()),
        )
        .unwrap(),
    );
    let nodes = [
        ("worker-a1", "host-1", "rack-1", "az-a"),
        ("worker-b1", "host-2", "rack-2", "az-b"),
        ("worker-c1", "host-3", "rack-3", "az-c"),
        ("worker-a2", "host-4", "rack-4", "az-a"),
    ];
    let mut test_nodes = Vec::new();
    for (name, host, rack, az) in nodes {
        let node = make_node(name);
        register(&control, &node, host, rack, az).await;
        test_nodes.push(node);
    }
    let volume = control.create_volume("data", spec(3)).await.unwrap();
    let dead = volume.replicas[0].node_id.to_string();
    let zone_of = |name: &str| match name {
        "worker-a1" | "worker-a2" => "az-a",
        "worker-b1" => "az-b",
        _ => "az-c",
    };
    let dead_zone = zone_of(&dead);
    assert!(control.mark_node_offline(&dead).await.unwrap());
    let report = control.reconcile().await.unwrap();
    assert_eq!(report.replicas_rebuilt, 1, "errors: {:?}", report.errors);
    let recovered = control
        .get_volume(volume.id.as_str())
        .await
        .unwrap()
        .unwrap();
    let rebuilt = recovered
        .replicas
        .iter()
        .find(|replica| !volume.replicas.iter().any(|old| old.id == replica.id))
        .expect("a new replica was placed");
    let rebuilt_zone = zone_of(rebuilt.node_id.as_str());
    let healthy_zones: std::collections::HashSet<&str> = recovered
        .replicas
        .iter()
        .filter(|replica| replica.id != rebuilt.id)
        .map(|replica| zone_of(replica.node_id.as_str()))
        .collect();
    assert!(!healthy_zones.contains(rebuilt_zone));
    assert_eq!(rebuilt_zone, dead_zone);
    assert_eq!(recovered.healthy_replicas(), 3);
}
