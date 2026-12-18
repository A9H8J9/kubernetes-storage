//! Phase 4 end-to-end autopilot tests against a real control plane.
//!
//! Exercises rule evaluation, real volume expansion, replica addition, pool
//! alerts, dry-run gating and CLI/HTTP observability through gRPC and HTTP.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use kubernetes_storage::agent::api::InProcessAgent;
use kubernetes_storage::agent::service::AgentService;
use kubernetes_storage::autopilot::rule::{
    AutopilotRule, AutopilotRuleSpec, RuleActionSpec, RuleCondition,
};
use kubernetes_storage::cli::autopilot::{render_overview, render_rules};
use kubernetes_storage::cli::metrics::{MetricsOptions, render_metrics};
use kubernetes_storage::cli::status::render_status;
use kubernetes_storage::controlplane::{
    ControlPlane, ControlPlaneConfig, ControlPlaneService, GrpcControlClient, serve_controlplane,
};
use kubernetes_storage::core::config::AppConfig;
use kubernetes_storage::core::domain::{AccessMode, MIB, VolumeSpec};
use kubernetes_storage::core::ids::NodeId;
use kubernetes_storage::engine::{PoolEngine, PoolOptions};
use kubernetes_storage::observability::HealthState;
use kubernetes_storage::observability::Metrics;
use kubernetes_storage::observability::http::HttpProvider;
use kubernetes_storage::proto::ksp::{HeartbeatRequest, RegisterNodeRequest, ReplicaHealth};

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

fn volume_spec(size: u64, rf: u32) -> VolumeSpec {
    VolumeSpec {
        size_bytes: size,
        replication_factor: rf,
        storage_class: "standard".into(),
        access_mode: AccessMode::SingleNodeWriter,
        filesystem_type: "ext4".into(),
        allowed_nodes: Vec::new(),
    }
}

fn condition(metric: &str, operator: &str, threshold: f64) -> RuleCondition {
    RuleCondition {
        metric: metric.to_string(),
        operator: operator.to_string(),
        threshold,
    }
}

fn action(kind: &str, parameters: &[(&str, &str)]) -> RuleActionSpec {
    RuleActionSpec {
        action_type: kind.to_string(),
        parameters: parameters
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect(),
    }
}

fn rule(name: &str, spec: AutopilotRuleSpec) -> kubernetes_storage::proto::ksp::AutopilotRule {
    AutopilotRule::new(name, "default", spec)
        .unwrap()
        .to_proto()
}

fn control_plane(metrics: Arc<Metrics>) -> Arc<ControlPlane> {
    Arc::new(
        ControlPlane::new(
            None,
            ControlPlaneConfig {
                enable_autopilot: true,
                ..Default::default()
            },
            metrics,
        )
        .unwrap(),
    )
}

async fn report_volume_usage(
    control: &Arc<ControlPlane>,
    node_name: &str,
    volume_id: &str,
    replica_id: &str,
    epoch: u64,
    used_bytes: u64,
) {
    let response = control
        .heartbeat(HeartbeatRequest {
            node_name: node_name.to_string(),
            observed_epoch: epoch,
            replicas: vec![ReplicaHealth {
                volume_id: volume_id.to_string(),
                replica_id: replica_id.to_string(),
                status: "Healthy".into(),
                epoch,
                used_bytes,
                error: String::new(),
            }],
        })
        .await
        .unwrap();
    assert!(response.accepted);
}

fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

async fn spawn_grpc(control: Arc<ControlPlane>) -> String {
    let port = free_port();
    let bind = format!("127.0.0.1:{port}");
    let service = ControlPlaneService::new(control, None);
    let server_bind = bind.clone();
    tokio::spawn(async move {
        let _ = serve_controlplane(service, &server_bind).await;
    });
    for _ in 0..100 {
        if tokio::net::TcpStream::connect(&bind).await.is_ok() {
            return format!("http://{bind}");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("gRPC server did not start on {bind}");
}

async fn spawn_http(control: Arc<ControlPlane>, metrics: Arc<Metrics>) -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let health = HealthState::new();
    health.set_ready(true);
    let provider: Arc<dyn HttpProvider> = control;
    tokio::spawn(async move {
        let _ = kubernetes_storage::observability::http::serve_listener_with_provider(
            listener,
            metrics,
            health,
            "controller",
            Some(provider),
        )
        .await;
    });
    tokio::time::sleep(Duration::from_millis(10)).await;
    addr
}

async fn fetch(addr: SocketAddr, path: &str) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let request = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    response
}

fn body(response: &str) -> &str {
    response.split("\r\n\r\n").nth(1).unwrap_or("")
}

#[tokio::test]
async fn auto_expand_action_is_visible_via_http_and_cli() {
    let metrics = Arc::new(Metrics::new());
    let control = control_plane(Arc::clone(&metrics));
    let node = make_node("node-a", 16 * MIB);
    register(&control, &node).await;

    let volume = control
        .create_volume("data", volume_spec(4 * MIB, 1))
        .await
        .unwrap();
    let volume_id = volume.id.to_string();
    let replica_id = volume.replicas[0].id.to_string();
    report_volume_usage(
        &control,
        "node-a",
        &volume_id,
        &replica_id,
        volume.epoch,
        4 * MIB,
    )
    .await;

    control
        .apply_autopilot_rule(rule(
            "auto-expand",
            AutopilotRuleSpec {
                selector: "volume:*".into(),
                conditions: vec![condition("volume_used_percent", ">", 80.0)],
                actions: vec![action("expandVolume", &[("increment_percent", "50")])],
                ..Default::default()
            },
        ))
        .unwrap();

    let report = control.evaluate_autopilot().await.unwrap();
    assert_eq!(report.rules_evaluated, 1);
    assert_eq!(report.conditions_matched, 1);
    assert_eq!(report.actions_executed, 1);
    assert_eq!(report.actions_failed, 0);
    assert_eq!(report.actions[0].status, "Success");
    assert_eq!(report.actions[0].target_id, volume_id);

    let expanded = control.get_volume(&volume_id).await.unwrap().unwrap();
    assert_eq!(
        expanded.spec.size_bytes,
        6 * MIB,
        "50% of 4 MiB rounded up to a whole MiB"
    );
    assert_eq!(expanded.healthy_replicas(), 1);
    assert!(expanded.epoch > volume.epoch);

    // HTTP visibility through the control-plane provider.
    let http_addr = spawn_http(Arc::clone(&control), Arc::clone(&metrics)).await;
    let status_response = fetch(http_addr, "/status").await;
    assert!(status_response.contains("200 OK"));
    let status: serde_json::Value = serde_json::from_str(body(&status_response)).unwrap();
    assert_eq!(status["volumes"]["total"].as_u64(), Some(1));
    assert_eq!(status["nodes"]["total"].as_u64(), Some(1));
    assert_eq!(status["autopilot"]["enabled"], true);
    assert_eq!(status["autopilot"]["rules"].as_u64(), Some(1));
    assert_eq!(status["autopilot"]["history_count"].as_u64(), Some(1));
    assert_eq!(
        status["autopilot"]["last_action"]["action_type"],
        "expandVolume"
    );
    assert_eq!(status["autopilot"]["last_action"]["status"], "Success");

    let audit_response = fetch(http_addr, "/audit?limit=10").await;
    assert!(audit_response.contains("200 OK"));
    let audit: serde_json::Value = serde_json::from_str(body(&audit_response)).unwrap();
    assert_eq!(audit["count"].as_u64(), Some(1));
    assert_eq!(audit["actions"][0]["rule_name"], "auto-expand");
    assert_eq!(audit["actions"][0]["action_type"], "expandVolume");
    assert_eq!(audit["actions"][0]["status"], "Success");

    let metrics_response = fetch(http_addr, "/metrics").await;
    assert!(metrics_response.contains("200 OK"));
    assert!(metrics_response.contains("ksp_volume_capacity_bytes"));
    assert!(metrics_response.contains("ksp_autopilot_rules 1"));
    assert!(metrics_response.contains("ksp_autopilot_evaluations_total"));
    assert!(metrics_response.contains("ksp_autopilot_actions_total"));

    // CLI visibility through gRPC and the real CLI renderers.
    let endpoint = spawn_grpc(Arc::clone(&control)).await;
    let client = GrpcControlClient::new(endpoint, None);
    let rendered_status: serde_json::Value =
        serde_json::from_str(&render_status(&client, true).await.unwrap()).unwrap();
    assert_eq!(rendered_status["cluster"]["volume_count"].as_u64(), Some(1));
    assert_eq!(rendered_status["autopilot"]["rules"].as_u64(), Some(1));

    let overview: serde_json::Value =
        serde_json::from_str(&render_overview(&client, 10, true).await.unwrap()).unwrap();
    assert_eq!(overview["rules"][0]["name"], "auto-expand");
    assert_eq!(overview["history"][0]["action_type"], "expandVolume");
    assert_eq!(overview["history"][0]["status"], "Success");

    let rules: serde_json::Value =
        serde_json::from_str(&render_rules(&client, true).await.unwrap()).unwrap();
    assert_eq!(rules["rules"].as_array().unwrap().len(), 1);

    let metrics_options = MetricsOptions {
        metric: Some("volume_capacity_bytes".into()),
        resource_type: Some("volume".into()),
        resource_id: Some(volume_id.clone()),
        json: true,
        ..Default::default()
    };
    let metrics_json: serde_json::Value =
        serde_json::from_str(&render_metrics(&client, &metrics_options).await.unwrap()).unwrap();
    assert_eq!(
        metrics_json["metrics"][0]["value"].as_f64(),
        Some((6 * MIB) as f64)
    );
}

#[tokio::test]
async fn replica_auto_add_and_pool_alert_run_end_to_end() {
    let metrics = Arc::new(Metrics::new());
    let control = control_plane(Arc::clone(&metrics));
    let node_a = make_node("node-a", 16 * MIB);
    let node_b = make_node("node-b", 16 * MIB);
    register(&control, &node_a).await;
    register(&control, &node_b).await;

    let volume = control
        .create_volume("replicated", volume_spec(2 * MIB, 1))
        .await
        .unwrap();
    let volume_id = volume.id.to_string();

    control
        .apply_autopilot_rule(rule(
            "add-replica",
            AutopilotRuleSpec {
                selector: "volume:*".into(),
                conditions: vec![condition("replication_factor", "<", 2.0)],
                actions: vec![action("addReplica", &[("increment", "1")])],
                ..Default::default()
            },
        ))
        .unwrap();
    control
        .apply_autopilot_rule(rule(
            "pool-pressure",
            AutopilotRuleSpec {
                selector: "pool:*".into(),
                conditions: vec![condition("pool_used_percent", ">", 5.0)],
                actions: vec![action("alert", &[("message", "pool pressure")])],
                ..Default::default()
            },
        ))
        .unwrap();

    let report = control.evaluate_autopilot().await.unwrap();
    assert_eq!(report.rules_evaluated, 2);
    assert_eq!(report.actions_executed, 2);
    assert_eq!(report.actions_failed, 0);

    let replicated = control.get_volume(&volume_id).await.unwrap().unwrap();
    assert_eq!(replicated.spec.replication_factor, 2);
    assert_eq!(replicated.healthy_replicas(), 2);
    let nodes: Vec<&str> = replicated
        .replicas
        .iter()
        .map(|replica| replica.node_id.as_str())
        .collect();
    assert!(nodes.contains(&"node-a"));
    assert!(nodes.contains(&"node-b"));

    // Both node agents really hold one replica each.
    for node in [&node_a, &node_b] {
        let replicas = node
            .agent
            .do_list_replicas(&kubernetes_storage::proto::ksp::ListReplicasRequest {
                volume_id: volume_id.clone(),
            })
            .unwrap();
        assert_eq!(replicas.replicas.len(), 1, "node {} replicas", node.name);
    }

    let history = control.get_autopilot_history(
        &kubernetes_storage::proto::ksp::GetAutopilotHistoryRequest {
            limit: 10,
            rule_name: String::new(),
        },
    );
    assert_eq!(history.actions.len(), 2);
    assert!(history.actions.iter().any(|action| {
        action.action_type == "addReplica"
            && action.status == "Success"
            && action.target_id == volume_id
    }));
    assert!(history.actions.iter().any(|action| {
        action.action_type == "alert"
            && action.status == "Success"
            && action.rule_name == "pool-pressure"
            && action.message.contains("pool pressure")
    }));
    assert!(
        history
            .actions
            .iter()
            .all(|action| action.target_type == "volume" || action.target_type == "pool")
    );

    let rendered = metrics.render();
    assert!(rendered.contains("ksp_autopilot_actions_total"));
    assert!(rendered.contains("ksp_autopilot_alerts_total"));
    assert!(rendered.contains("rule=\"pool-pressure\""));
}

#[tokio::test]
async fn dry_run_rule_prevents_changes_and_records_audit() {
    let metrics = Arc::new(Metrics::new());
    let control = control_plane(Arc::clone(&metrics));
    let node = make_node("node-a", 16 * MIB);
    register(&control, &node).await;

    let volume = control
        .create_volume("dry-data", volume_spec(4 * MIB, 1))
        .await
        .unwrap();
    let volume_id = volume.id.to_string();
    let replica_id = volume.replicas[0].id.to_string();
    report_volume_usage(
        &control,
        "node-a",
        &volume_id,
        &replica_id,
        volume.epoch,
        4 * MIB,
    )
    .await;

    let mut spec = AutopilotRuleSpec {
        selector: "volume:*".into(),
        conditions: vec![condition("volume_used_percent", ">", 80.0)],
        actions: vec![action("expandVolume", &[("increment_percent", "50")])],
        dry_run: true,
        ..Default::default()
    };
    spec.approval_required = false;
    control
        .apply_autopilot_rule(rule("dry-expand", spec))
        .unwrap();

    let report = control.evaluate_autopilot().await.unwrap();
    assert_eq!(report.actions_executed, 0);
    assert_eq!(report.actions_dry_run, 1);
    assert_eq!(report.actions_failed, 0);
    assert_eq!(report.actions[0].status, "DryRun");
    assert!(report.actions[0].dry_run);
    assert!(report.actions[0].message.starts_with("dry-run:"));

    let unchanged = control.get_volume(&volume_id).await.unwrap().unwrap();
    assert_eq!(
        unchanged.spec.size_bytes,
        4 * MIB,
        "dry-run must not expand the volume"
    );
    assert_eq!(unchanged.epoch, volume.epoch);

    let status = control.status_summary().await;
    assert_eq!(status["autopilot"]["history_count"].as_u64(), Some(1));
    assert_eq!(status["autopilot"]["last_action"]["status"], "DryRun");
    assert_eq!(status["autopilot"]["last_action"]["dry_run"], true);

    let rendered = metrics.render();
    assert!(rendered.contains("ksp_autopilot_dry_run_total"));
    assert!(rendered.contains("status=\"dry_run\""));
    // Dry-run attempts are counted, but no action reports a real success.
    assert!(!rendered.contains("status=\"success\""));
}
