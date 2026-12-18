//! Phase 4 CLI rendering and gRPC visibility tests.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use kubernetes_storage::agent::api::InProcessAgent;
use kubernetes_storage::agent::service::AgentService;
use kubernetes_storage::autopilot::rule::{
    AutopilotRule, AutopilotRuleSpec, RuleActionSpec, RuleCondition,
};
use kubernetes_storage::cli::autopilot::{
    ExecuteOptions, render_history, render_overview, render_rules,
};
use kubernetes_storage::cli::metrics::{MetricsOptions, render_metrics};
use kubernetes_storage::cli::status::render_status;
use kubernetes_storage::cli::{format_bytes, format_timestamp, parse_parameters};
use kubernetes_storage::controlplane::{
    ControlPlane, ControlPlaneConfig, ControlPlaneService, GrpcControlClient, serve_controlplane,
};
use kubernetes_storage::core::config::AppConfig;
use kubernetes_storage::core::domain::{AccessMode, MIB, VolumeSpec};
use kubernetes_storage::core::error::AppError;
use kubernetes_storage::core::ids::NodeId;
use kubernetes_storage::engine::{PoolEngine, PoolOptions};
use kubernetes_storage::observability::Metrics;
use kubernetes_storage::proto::ksp::RegisterNodeRequest;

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

async fn fixture() -> (Arc<ControlPlane>, TestNode, String) {
    let metrics = Arc::new(Metrics::new());
    let control = Arc::new(
        ControlPlane::new(
            None,
            ControlPlaneConfig {
                enable_autopilot: true,
                ..Default::default()
            },
            metrics,
        )
        .unwrap(),
    );
    let node = make_node("node-a", 16 * MIB);
    register(&control, &node).await;
    let volume = control
        .create_volume("cli-data", volume_spec(4 * MIB, 1))
        .await
        .unwrap();
    let spec = AutopilotRuleSpec {
        selector: "pool:*".into(),
        conditions: vec![RuleCondition {
            metric: "pool_used_percent".into(),
            operator: ">".into(),
            threshold: 5.0,
        }],
        actions: vec![RuleActionSpec {
            action_type: "alert".into(),
            parameters: BTreeMap::from([("message".to_string(), "pool busy".to_string())]),
        }],
        ..Default::default()
    };
    control
        .apply_autopilot_rule(
            AutopilotRule::new("pool-alert", "default", spec)
                .unwrap()
                .to_proto(),
        )
        .unwrap();
    control.evaluate_autopilot().await.unwrap();
    (control, node, volume.id.to_string())
}

fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

async fn spawn_grpc(control: Arc<ControlPlane>, token: Option<&str>) -> String {
    let port = free_port();
    let bind = format!("127.0.0.1:{port}");
    let service = ControlPlaneService::new(control, token.map(str::to_string));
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

#[test]
fn parse_parameters_parses_and_rejects_invalid_items() {
    let parsed = parse_parameters(&[
        "increment_percent=20".to_string(),
        "max_size_bytes = 1048576".to_string(),
        "empty=".to_string(),
    ])
    .unwrap();
    assert_eq!(parsed["increment_percent"], "20");
    assert_eq!(parsed["max_size_bytes"], "1048576");
    assert_eq!(parsed["empty"], "");
    assert!(parse_parameters(&["no-equals".to_string()]).is_err());
    assert!(parse_parameters(&["=value".to_string()]).is_err());
    assert!(parse_parameters(&[]).unwrap().is_empty());
}

#[test]
fn format_helpers_render_units_and_timestamps() {
    assert_eq!(format_bytes(0), "0 B");
    assert_eq!(format_bytes(1023), "1023 B");
    assert_eq!(format_bytes(1024), "1.00 KiB");
    assert_eq!(format_bytes(2 * MIB), "2.00 MiB");
    assert_eq!(format_bytes(2 * 1024 * MIB), "2.00 GiB");
    assert_eq!(format_timestamp(0), "-");
    assert_eq!(format_timestamp(-5), "-");
    assert_eq!(format_timestamp(1_700_000_000_000), "1700000000000");
}

#[tokio::test]
async fn status_render_supports_json_and_table() {
    let (control, _node, _volume_id) = fixture().await;
    let json = render_status(control.as_ref(), true).await.unwrap();
    let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(parsed["cluster"]["volume_count"].as_u64(), Some(1));
    assert_eq!(parsed["cluster"]["nodes"][0]["name"], "node-a");
    assert_eq!(
        parsed["cluster"]["total_capacity_bytes"].as_u64(),
        Some(16 * MIB)
    );
    assert_eq!(parsed["autopilot"]["rules"].as_u64(), Some(1));
    assert_eq!(parsed["autopilot"]["history_count"].as_u64(), Some(1));
    assert_eq!(parsed["autopilot"]["pending_approvals"].as_u64(), Some(0));

    let table = render_status(control.as_ref(), false).await.unwrap();
    assert!(table.contains("Kubernetes Storage Platform"));
    assert!(table.contains("nodes: 1 (1 ready)"));
    assert!(table.contains("node-a"));
    assert!(table.contains("16.00 MiB"));
    assert!(table.contains("autopilot: 1 rule(s)"));
    assert!(table.contains("last autopilot action: pool-alert alert"));
}

#[tokio::test]
async fn metrics_render_supports_filters_node_metrics_and_json() {
    let (control, _node, volume_id) = fixture().await;
    let options = MetricsOptions {
        metric: Some("volume_capacity_bytes".into()),
        resource_type: Some("volume".into()),
        resource_id: Some(volume_id.clone()),
        json: true,
        ..Default::default()
    };
    let json = render_metrics(control.as_ref(), &options).await.unwrap();
    let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(parsed["metrics"].as_array().unwrap().len(), 1);
    assert_eq!(parsed["metrics"][0]["metric"], "volume_capacity_bytes");
    assert_eq!(
        parsed["metrics"][0]["value"].as_f64(),
        Some((4 * MIB) as f64)
    );

    let table_options = MetricsOptions {
        metric: Some("pool_available_bytes".into()),
        ..Default::default()
    };
    let table = render_metrics(control.as_ref(), &table_options)
        .await
        .unwrap();
    assert!(table.contains("pool_available_bytes"));
    assert!(table.contains("pool"));
    assert!(table.contains("12.00 MiB") || table.contains("12582912"));

    let empty_options = MetricsOptions {
        metric: Some("no_such_metric".into()),
        ..Default::default()
    };
    let empty = render_metrics(control.as_ref(), &empty_options)
        .await
        .unwrap();
    assert!(empty.contains("(no metrics matched)"));

    let node_options = MetricsOptions {
        node_metrics: Some("node-a".into()),
        json: true,
        ..Default::default()
    };
    let node_json = render_metrics(control.as_ref(), &node_options)
        .await
        .unwrap();
    let parsed_node: serde_json::Value = serde_json::from_str(&node_json).unwrap();
    assert_eq!(parsed_node["node_name"], "node-a");
    assert_eq!(
        parsed_node["pool"]["capacity_bytes"].as_u64(),
        Some(16 * MIB)
    );
    assert_eq!(parsed_node["volumes"][0]["volume_id"], volume_id);

    let node_table_options = MetricsOptions {
        node_metrics: Some("node-a".into()),
        ..Default::default()
    };
    let node_table = render_metrics(control.as_ref(), &node_table_options)
        .await
        .unwrap();
    assert!(node_table.contains("node-a"));
    assert!(node_table.contains("16.00 MiB"));

    let missing_options = MetricsOptions {
        node_metrics: Some("missing".into()),
        ..Default::default()
    };
    assert!(
        render_metrics(control.as_ref(), &missing_options)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn autopilot_render_overview_rules_and_history() {
    let (control, _node, _volume_id) = fixture().await;
    let json = render_overview(control.as_ref(), 10, true).await.unwrap();
    let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(parsed["rules"].as_array().unwrap().len(), 1);
    assert_eq!(parsed["rules"][0]["name"], "pool-alert");
    assert_eq!(parsed["rules"][0]["actions"][0]["type"], "alert");
    assert_eq!(parsed["history"].as_array().unwrap().len(), 1);
    assert_eq!(parsed["history"][0]["action_type"], "alert");
    assert_eq!(parsed["history"][0]["status"], "Success");

    let table = render_overview(control.as_ref(), 10, false).await.unwrap();
    assert!(table.contains("Autopilot rules"));
    assert!(table.contains("Autopilot history"));
    assert!(table.contains("pool-alert"));
    assert!(table.contains("Success"));

    let rules_json = render_rules(control.as_ref(), true).await.unwrap();
    let rules_parsed: serde_json::Value = serde_json::from_str(&rules_json).unwrap();
    assert_eq!(rules_parsed["rules"].as_array().unwrap().len(), 1);
    let rules_table = render_rules(control.as_ref(), false).await.unwrap();
    assert!(rules_table.contains("pool:*"));
    assert!(rules_table.contains("pool_used_percent"));

    let history_json = render_history(control.as_ref(), 5, Some("pool-alert"), true)
        .await
        .unwrap();
    let history_parsed: serde_json::Value = serde_json::from_str(&history_json).unwrap();
    assert_eq!(history_parsed["actions"].as_array().unwrap().len(), 1);
    let other_json = render_history(control.as_ref(), 5, Some("other-rule"), true)
        .await
        .unwrap();
    let other_parsed: serde_json::Value = serde_json::from_str(&other_json).unwrap();
    assert_eq!(other_parsed["actions"].as_array().unwrap().len(), 0);
    let history_table = render_history(control.as_ref(), 5, None, false)
        .await
        .unwrap();
    assert!(history_table.contains("pool-alert"));
}

#[tokio::test]
async fn autopilot_execute_renders_dry_run_and_approval_results() {
    let (control, _node, _volume_id) = fixture().await;
    let dry_options = ExecuteOptions {
        action_id: None,
        action_type: "alert".into(),
        target_type: "pool".into(),
        target_id: "node-a".into(),
        rule_name: Some("manual-dry".into()),
        parameters: BTreeMap::from([("message".to_string(), "hello".to_string())]),
        dry_run: true,
        approval_required: false,
        approved: false,
        json: true,
    };
    let dry = kubernetes_storage::cli::autopilot::execute_action(control.as_ref(), &dry_options)
        .await
        .unwrap();
    let dry_json: serde_json::Value = serde_json::from_str(&dry).unwrap();
    assert_eq!(dry_json["status"], "DryRun");
    assert_eq!(dry_json["executed"], false);
    assert_eq!(dry_json["dry_run"], true);

    let pending_options = ExecuteOptions {
        action_id: None,
        action_type: "alert".into(),
        target_type: "pool".into(),
        target_id: "node-a".into(),
        rule_name: Some("manual-approval".into()),
        parameters: BTreeMap::from([("message".to_string(), "approve me".to_string())]),
        dry_run: false,
        approval_required: true,
        approved: false,
        json: true,
    };
    let pending =
        kubernetes_storage::cli::autopilot::execute_action(control.as_ref(), &pending_options)
            .await
            .unwrap();
    let pending_json: serde_json::Value = serde_json::from_str(&pending).unwrap();
    assert_eq!(pending_json["status"], "PendingApproval");
    assert_eq!(pending_json["executed"], false);
    let pending_id = pending_json["action"]["action_id"]
        .as_str()
        .unwrap()
        .to_string();

    let approved_options = ExecuteOptions {
        action_id: Some(pending_id.clone()),
        action_type: "alert".into(),
        target_type: "pool".into(),
        target_id: "node-a".into(),
        rule_name: Some("manual-approval".into()),
        parameters: BTreeMap::new(),
        dry_run: false,
        approval_required: false,
        approved: true,
        json: false,
    };
    let approved =
        kubernetes_storage::cli::autopilot::execute_action(control.as_ref(), &approved_options)
            .await
            .unwrap();
    assert!(approved.contains("Success"));
    let history = control.get_autopilot_history(
        &kubernetes_storage::proto::ksp::GetAutopilotHistoryRequest {
            limit: 10,
            rule_name: "manual-approval".into(),
        },
    );
    assert!(
        history
            .actions
            .iter()
            .any(|action| action.action_id == pending_id && action.status == "Success")
    );
}

#[tokio::test]
async fn grpc_cli_round_trip_exposes_status_metrics_and_autopilot() {
    let (control, _node, _volume_id) = fixture().await;
    let endpoint = spawn_grpc(Arc::clone(&control), None).await;
    let client = GrpcControlClient::new(endpoint, None);

    let status: serde_json::Value =
        serde_json::from_str(&render_status(&client, true).await.unwrap()).unwrap();
    assert_eq!(status["cluster"]["volume_count"].as_u64(), Some(1));
    assert_eq!(status["autopilot"]["rules"].as_u64(), Some(1));

    let metrics_options = MetricsOptions {
        metric: Some("volume_capacity_bytes".into()),
        json: true,
        ..Default::default()
    };
    let metrics_json: serde_json::Value =
        serde_json::from_str(&render_metrics(&client, &metrics_options).await.unwrap()).unwrap();
    assert_eq!(metrics_json["metrics"].as_array().unwrap().len(), 1);

    let node_options = MetricsOptions {
        node_metrics: Some("node-a".into()),
        json: true,
        ..Default::default()
    };
    let node_json: serde_json::Value =
        serde_json::from_str(&render_metrics(&client, &node_options).await.unwrap()).unwrap();
    assert_eq!(node_json["node_name"], "node-a");
    assert_eq!(node_json["volumes"].as_array().unwrap().len(), 1);

    let rules: serde_json::Value =
        serde_json::from_str(&render_rules(&client, true).await.unwrap()).unwrap();
    assert_eq!(rules["rules"][0]["name"], "pool-alert");
    let overview: serde_json::Value =
        serde_json::from_str(&render_overview(&client, 10, true).await.unwrap()).unwrap();
    assert_eq!(overview["history"].as_array().unwrap().len(), 1);

    let execute = ExecuteOptions {
        action_id: None,
        action_type: "alert".into(),
        target_type: "pool".into(),
        target_id: "node-a".into(),
        rule_name: Some("rpc-manual".into()),
        parameters: BTreeMap::from([("message".to_string(), "via grpc".to_string())]),
        dry_run: true,
        approval_required: false,
        approved: false,
        json: true,
    };
    let response = kubernetes_storage::cli::autopilot::execute_action(&client, &execute)
        .await
        .unwrap();
    let response_json: serde_json::Value = serde_json::from_str(&response).unwrap();
    assert_eq!(response_json["status"], "DryRun");
}

#[tokio::test]
async fn grpc_server_enforces_configured_auth_token() {
    let (control, _node, _volume_id) = fixture().await;
    let endpoint = spawn_grpc(Arc::clone(&control), Some("secret-token")).await;

    let anonymous = GrpcControlClient::new(endpoint.clone(), None);
    assert!(render_status(&anonymous, true).await.is_err());
    assert!(render_rules(&anonymous, true).await.is_err());

    let wrong = GrpcControlClient::new(endpoint.clone(), Some("wrong".into()));
    assert!(render_status(&wrong, true).await.is_err());

    let authorized = GrpcControlClient::new(endpoint, Some("secret-token".into()));
    let status: serde_json::Value =
        serde_json::from_str(&render_status(&authorized, true).await.unwrap()).unwrap();
    assert_eq!(status["cluster"]["volume_count"].as_u64(), Some(1));
}

fn run_cli(args: &[&str]) -> std::process::Output {
    std::process::Command::new(env!("CARGO_BIN_EXE_ksp"))
        .args(args)
        .output()
        .expect("ksp binary runs")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn binary_cli_subcommands_query_running_control_plane() {
    let (control, _node, _volume_id) = fixture().await;
    let endpoint = spawn_grpc(Arc::clone(&control), None).await;

    let status_endpoint = endpoint.clone();
    let status = tokio::task::spawn_blocking(move || {
        run_cli(&["status", "--endpoint", &status_endpoint, "--json"])
    })
    .await
    .unwrap();
    assert!(
        status.status.success(),
        "status stderr: {}",
        String::from_utf8_lossy(&status.stderr)
    );
    let status_json: serde_json::Value =
        serde_json::from_slice(&status.stdout).expect("status json");
    assert_eq!(status_json["cluster"]["volume_count"].as_u64(), Some(1));

    let metrics_endpoint = endpoint.clone();
    let metrics = tokio::task::spawn_blocking(move || {
        run_cli(&[
            "metrics",
            "--endpoint",
            &metrics_endpoint,
            "--metric",
            "volume_capacity_bytes",
            "--json",
        ])
    })
    .await
    .unwrap();
    assert!(
        metrics.status.success(),
        "metrics stderr: {}",
        String::from_utf8_lossy(&metrics.stderr)
    );
    let metrics_json: serde_json::Value =
        serde_json::from_slice(&metrics.stdout).expect("metrics json");
    assert_eq!(metrics_json["metrics"].as_array().unwrap().len(), 1);

    let rules_endpoint = endpoint.clone();
    let rules = tokio::task::spawn_blocking(move || {
        run_cli(&[
            "autopilot",
            "rules",
            "--endpoint",
            &rules_endpoint,
            "--json",
        ])
    })
    .await
    .unwrap();
    assert!(
        rules.status.success(),
        "rules stderr: {}",
        String::from_utf8_lossy(&rules.stderr)
    );
    let rules_json: serde_json::Value = serde_json::from_slice(&rules.stdout).expect("rules json");
    assert_eq!(rules_json["rules"][0]["name"], "pool-alert");

    let history_endpoint = endpoint.clone();
    let history = tokio::task::spawn_blocking(move || {
        run_cli(&[
            "autopilot",
            "history",
            "--endpoint",
            &history_endpoint,
            "--limit",
            "5",
            "--json",
        ])
    })
    .await
    .unwrap();
    assert!(
        history.status.success(),
        "history stderr: {}",
        String::from_utf8_lossy(&history.stderr)
    );
    let history_json: serde_json::Value =
        serde_json::from_slice(&history.stdout).expect("history json");
    assert_eq!(history_json["actions"].as_array().unwrap().len(), 1);

    let dry_endpoint = endpoint.clone();
    let execute = tokio::task::spawn_blocking(move || {
        run_cli(&[
            "autopilot",
            "execute",
            "--endpoint",
            &dry_endpoint,
            "--action",
            "alert",
            "--target-type",
            "pool",
            "--target-id",
            "node-a",
            "--rule",
            "cli-rule",
            "--param",
            "message=hello",
            "--dry-run",
            "--json",
        ])
    })
    .await
    .unwrap();
    assert!(
        execute.status.success(),
        "execute stderr: {}",
        String::from_utf8_lossy(&execute.stderr)
    );
    let execute_json: serde_json::Value =
        serde_json::from_slice(&execute.stdout).expect("execute json");
    assert_eq!(execute_json["status"], "DryRun");
    assert_eq!(execute_json["executed"], false);

    let overview_endpoint = endpoint.clone();
    let overview = tokio::task::spawn_blocking(move || {
        run_cli(&[
            "autopilot",
            "--endpoint",
            &overview_endpoint,
            "--limit",
            "5",
            "--json",
        ])
    })
    .await
    .unwrap();
    assert!(
        overview.status.success(),
        "overview stderr: {}",
        String::from_utf8_lossy(&overview.stderr)
    );
    let overview_json: serde_json::Value =
        serde_json::from_slice(&overview.stdout).expect("overview json");
    assert_eq!(overview_json["rules"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn cli_reports_connection_errors_without_panicking() {
    let port = free_port();
    let client = GrpcControlClient::new(format!("http://127.0.0.1:{port}"), None);
    let error = render_status(&client, true).await.unwrap_err();
    assert!(matches!(
        error,
        AppError::Unavailable(_) | AppError::Internal(_) | AppError::Configuration(_)
    ));
    let rules_error = render_rules(&client, true).await.unwrap_err();
    assert!(matches!(
        rules_error,
        AppError::Unavailable(_) | AppError::Internal(_) | AppError::Configuration(_)
    ));
}
