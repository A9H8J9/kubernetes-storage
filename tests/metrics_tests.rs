//! Phase 4 metrics and enhanced HTTP observability tests.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use kubernetes_storage::agent::api::InProcessAgent;
use kubernetes_storage::agent::service::AgentService;
use kubernetes_storage::autopilot::rule::{
    AutopilotRule, AutopilotRuleSpec, RuleActionSpec, RuleCondition,
};
use kubernetes_storage::controlplane::{ControlPlane, ControlPlaneConfig};
use kubernetes_storage::core::config::AppConfig;
use kubernetes_storage::core::domain::{AccessMode, MIB, VolumeSpec};
use kubernetes_storage::core::error::AppError;
use kubernetes_storage::core::ids::NodeId;
use kubernetes_storage::engine::{PoolEngine, PoolOptions};
use kubernetes_storage::observability::http::{HttpProvider, names};
use kubernetes_storage::observability::{HealthState, Metrics};
use kubernetes_storage::proto::ksp::{
    GetMetricsRequest, HeartbeatRequest, MetricQuery, RegisterNodeRequest, ReplicaHealth,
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

fn control_with_metrics(config: ControlPlaneConfig, metrics: Arc<Metrics>) -> Arc<ControlPlane> {
    Arc::new(ControlPlane::new(None, config, metrics).expect("control plane builds"))
}

fn alert_rule_spec() -> AutopilotRuleSpec {
    AutopilotRuleSpec {
        selector: "pool:*".into(),
        conditions: vec![RuleCondition {
            metric: "pool_used_percent".into(),
            operator: ">".into(),
            threshold: 5.0,
        }],
        actions: vec![RuleActionSpec {
            action_type: "alert".into(),
            parameters: [("message".to_string(), "pool busy".to_string())]
                .into_iter()
                .collect(),
        }],
        ..Default::default()
    }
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

async fn spawn_http(
    service: &'static str,
    metrics: Arc<Metrics>,
    provider: Option<Arc<dyn HttpProvider>>,
) -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let health = HealthState::new();
    health.set_ready(true);
    tokio::spawn(async move {
        let _ = kubernetes_storage::observability::http::serve_listener_with_provider(
            listener, metrics, health, service, provider,
        )
        .await;
    });
    tokio::time::sleep(Duration::from_millis(10)).await;
    addr
}

#[tokio::test]
async fn collects_volume_and_pool_metrics_with_reported_usage() {
    let metrics = Arc::new(Metrics::new());
    let control = control_with_metrics(ControlPlaneConfig::default(), Arc::clone(&metrics));
    let node = make_node("node-a", 16 * MIB);
    register(&control, &node).await;
    let volume = control
        .create_volume("data", volume_spec(4 * MIB, 1))
        .await
        .unwrap();
    let volume_id = volume.id.clone();
    let replica_id = volume.replicas[0].id.clone();

    control
        .heartbeat(HeartbeatRequest {
            node_name: "node-a".into(),
            observed_epoch: volume.epoch,
            replicas: vec![ReplicaHealth {
                volume_id: volume_id.to_string(),
                replica_id: replica_id.to_string(),
                status: "Healthy".into(),
                epoch: volume.epoch,
                used_bytes: 2 * MIB,
                error: String::new(),
            }],
        })
        .await
        .unwrap();

    let samples = control.collect_metrics().await.unwrap();
    assert!(!samples.is_empty());

    let volume_used = control
        .query_metrics(&MetricQuery {
            metric: "volume_used_percent".into(),
            resource_type: "volume".into(),
            resource_id: volume_id.to_string(),
            node_name: String::new(),
        })
        .await
        .unwrap();
    assert_eq!(volume_used.metrics.len(), 1);
    assert!((volume_used.metrics[0].value - 50.0).abs() < 1e-9);
    assert_eq!(volume_used.metrics[0].resource_type, "volume");
    assert!(volume_used.collected_at_ms > 0);

    let used_bytes = control
        .query_metrics(&MetricQuery {
            metric: "volume_used_bytes".into(),
            resource_type: "volume".into(),
            resource_id: volume_id.to_string(),
            node_name: String::new(),
        })
        .await
        .unwrap();
    assert_eq!(used_bytes.metrics[0].value, (2 * MIB) as f64);

    let pool_used = control
        .query_metrics(&MetricQuery {
            metric: "pool_used_percent".into(),
            resource_type: "pool".into(),
            resource_id: "node-a".into(),
            node_name: "node-a".into(),
        })
        .await
        .unwrap();
    assert_eq!(pool_used.metrics.len(), 1);
    assert!((pool_used.metrics[0].value - 25.0).abs() < 1e-9);

    let pool_available = control
        .query_metrics(&MetricQuery {
            metric: "pool_available_bytes".into(),
            resource_type: "pool".into(),
            resource_id: "node-a".into(),
            node_name: String::new(),
        })
        .await
        .unwrap();
    assert_eq!(pool_available.metrics[0].value, (12 * MIB) as f64);

    let replica_health = control
        .query_metrics(&MetricQuery {
            metric: "replica_health".into(),
            resource_type: "volume".into(),
            resource_id: volume_id.to_string(),
            node_name: String::new(),
        })
        .await
        .unwrap();
    assert_eq!(replica_health.metrics[0].value, 1.0);
}

#[tokio::test]
async fn metric_queries_filter_and_return_empty_for_unknown_metrics() {
    let metrics = Arc::new(Metrics::new());
    let control = control_with_metrics(ControlPlaneConfig::default(), Arc::clone(&metrics));
    let node = make_node("node-a", 16 * MIB);
    register(&control, &node).await;
    let volume = control
        .create_volume("filtered", volume_spec(4 * MIB, 1))
        .await
        .unwrap();

    let all = control
        .query_metrics(&MetricQuery::default())
        .await
        .unwrap();
    assert!(all.metrics.len() >= 7);
    let all_types: Vec<&str> = all
        .metrics
        .iter()
        .map(|point| point.resource_type.as_str())
        .collect();
    assert!(all_types.contains(&"volume"));
    assert!(all_types.contains(&"pool"));

    let only_pool = control
        .query_metrics(&MetricQuery {
            metric: String::new(),
            resource_type: "pool".into(),
            resource_id: String::new(),
            node_name: String::new(),
        })
        .await
        .unwrap();
    assert_eq!(only_pool.metrics.len(), 2);
    assert!(
        only_pool
            .metrics
            .iter()
            .all(|point| point.resource_type == "pool")
    );

    let capacity = control
        .query_metrics(&MetricQuery {
            metric: "volume_capacity_bytes".into(),
            resource_type: String::new(),
            resource_id: volume.id.to_string(),
            node_name: String::new(),
        })
        .await
        .unwrap();
    assert_eq!(capacity.metrics.len(), 1);
    assert_eq!(capacity.metrics[0].value, (4 * MIB) as f64);

    let unknown = control
        .query_metrics(&MetricQuery {
            metric: "no_such_metric".into(),
            resource_type: String::new(),
            resource_id: String::new(),
            node_name: String::new(),
        })
        .await
        .unwrap();
    assert!(unknown.metrics.is_empty());

    // GetMetrics RPC path through the trait wrapper returns the same data.
    let via_rpc = kubernetes_storage::controlplane::api::ControlApi::rpc_get_metrics(
        control.as_ref(),
        GetMetricsRequest {
            query: Some(MetricQuery {
                metric: "replication_factor".into(),
                resource_type: "volume".into(),
                resource_id: String::new(),
                node_name: String::new(),
            }),
        },
    )
    .await
    .unwrap();
    assert_eq!(via_rpc.metrics.len(), 1);
    assert_eq!(via_rpc.metrics[0].value, 1.0);
    let _ = &node;
}

#[tokio::test]
async fn node_metrics_rpc_collects_agent_pool_and_volume_stats() {
    let metrics = Arc::new(Metrics::new());
    let control = control_with_metrics(ControlPlaneConfig::default(), Arc::clone(&metrics));
    let node = make_node("node-a", 16 * MIB);
    register(&control, &node).await;
    let volume = control
        .create_volume("agent-data", volume_spec(4 * MIB, 1))
        .await
        .unwrap();

    let response = control.node_metrics("node-a").await.unwrap();
    assert_eq!(response.node_name, "node-a");
    assert_eq!(response.pool_capacity_bytes, 16 * MIB);
    assert!(response.collected_at_ms > 0);
    assert_eq!(response.volumes.len(), 1);
    assert_eq!(response.volumes[0].volume_id, volume.id.to_string());
    assert_eq!(response.volumes[0].size_bytes, 4 * MIB);
    assert!(response.error.is_empty());

    let stored = control.metric_store().all();
    assert!(stored.iter().any(|point| {
        point.metric == "pool_used_percent"
            && point.resource_type == "pool"
            && point.resource_id == "node-a"
            && point.node_name == "node-a"
    }));
    assert!(stored.iter().any(|point| {
        point.metric == "volume_capacity_bytes"
            && point.resource_type == "volume"
            && point.resource_id == volume.id.to_string()
            && point.node_name == "node-a"
    }));

    let missing = control.node_metrics("missing-node").await.unwrap_err();
    assert!(matches!(
        missing,
        AppError::InvalidArgument(_) | AppError::NotFound(_)
    ));
}

#[tokio::test]
async fn metric_store_replace_upsert_and_clear_semantics() {
    let store = kubernetes_storage::controlplane::MetricStore::new();
    assert!(store.is_empty());
    assert_eq!(store.collected_at_ms(), 0);
    let sample = |metric: &str, id: &str, value: f64| kubernetes_storage::proto::ksp::MetricData {
        metric: metric.into(),
        resource_type: "test".into(),
        resource_id: id.into(),
        node_name: "node-a".into(),
        value,
        timestamp_ms: 10,
        labels: Default::default(),
    };
    store.replace(vec![sample("a", "1", 1.0), sample("b", "2", 2.0)], 100);
    assert_eq!(store.len(), 2);
    assert_eq!(store.collected_at_ms(), 100);
    store.upsert(vec![sample("a", "1", 5.0), sample("c", "3", 3.0)], 200);
    assert_eq!(store.len(), 3);
    assert_eq!(store.collected_at_ms(), 200);
    let a = store.query(&MetricQuery {
        metric: "a".into(),
        ..Default::default()
    });
    assert_eq!(a.len(), 1);
    assert_eq!(a[0].value, 5.0);
    assert_eq!(store.query(&MetricQuery::default()).len(), 3);
    store.clear();
    assert!(store.is_empty());
    assert_eq!(store.collected_at_ms(), 0);
}

#[tokio::test]
async fn control_plane_refresh_exposes_enhanced_prometheus_families() {
    let metrics = Arc::new(Metrics::new());
    let control = control_with_metrics(
        ControlPlaneConfig {
            enable_autopilot: true,
            ..Default::default()
        },
        Arc::clone(&metrics),
    );
    let node = make_node("node-a", 16 * MIB);
    register(&control, &node).await;
    control
        .create_volume("prom-data", volume_spec(4 * MIB, 1))
        .await
        .unwrap();
    control
        .apply_autopilot_rule(
            AutopilotRule::new("pool-alert", "default", alert_rule_spec())
                .unwrap()
                .to_proto(),
        )
        .unwrap();
    let report = control.evaluate_autopilot().await.unwrap();
    assert_eq!(report.actions_executed, 1);
    control.refresh_metrics().await.unwrap();

    let rendered = metrics.render();
    for family in [
        "ksp_node_healthy",
        "ksp_node_last_heartbeat_age_seconds",
        "ksp_pool_capacity_bytes",
        "ksp_pool_used_bytes",
        "ksp_pool_free_bytes",
        "ksp_pool_used_percent",
        "ksp_pool_available_bytes",
        "ksp_volume_healthy_replicas",
        "ksp_volume_replication_factor",
        "ksp_volume_capacity_bytes",
        "ksp_volume_used_bytes",
        "ksp_volume_used_percent",
        "ksp_replica_health",
        "ksp_autopilot_rules",
        "ksp_autopilot_evaluations_total",
        "ksp_autopilot_actions_total",
        "ksp_autopilot_alerts_total",
        "ksp_autopilot_pending_approvals",
    ] {
        assert!(rendered.contains(family), "missing metric family {family}");
    }
    assert!(rendered.contains("ksp_autopilot_rules 1"));
    assert!(rendered.contains(names::AUTOPILOT_ALERTS_TOTAL));
}

#[tokio::test]
async fn http_status_audit_and_metrics_use_control_plane_provider() {
    let metrics = Arc::new(Metrics::new());
    let control = control_with_metrics(
        ControlPlaneConfig {
            enable_autopilot: true,
            ..Default::default()
        },
        Arc::clone(&metrics),
    );
    let node = make_node("node-a", 16 * MIB);
    register(&control, &node).await;
    control
        .create_volume("http-data", volume_spec(4 * MIB, 1))
        .await
        .unwrap();
    control
        .apply_autopilot_rule(
            AutopilotRule::new("pool-alert", "default", alert_rule_spec())
                .unwrap()
                .to_proto(),
        )
        .unwrap();
    control.evaluate_autopilot().await.unwrap();

    let provider: Arc<dyn HttpProvider> = control.clone();
    let addr = spawn_http("controller", Arc::clone(&metrics), Some(provider)).await;

    let status = fetch(addr, "/status").await;
    assert!(status.contains("200 OK"));
    let status_json: serde_json::Value = serde_json::from_str(body(&status)).unwrap();
    assert_eq!(status_json["status"], "ok");
    assert_eq!(status_json["nodes"]["total"], 1);
    assert_eq!(status_json["nodes"]["ready"], 1);
    assert_eq!(status_json["volumes"]["total"], 1);
    assert_eq!(status_json["capacity"]["total_bytes"], 16 * MIB);
    assert_eq!(status_json["autopilot"]["enabled"], true);
    assert_eq!(status_json["autopilot"]["rules"], 1);
    assert_eq!(status_json["autopilot"]["history_count"], 1);

    let audit = fetch(addr, "/audit?limit=5").await;
    assert!(audit.contains("200 OK"));
    let audit_json: serde_json::Value = serde_json::from_str(body(&audit)).unwrap();
    assert_eq!(audit_json["count"], 1);
    assert_eq!(audit_json["limit"], 5);
    assert_eq!(audit_json["actions"][0]["action_type"], "alert");
    assert_eq!(audit_json["actions"][0]["status"], "Success");

    let limited_audit = fetch(addr, "/audit?limit=0").await;
    let limited_json: serde_json::Value = serde_json::from_str(body(&limited_audit)).unwrap();
    assert_eq!(limited_json["count"], 0);

    let rendered = fetch(addr, "/metrics").await;
    assert!(rendered.contains("200 OK"));
    assert!(rendered.contains("ksp_pool_used_percent"));
    assert!(rendered.contains("ksp_volume_capacity_bytes"));
    assert!(rendered.contains("ksp_autopilot_rules 1"));
    assert!(rendered.contains("ksp_autopilot_evaluations_total"));

    let health = fetch(addr, "/healthz").await;
    assert!(health.contains("200 OK"));
    let ready = fetch(addr, "/readyz").await;
    assert!(ready.contains("200 OK"));
    let root = fetch(addr, "/").await;
    assert!(root.contains("kubernetes-storage"));
    assert!(root.contains("controller"));
}

#[tokio::test]
async fn http_status_and_audit_are_unavailable_without_provider() {
    let addr = spawn_http("agent", Arc::new(Metrics::new()), None).await;
    let status = fetch(addr, "/status").await;
    assert!(status.contains("503 Service Unavailable"));
    assert!(status.contains("status provider is not configured"));
    let audit = fetch(addr, "/audit").await;
    assert!(audit.contains("503 Service Unavailable"));
    assert!(audit.contains("audit provider is not configured"));
    let metrics = fetch(addr, "/metrics").await;
    assert!(metrics.contains("200 OK"));
}

struct FailingProvider;

#[async_trait]
impl HttpProvider for FailingProvider {
    async fn status_json(&self) -> Result<serde_json::Value, AppError> {
        Err(AppError::Internal("status boom".into()))
    }

    async fn audit_json(&self, _limit: usize) -> Result<serde_json::Value, AppError> {
        Err(AppError::Internal("audit boom".into()))
    }

    async fn refresh_metrics(&self) -> Result<(), AppError> {
        Err(AppError::Internal("refresh boom".into()))
    }
}

#[tokio::test]
async fn http_provider_errors_return_500_and_metrics_still_serves() {
    let metrics = Arc::new(Metrics::new());
    metrics.counter_inc(names::VOLUME_OPS_TOTAL, &[("op", "create")]);
    let provider: Arc<dyn HttpProvider> = Arc::new(FailingProvider);
    let addr = spawn_http("test", Arc::clone(&metrics), Some(provider)).await;

    let status = fetch(addr, "/status").await;
    assert!(status.contains("500 Internal Server Error"));
    assert!(status.contains("status boom"));
    let audit = fetch(addr, "/audit").await;
    assert!(audit.contains("500 Internal Server Error"));
    assert!(audit.contains("audit boom"));
    let metrics_response = fetch(addr, "/metrics").await;
    assert!(metrics_response.contains("200 OK"));
    assert!(metrics_response.contains("ksp_volume_ops_total"));
}
