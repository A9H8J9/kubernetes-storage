//! Phase 4 autopilot unit and engine tests.
//!
//! Covers the rule CRD model, selectors and conditions, metric snapshots,
//! action planning, cooldowns, audit history and rule evaluation through a
//! recording in-process executor.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use kubernetes_storage::autopilot::actions::{
    ActionType, build_plan, plan_add_replica, plan_expand_pool, plan_expand_volume,
    validate_action_spec,
};
use kubernetes_storage::autopilot::audit::AuditLog;
use kubernetes_storage::autopilot::metrics::{
    POOL_AVAILABLE_BYTES, POOL_USED_PERCENT, REPLICA_HEALTH, REPLICATION_FACTOR, SUPPORTED_METRICS,
    VOLUME_CAPACITY_BYTES, VOLUME_USED_BYTES, VOLUME_USED_PERCENT, is_supported_metric,
    pool_metric_map, pool_snapshot, volume_metric_map, volume_snapshot,
};
use kubernetes_storage::autopilot::rule::{
    AutopilotRule, AutopilotRuleSpec, RuleActionSpec, RuleCondition, parse_selector,
};
use kubernetes_storage::autopilot::{
    AutopilotActionExecutor, AutopilotEngine, AutopilotEngineSettings, CooldownTracker,
    ResourceSnapshot, SafetyPolicy, snapshots_from_state,
};
use kubernetes_storage::core::domain::{
    AccessMode, MIB, NodeStatus, Replica, ReplicaStatus, StorageNode, Volume, VolumeSpec,
    VolumeStatus,
};
use kubernetes_storage::core::error::AppError;
use kubernetes_storage::core::health::Condition;
use kubernetes_storage::core::ids::{NodeId, ReplicaId, VolumeId};
use kubernetes_storage::observability::Metrics;
use kubernetes_storage::observability::http::names;
use kubernetes_storage::proto::ksp::AutopilotAction;

fn action(kind: &str, parameters: &[(&str, &str)]) -> RuleActionSpec {
    RuleActionSpec {
        action_type: kind.to_string(),
        parameters: parameters
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect(),
    }
}

fn rule(name: &str, spec: AutopilotRuleSpec) -> AutopilotRule {
    AutopilotRule::new(name, "default", spec).unwrap()
}

fn condition(metric: &str, operator: &str, threshold: f64) -> RuleCondition {
    RuleCondition {
        metric: metric.to_string(),
        operator: operator.to_string(),
        threshold,
    }
}

fn spec_with(
    selector: &str,
    conditions: Vec<RuleCondition>,
    actions: Vec<RuleActionSpec>,
) -> AutopilotRuleSpec {
    AutopilotRuleSpec {
        selector: selector.to_string(),
        conditions,
        actions,
        ..Default::default()
    }
}

fn volume(id: &str, size: u64, used_per_healthy: u64, rf: u32, healthy: usize) -> Volume {
    let replicas = (0..rf as usize)
        .map(|index| Replica {
            id: ReplicaId::new(format!("{id}-r{index}")).unwrap(),
            node_id: NodeId::new(format!("node-{index}")).unwrap(),
            status: if index < healthy {
                ReplicaStatus::Healthy
            } else {
                ReplicaStatus::Offline
            },
            size_bytes: size,
            used_bytes: if index < healthy { used_per_healthy } else { 0 },
            epoch: 1,
            error: String::new(),
        })
        .collect();
    let mut volume = Volume {
        id: VolumeId::new(id).unwrap(),
        name: format!("name-{id}"),
        spec: VolumeSpec {
            size_bytes: size,
            replication_factor: rf,
            storage_class: "standard".into(),
            access_mode: AccessMode::SingleNodeWriter,
            filesystem_type: "ext4".into(),
            allowed_nodes: Vec::new(),
        },
        status: VolumeStatus::Pending,
        replicas,
        epoch: 1,
        created_at_ms: 1,
        attached_node: None,
        condition: Condition::healthy("init"),
        error: String::new(),
    };
    volume.refresh_status();
    volume
}

fn node(id: &str, capacity: u64, used: u64) -> StorageNode {
    StorageNode {
        id: NodeId::new(id).unwrap(),
        address: "inproc://test".into(),
        status: NodeStatus::Ready,
        capacity_bytes: capacity,
        used_bytes: used,
        device_count: 1,
        last_heartbeat_ms: 1,
        registered_at_ms: 1,
        agent_version: "test".into(),
        host: String::new(),
        rack: String::new(),
        availability_zone: String::new(),
    }
}

fn snapshot(
    resource_type: &str,
    resource_id: &str,
    metrics: &[(&str, f64)],
    capacity: u64,
    used: u64,
    rf: u32,
    healthy: u32,
) -> ResourceSnapshot {
    ResourceSnapshot {
        resource_type: resource_type.to_string(),
        resource_id: resource_id.to_string(),
        name: resource_id.to_string(),
        metrics: metrics
            .iter()
            .map(|(key, value)| (key.to_string(), *value))
            .collect(),
        capacity_bytes: capacity,
        used_bytes: used,
        replication_factor: rf,
        healthy_replicas: healthy,
    }
}

#[derive(Default)]
struct RecordingExecutor {
    calls: Mutex<Vec<String>>,
    failures_remaining: AtomicUsize,
}

impl RecordingExecutor {
    fn called(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }

    fn record(&self, call: String) -> Result<String, AppError> {
        let remaining = self.failures_remaining.load(Ordering::SeqCst);
        if remaining > 0 {
            self.failures_remaining
                .store(remaining - 1, Ordering::SeqCst);
            return Err(AppError::Unavailable("injected failure".into()));
        }
        self.calls.lock().unwrap().push(call.clone());
        Ok(format!("done: {call}"))
    }
}

#[async_trait]
impl AutopilotActionExecutor for RecordingExecutor {
    async fn execute_expand_volume(
        &self,
        volume_id: &str,
        new_size_bytes: u64,
    ) -> Result<String, AppError> {
        self.record(format!("expandVolume:{volume_id}:{new_size_bytes}"))
    }

    async fn execute_add_replica(
        &self,
        volume_id: &str,
        replication_factor: u32,
    ) -> Result<String, AppError> {
        self.record(format!("addReplica:{volume_id}:{replication_factor}"))
    }

    async fn execute_expand_pool(
        &self,
        node_id: &str,
        new_capacity_bytes: u64,
    ) -> Result<String, AppError> {
        self.record(format!("expandPool:{node_id}:{new_capacity_bytes}"))
    }

    async fn execute_alert(
        &self,
        rule_name: &str,
        target_type: &str,
        target_id: &str,
        message: &str,
    ) -> Result<String, AppError> {
        self.record(format!(
            "alert:{rule_name}:{target_type}:{target_id}:{message}"
        ))
    }
}

#[test]
fn rule_spec_parses_camel_case_crd_with_defaults() {
    let data = serde_json::json!({
        "spec": {
            "selector": "volume:*",
            "conditions": [
                { "metric": "volume_used_percent", "operator": ">", "threshold": 80.0 }
            ],
            "actions": [
                { "type": "expandVolume", "parameters": { "increment_percent": "20" } }
            ],
            "cooldownSeconds": 120,
            "dryRun": true,
            "approvalRequired": true
        }
    });
    let parsed = AutopilotRuleSpec::from_data(&data).unwrap();
    assert_eq!(parsed.selector, "volume:*");
    assert_eq!(parsed.conditions.len(), 1);
    assert_eq!(parsed.actions[0].action_type, "expandVolume");
    assert_eq!(parsed.cooldown_seconds, 120);
    assert!(parsed.enabled, "enabled defaults to true");
    assert!(parsed.dry_run);
    assert!(parsed.approval_required);
}

#[test]
fn rule_spec_accepts_snake_case_aliases() {
    let data = serde_json::json!({
        "spec": {
            "selector": "pool:*",
            "conditions": [
                { "metric": "pool_used_percent", "operator": "gte", "threshold": 70 }
            ],
            "actions": [
                { "action_type": "alert", "parameters": { "message": "pool high" } }
            ],
            "cooldown_seconds": 5,
            "dry_run": true,
            "approval_required": true
        }
    });
    let parsed = AutopilotRuleSpec::from_data(&data).unwrap();
    assert_eq!(parsed.selector, "pool:*");
    assert_eq!(parsed.cooldown_seconds, 5);
    assert!(parsed.dry_run);
    assert!(parsed.approval_required);
    assert_eq!(parsed.actions[0].action_type, "alert");
}

#[test]
fn rule_spec_rejects_missing_conditions_or_actions() {
    let no_conditions = serde_json::json!({
        "spec": {
            "selector": "*",
            "actions": [{ "type": "alert" }]
        }
    });
    assert!(AutopilotRuleSpec::from_data(&no_conditions).is_err());

    let no_actions = serde_json::json!({
        "spec": {
            "selector": "*",
            "conditions": [
                { "metric": "pool_used_percent", "operator": ">", "threshold": 1.0 }
            ],
            "actions": []
        }
    });
    assert!(AutopilotRuleSpec::from_data(&no_actions).is_err());
    assert!(AutopilotRuleSpec::from_data(&serde_json::json!({})).is_err());
}

#[test]
fn rule_spec_rejects_unknown_metrics_operators_and_bad_action_parameters() {
    let bad_metric = spec_with(
        "*",
        vec![condition("disk_temperature", ">", 1.0)],
        vec![action("alert", &[])],
    );
    assert!(bad_metric.validate().is_err());

    let bad_operator = spec_with(
        "*",
        vec![condition("volume_used_percent", "approximately", 1.0)],
        vec![action("alert", &[])],
    );
    assert!(bad_operator.validate().is_err());

    let bad_action = spec_with(
        "*",
        vec![condition("volume_used_percent", ">", 1.0)],
        vec![action("teleport", &[])],
    );
    assert!(bad_action.validate().is_err());

    let zero_increment = spec_with(
        "*",
        vec![condition("volume_used_percent", ">", 1.0)],
        vec![action("expandVolume", &[("increment_percent", "0")])],
    );
    assert!(zero_increment.validate().is_err());

    let bad_selector = spec_with(
        "volume/no-colon",
        vec![condition("volume_used_percent", ">", 1.0)],
        vec![action("alert", &[])],
    );
    assert!(bad_selector.validate().is_err());

    let finite = spec_with(
        "*",
        vec![condition("volume_used_percent", ">", f64::NAN)],
        vec![action("alert", &[])],
    );
    assert!(finite.validate().is_err());
}

#[test]
fn selector_parses_and_matches_resources() {
    let any = parse_selector("*").unwrap();
    let volume_any = parse_selector("volume:*").unwrap();
    let volume_named = parse_selector("volume:vol-1").unwrap();
    let pool_any = parse_selector("pool:*").unwrap();
    let node_named = parse_selector("node:node-a").unwrap();
    let by_name = parse_selector("volume:data").unwrap();

    let vol = snapshot("volume", "vol-1", &[], 0, 0, 1, 1);
    let named_vol = ResourceSnapshot {
        name: "data".to_string(),
        ..snapshot("volume", "vol-1", &[], 0, 0, 1, 1)
    };
    let pool = snapshot("pool", "node-a", &[], 0, 0, 0, 0);
    assert!(any.matches(&vol));
    assert!(any.matches(&pool));
    assert!(volume_any.matches(&vol));
    assert!(!volume_any.matches(&pool));
    assert!(volume_named.matches(&vol));
    assert!(by_name.matches(&named_vol));
    assert!(!volume_named.matches(&snapshot("volume", "vol-2", &[], 0, 0, 1, 1)));
    assert!(pool_any.matches(&pool));
    assert!(node_named.matches(&pool));
    assert!(!node_named.matches(&vol));

    assert!(parse_selector("volumes:*").is_ok());
    assert!(parse_selector("volume:").is_err());
    assert!(parse_selector("bogus:*").is_err());
    assert!(parse_selector("plain").is_err());
}

#[test]
fn condition_operators_handle_boundaries() {
    let gt = condition("volume_used_percent", ">", 80.0);
    let gte = condition("volume_used_percent", ">=", 80.0);
    let lt = condition("volume_used_percent", "<", 10.0);
    let lte = condition("volume_used_percent", "<=", 10.0);
    let eq = condition("replication_factor", "==", 3.0);
    let ne = condition("replication_factor", "!=", 3.0);

    assert!(gt.evaluate(80.1).unwrap());
    assert!(!gt.evaluate(80.0).unwrap());
    assert!(gte.evaluate(80.0).unwrap());
    assert!(lt.evaluate(9.9).unwrap());
    assert!(!lt.evaluate(10.0).unwrap());
    assert!(lte.evaluate(10.0).unwrap());
    assert!(eq.evaluate(3.0).unwrap());
    assert!(!eq.evaluate(2.999).unwrap());
    assert!(ne.evaluate(3.5).unwrap());
    assert!(!ne.evaluate(3.0).unwrap());
}

#[test]
fn volume_snapshot_and_metric_map_use_healthy_replica_average() {
    let vol = volume("vol-1", 4 * MIB, 3 * MIB, 2, 2);
    let map = volume_metric_map(&vol);
    assert_eq!(map[VOLUME_CAPACITY_BYTES], (4 * MIB) as f64);
    assert_eq!(map[VOLUME_USED_BYTES], (3 * MIB) as f64);
    assert!((map[VOLUME_USED_PERCENT] - 75.0).abs() < 1e-9);
    assert_eq!(map[REPLICA_HEALTH], 1.0);
    assert_eq!(map[REPLICATION_FACTOR], 2.0);

    let degraded = volume("vol-2", 4 * MIB, MIB, 2, 1);
    let degraded_snapshot = volume_snapshot(&degraded);
    assert_eq!(degraded_snapshot.metrics[REPLICA_HEALTH], 0.5);
    assert_eq!(degraded_snapshot.healthy_replicas, 1);
    assert_eq!(degraded_snapshot.metrics[VOLUME_USED_BYTES], MIB as f64);
}

#[test]
fn pool_snapshot_metrics_and_supported_metric_registry() {
    let pool_node = node("node-a", 16 * MIB, 12 * MIB);
    let map = pool_metric_map(&pool_node);
    assert!((map[POOL_USED_PERCENT] - 75.0).abs() < 1e-9);
    assert_eq!(map[POOL_AVAILABLE_BYTES], (4 * MIB) as f64);

    let snapshot = pool_snapshot(&pool_node);
    assert_eq!(snapshot.resource_type, "pool");
    assert_eq!(snapshot.resource_id, "node-a");
    assert!((snapshot.metrics[POOL_USED_PERCENT] - 75.0).abs() < 1e-9);

    assert_eq!(SUPPORTED_METRICS.len(), 7);
    for metric in SUPPORTED_METRICS {
        assert!(is_supported_metric(metric));
    }
    assert!(!is_supported_metric("unsupported_metric"));

    let snapshots = snapshots_from_state(
        vec![volume("vol-1", 4 * MIB, MIB, 1, 1)],
        vec![node("node-a", 16 * MIB, 0)],
    );
    assert_eq!(snapshots.len(), 2);
    assert_eq!(
        snapshots
            .iter()
            .filter(|snapshot| snapshot.resource_type == "volume")
            .count(),
        1
    );
    assert_eq!(
        snapshots
            .iter()
            .filter(|snapshot| snapshot.resource_type == "pool")
            .count(),
        1
    );
}

#[test]
fn action_plans_compute_targets_and_validate_inputs() {
    assert_eq!(
        ActionType::parse("expandVolume").unwrap(),
        ActionType::ExpandVolume
    );
    assert_eq!(
        ActionType::parse("expand_volume").unwrap(),
        ActionType::ExpandVolume
    );
    assert_eq!(
        ActionType::parse("addreplica").unwrap(),
        ActionType::AddReplica
    );
    assert_eq!(
        ActionType::parse("expandPool").unwrap(),
        ActionType::ExpandPool
    );
    assert_eq!(ActionType::parse("alert").unwrap(), ActionType::Alert);
    assert!(ActionType::parse("unknown").is_err());

    // Default expansion grows by 20% rounded up to a MiB boundary.
    let two_mib = 2 * MIB;
    assert_eq!(
        plan_expand_volume(two_mib, &BTreeMap::new()).unwrap(),
        2 * MIB + MIB
    );
    let explicit = BTreeMap::from([("size_bytes".to_string(), (8 * MIB).to_string())]);
    assert_eq!(plan_expand_volume(two_mib, &explicit).unwrap(), 8 * MIB);
    let increment = BTreeMap::from([("increment_bytes".to_string(), (3 * MIB).to_string())]);
    assert_eq!(plan_expand_volume(two_mib, &increment).unwrap(), 5 * MIB);

    let shrink = BTreeMap::from([("size_bytes".to_string(), MIB.to_string())]);
    assert!(plan_expand_volume(two_mib, &shrink).is_err());

    let unaligned = BTreeMap::from([("size_bytes".to_string(), "1000".to_string())]);
    assert!(plan_expand_volume(two_mib, &unaligned).is_err());
    assert_eq!(
        plan_expand_pool(
            16 * 1024 * MIB,
            &BTreeMap::from([("size_bytes".to_string(), (20 * 1024 * MIB).to_string())])
        )
        .unwrap(),
        20 * 1024 * MIB
    );

    assert_eq!(plan_add_replica(1, &BTreeMap::new()).unwrap(), 2);
    let increment = BTreeMap::from([("increment".to_string(), "2".to_string())]);
    assert_eq!(plan_add_replica(1, &increment).unwrap(), 3);
    assert!(plan_add_replica(5, &BTreeMap::new()).is_err());

    let volume_target = snapshot("volume", "v1", &[], 2 * MIB, 0, 1, 1);
    let pool_target = snapshot("pool", "n1", &[], 16 * MIB, 0, 0, 0);
    assert!(matches!(
        build_plan("expandVolume", &BTreeMap::new(), &volume_target).unwrap(),
        kubernetes_storage::autopilot::ActionPlan::ExpandVolume { .. }
    ));
    assert!(matches!(
        build_plan("addReplica", &BTreeMap::new(), &volume_target).unwrap(),
        kubernetes_storage::autopilot::ActionPlan::AddReplica {
            replication_factor: 2
        }
    ));
    assert!(matches!(
        build_plan("expandPool", &BTreeMap::new(), &pool_target).unwrap(),
        kubernetes_storage::autopilot::ActionPlan::ExpandPool { .. }
    ));
    assert!(matches!(
        build_plan("alert", &BTreeMap::from([("message".into(), "hi".into())]), &pool_target)
            .unwrap(),
        kubernetes_storage::autopilot::ActionPlan::Alert { message } if message == "hi"
    ));
    assert!(build_plan("expandVolume", &BTreeMap::new(), &pool_target).is_err());
    assert!(build_plan("addReplica", &BTreeMap::new(), &pool_target).is_err());
    assert!(build_plan("expandPool", &BTreeMap::new(), &volume_target).is_err());
    assert!(validate_action_spec("expandVolume", &BTreeMap::new()).is_ok());
}

#[test]
fn cooldown_tracker_blocks_until_window_expires() {
    let cooldown = CooldownTracker::new();
    let key = CooldownTracker::make_key("rule", "volume", "vol-1", "expandVolume");
    assert!(!cooldown.is_active(&key, 1_000, 60));
    cooldown.record(&key, 1_000);
    assert!(cooldown.is_active(&key, 1_000, 60));
    assert_eq!(cooldown.remaining_ms(&key, 31_000, 60), 30_000);
    assert!(!cooldown.is_active(&key, 61_000, 60));
    assert_eq!(cooldown.remaining_ms(&key, 61_000, 0), 0);
    cooldown.clear(&key);
    assert!(!cooldown.is_active(&key, 1_000, 60));
    cooldown.record(&key, 1_000);
    assert!(!cooldown.is_empty());
    cooldown.clear_all();
    assert!(cooldown.is_empty());
}

#[test]
fn audit_log_is_bounded_filters_and_updates_actions() {
    let log = AuditLog::with_capacity(3);
    assert!(log.is_empty());
    for index in 1..=4u32 {
        log.record(AutopilotAction {
            action_id: format!("act-{index}"),
            rule_name: if index % 2 == 0 {
                "even".into()
            } else {
                "odd".into()
            },
            action_type: "alert".into(),
            target_type: "pool".into(),
            target_id: "node-a".into(),
            status: "Success".into(),
            dry_run: false,
            approval_required: false,
            message: "m".into(),
            parameters: Default::default(),
            timestamp_ms: index as i64,
            error: String::new(),
            previous_state: String::new(),
            new_state: String::new(),
        });
    }
    assert_eq!(log.len(), 3);
    assert_eq!(log.capacity(), 3);
    assert!(log.get("act-1").is_none());
    assert!(log.get("act-4").is_some());

    let recent = log.recent(2, "");
    assert_eq!(recent.len(), 2);
    assert_eq!(recent[0].action_id, "act-4");
    assert_eq!(recent[1].action_id, "act-3");
    let filtered = log.recent(10, "even");
    assert_eq!(filtered.len(), 2);
    assert_eq!(filtered[0].action_id, "act-4");
    assert_eq!(filtered[1].action_id, "act-2");

    let updated = log
        .update_status("act-4", "PendingApproval", "waiting", "")
        .unwrap();
    assert_eq!(updated.status, "PendingApproval");
    assert_eq!(updated.message, "waiting");
    assert!(log.update_status("missing", "Success", "", "").is_none());

    let upserted = log.upsert(AutopilotAction {
        action_id: "act-x".into(),
        rule_name: "r".into(),
        action_type: "alert".into(),
        target_type: "pool".into(),
        target_id: "n".into(),
        status: "PendingApproval".into(),
        dry_run: false,
        approval_required: true,
        message: String::new(),
        parameters: Default::default(),
        timestamp_ms: 0,
        error: String::new(),
        previous_state: String::new(),
        new_state: String::new(),
    });
    assert_eq!(upserted.action_id, "act-x");
    assert!(upserted.timestamp_ms > 0);
    let replaced = log.upsert(AutopilotAction {
        status: "Success".into(),
        ..upserted.clone()
    });
    assert_eq!(replaced.status, "Success");
    assert_eq!(log.recent(10, "r")[0].status, "Success");
    log.clear();
    assert!(log.is_empty());
}

#[tokio::test]
async fn engine_evaluates_matching_rule_and_executes_action() {
    let engine = AutopilotEngine::new(AutopilotEngineSettings {
        safety: SafetyPolicy {
            retry_attempts: 1,
            ..Default::default()
        },
        ..Default::default()
    });
    engine
        .upsert_rule(rule(
            "auto-expand",
            spec_with(
                "volume:*",
                vec![condition("volume_used_percent", ">", 80.0)],
                vec![action("expandVolume", &[("increment_percent", "50")])],
            ),
        ))
        .unwrap();
    let metrics = std::sync::Arc::new(Metrics::new());
    let executor = RecordingExecutor::default();
    let resources = vec![
        snapshot(
            "volume",
            "vol-1",
            &[("volume_used_percent", 90.0)],
            2 * MIB,
            MIB,
            1,
            1,
        ),
        snapshot(
            "volume",
            "vol-2",
            &[("volume_used_percent", 20.0)],
            2 * MIB,
            0,
            1,
            1,
        ),
        snapshot(
            "pool",
            "node-a",
            &[("pool_used_percent", 10.0)],
            16 * MIB,
            0,
            0,
            0,
        ),
    ];

    let report = engine
        .evaluate_at(&resources, &executor, &metrics, 1_000)
        .await
        .unwrap();
    assert_eq!(report.rules_evaluated, 1);
    assert_eq!(report.resources_matched, 2);
    assert_eq!(report.conditions_matched, 1);
    assert_eq!(report.actions_executed, 1);
    assert_eq!(report.actions_failed, 0);
    assert_eq!(report.actions.len(), 1);
    assert_eq!(report.actions[0].status, "Success");
    assert_eq!(report.actions[0].target_id, "vol-1");
    assert_eq!(report.actions[0].action_type, "expandVolume");
    assert_eq!(executor.called(), vec!["expandVolume:vol-1:3145728"]);
    assert_eq!(engine.audit().len(), 1);
    let rendered = metrics.render();
    assert!(rendered.contains("ksp_autopilot_evaluations_total 1"));
    assert!(rendered.contains("ksp_autopilot_actions_total{action=\"expandVolume\",rule=\"auto-expand\",status=\"success\"} 1"));
    assert!(rendered.contains(names::AUTOPILOT_RULES));
}

#[tokio::test]
async fn engine_skips_disabled_rules_and_unmatched_conditions() {
    let engine = AutopilotEngine::new(AutopilotEngineSettings::default());
    let mut disabled = spec_with(
        "volume:*",
        vec![condition("volume_used_percent", ">", 1.0)],
        vec![action("alert", &[])],
    );
    disabled.enabled = false;
    engine.upsert_rule(rule("disabled", disabled)).unwrap();
    engine
        .upsert_rule(rule(
            "high-water",
            spec_with(
                "volume:*",
                vec![condition("volume_used_percent", ">", 90.0)],
                vec![action("alert", &[])],
            ),
        ))
        .unwrap();
    let metrics = std::sync::Arc::new(Metrics::new());
    let executor = RecordingExecutor::default();
    let resources = vec![snapshot(
        "volume",
        "vol-1",
        &[("volume_used_percent", 50.0)],
        MIB,
        0,
        1,
        1,
    )];
    let report = engine
        .evaluate_at(&resources, &executor, &metrics, 1_000)
        .await
        .unwrap();
    assert_eq!(report.rules_evaluated, 1, "disabled rule is not evaluated");
    assert_eq!(report.actions_executed, 0);
    assert!(report.actions.is_empty());
    assert!(executor.called().is_empty());
    assert!(engine.audit().is_empty());
}

#[tokio::test]
async fn engine_executes_add_replica_expand_pool_and_alert_actions() {
    let engine = AutopilotEngine::new(AutopilotEngineSettings::default());
    engine
        .upsert_rule(rule(
            "add-replica",
            spec_with(
                "volume:*",
                vec![condition("replication_factor", "<", 2.0)],
                vec![action("addReplica", &[("increment", "1")])],
            ),
        ))
        .unwrap();
    engine
        .upsert_rule(rule(
            "expand-pool",
            spec_with(
                "pool:*",
                vec![condition("pool_used_percent", ">", 50.0)],
                vec![action("expandPool", &[("increment_percent", "100")])],
            ),
        ))
        .unwrap();
    engine
        .upsert_rule(rule(
            "pool-alert",
            spec_with(
                "pool:*",
                vec![condition("pool_used_percent", ">", 50.0)],
                vec![action("alert", &[("message", "pool pressure")])],
            ),
        ))
        .unwrap();
    let metrics = std::sync::Arc::new(Metrics::new());
    let executor = RecordingExecutor::default();
    let resources = vec![
        snapshot(
            "volume",
            "vol-1",
            &[("replication_factor", 1.0)],
            4 * MIB,
            0,
            1,
            1,
        ),
        snapshot(
            "pool",
            "node-a",
            &[("pool_used_percent", 75.0)],
            16 * MIB,
            12 * MIB,
            0,
            0,
        ),
    ];
    let report = engine
        .evaluate_at(&resources, &executor, &metrics, 1_000)
        .await
        .unwrap();
    assert_eq!(report.actions_executed, 3);
    let calls = executor.called();
    assert!(calls.contains(&"addReplica:vol-1:2".to_string()));
    assert!(
        calls
            .iter()
            .any(|call| call.starts_with("expandPool:node-a:"))
    );
    assert!(
        calls
            .iter()
            .any(|call| call.starts_with("alert:pool-alert:pool:node-a:pool pressure"))
    );
    assert!(metrics.render().contains("ksp_autopilot_alerts_total"));
}
