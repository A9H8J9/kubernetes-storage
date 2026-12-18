//! Phase 4 autopilot safety tests.
//!
//! Verifies configuration limits, dry-run and approval gates, retries with
//! backoff, repeated-failure alerting, cooldowns and action caps.

use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use kubernetes_storage::autopilot::actions::{ActionPlan, build_plan};
use kubernetes_storage::autopilot::rule::{
    AutopilotRule, AutopilotRuleSpec, RuleActionSpec, RuleCondition,
};
use kubernetes_storage::autopilot::{
    AutopilotActionExecutor, AutopilotEngine, AutopilotEngineSettings, ResourceSnapshot,
    SafetyPolicy,
};
use kubernetes_storage::core::config::AppConfig;
use kubernetes_storage::core::domain::{GIB, MIB};
use kubernetes_storage::core::error::AppError;
use kubernetes_storage::observability::Metrics;
use kubernetes_storage::observability::http::names;
use kubernetes_storage::proto::ksp::ExecuteAutopilotActionRequest;

fn action(kind: &str, parameters: &[(&str, &str)]) -> RuleActionSpec {
    RuleActionSpec {
        action_type: kind.to_string(),
        parameters: parameters
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect(),
    }
}

fn condition(metric: &str, operator: &str, threshold: f64) -> RuleCondition {
    RuleCondition {
        metric: metric.to_string(),
        operator: operator.to_string(),
        threshold,
    }
}

fn spec(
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

fn rule(name: &str, spec: AutopilotRuleSpec) -> AutopilotRule {
    AutopilotRule::new(name, "default", spec).unwrap()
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

fn params(items: &[(&str, &str)]) -> HashMap<String, String> {
    items
        .iter()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect()
}

fn bparams(items: &[(&str, &str)]) -> BTreeMap<String, String> {
    items
        .iter()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect()
}

struct SafetyExecutor {
    calls: Mutex<Vec<String>>,
    failures_remaining: AtomicUsize,
    resource: Option<ResourceSnapshot>,
}

impl SafetyExecutor {
    fn new(resource: Option<ResourceSnapshot>) -> Self {
        Self {
            calls: Mutex::new(Vec::new()),
            failures_remaining: AtomicUsize::new(0),
            resource,
        }
    }

    fn with_failures(resource: Option<ResourceSnapshot>, failures: usize) -> Self {
        let executor = Self::new(resource);
        executor
            .failures_remaining
            .store(failures, Ordering::SeqCst);
        executor
    }

    fn calls(&self) -> Vec<String> {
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
        Ok(format!("ok: {call}"))
    }
}

#[async_trait]
impl AutopilotActionExecutor for SafetyExecutor {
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

    async fn lookup_resource(
        &self,
        _resource_type: &str,
        _resource_id: &str,
    ) -> Result<Option<ResourceSnapshot>, AppError> {
        Ok(self.resource.clone())
    }
}

#[test]
fn safety_policy_defaults_and_validation() {
    let config = AppConfig::default();
    assert!(!config.enable_autopilot, "autopilot is opt-in");
    assert!(!config.autopilot_dry_run);
    assert!(!config.autopilot_approval_required);
    assert_eq!(config.autopilot_evaluation_interval_ms, 30_000);
    assert_eq!(config.autopilot_max_expand_bytes, 1024 * GIB);
    assert_eq!(config.autopilot_max_pool_bytes, 16 * 1024 * GIB);
    assert_eq!(config.autopilot_max_replication_factor, 5);
    assert_eq!(config.autopilot_retry_attempts, 3);
    assert_eq!(config.autopilot_retry_backoff_ms, 100);
    assert_eq!(config.autopilot_failure_alert_threshold, 3);

    let policy = SafetyPolicy::default();
    assert_eq!(policy.max_expand_bytes, 1024 * GIB);
    assert_eq!(policy.max_pool_bytes, 16 * 1024 * GIB);
    assert_eq!(policy.max_replication_factor, 5);
    assert_eq!(policy.retry_attempts, 3);
    assert_eq!(policy.retry_backoff_ms, 100);
    assert_eq!(policy.failure_alert_threshold, 3);
    assert!(policy.validate_policy().is_ok());

    assert!(
        SafetyPolicy {
            max_expand_bytes: 0,
            ..Default::default()
        }
        .validate_policy()
        .is_err()
    );
    assert!(
        SafetyPolicy {
            max_pool_bytes: 0,
            ..Default::default()
        }
        .validate_policy()
        .is_err()
    );
    assert!(
        SafetyPolicy {
            max_replication_factor: 0,
            ..Default::default()
        }
        .validate_policy()
        .is_err()
    );
    assert!(
        SafetyPolicy {
            max_replication_factor: 99,
            ..Default::default()
        }
        .validate_policy()
        .is_err()
    );
    assert!(
        SafetyPolicy {
            retry_attempts: 0,
            ..Default::default()
        }
        .validate_policy()
        .is_err()
    );
    assert!(
        SafetyPolicy {
            failure_alert_threshold: 0,
            ..Default::default()
        }
        .validate_policy()
        .is_err()
    );
}

#[test]
fn safety_policy_enforces_global_protocol_limits() {
    let volume = snapshot("volume", "vol-1", &[], 4 * MIB, 0, 1, 1);
    let pool = snapshot("pool", "node-a", &[], 16 * MIB, 0, 0, 0);

    let policy = SafetyPolicy {
        max_expand_bytes: 8 * MIB,
        max_pool_bytes: 32 * MIB,
        max_replication_factor: 3,
        ..Default::default()
    };
    let too_big = ActionPlan::ExpandVolume {
        new_size_bytes: 16 * MIB,
    };
    let error = policy
        .validate_plan(&too_big, &BTreeMap::new(), &volume)
        .unwrap_err();
    assert!(matches!(error, AppError::FailedPrecondition(_)));
    assert!(
        policy
            .validate_plan(
                &ActionPlan::ExpandVolume {
                    new_size_bytes: 8 * MIB
                },
                &BTreeMap::new(),
                &volume
            )
            .is_ok()
    );

    let pool_too_big = ActionPlan::ExpandPool {
        new_capacity_bytes: 64 * MIB,
    };
    assert!(
        policy
            .validate_plan(&pool_too_big, &BTreeMap::new(), &pool)
            .is_err()
    );
    assert!(
        policy
            .validate_plan(
                &ActionPlan::ExpandPool {
                    new_capacity_bytes: 32 * MIB
                },
                &BTreeMap::new(),
                &pool
            )
            .is_ok()
    );

    let rf_too_high = ActionPlan::AddReplica {
        replication_factor: 4,
    };
    assert!(
        policy
            .validate_plan(&rf_too_high, &BTreeMap::new(), &volume)
            .is_err()
    );
    assert!(
        policy
            .validate_plan(
                &ActionPlan::AddReplica {
                    replication_factor: 3
                },
                &BTreeMap::new(),
                &volume
            )
            .is_ok()
    );
    assert!(
        policy
            .validate_plan(
                &ActionPlan::AddReplica {
                    replication_factor: 2
                },
                &BTreeMap::new(),
                &pool
            )
            .is_err(),
        "addReplica requires a volume target"
    );
}

#[test]
fn safety_policy_enforces_rule_specific_parameter_limits() {
    let volume = snapshot("volume", "vol-1", &[], 4 * MIB, 0, 2, 2);
    let pool = snapshot("pool", "node-a", &[], 16 * MIB, 0, 0, 0);
    let policy = SafetyPolicy::default();

    let plan = ActionPlan::ExpandVolume {
        new_size_bytes: 16 * MIB,
    };
    let rule_params = bparams(&[("max_size_bytes", &(8 * MIB).to_string())]);
    assert!(policy.validate_plan(&plan, &rule_params, &volume).is_err());
    let allowed = bparams(&[("maxSizeBytes", &(32 * MIB).to_string())]);
    assert!(policy.validate_plan(&plan, &allowed, &volume).is_ok());

    let pool_plan = ActionPlan::ExpandPool {
        new_capacity_bytes: 64 * MIB,
    };
    let pool_params = bparams(&[("max_capacity_bytes", &(32 * MIB).to_string())]);
    assert!(
        policy
            .validate_plan(&pool_plan, &pool_params, &pool)
            .is_err()
    );

    let replica_plan = ActionPlan::AddReplica {
        replication_factor: 4,
    };
    let replica_params = bparams(&[("max_replication_factor", "3")]);
    assert!(
        policy
            .validate_plan(&replica_plan, &replica_params, &volume)
            .is_err()
    );
    let replica_allowed = bparams(&[("maxReplicationFactor", "5")]);
    assert!(
        policy
            .validate_plan(&replica_plan, &replica_allowed, &volume)
            .is_ok()
    );
}

#[tokio::test]
async fn dry_run_rule_records_action_without_executing() {
    let mut rule_spec = spec(
        "volume:*",
        vec![condition("volume_used_percent", ">", 80.0)],
        vec![action("expandVolume", &[("increment_percent", "20")])],
    );
    rule_spec.dry_run = true;
    let engine = AutopilotEngine::new(AutopilotEngineSettings::default());
    engine.upsert_rule(rule("dry-expand", rule_spec)).unwrap();
    let metrics = std::sync::Arc::new(Metrics::new());
    let executor = SafetyExecutor::new(None);
    let resources = vec![snapshot(
        "volume",
        "vol-1",
        &[("volume_used_percent", 90.0)],
        2 * MIB,
        MIB,
        1,
        1,
    )];
    let report = engine
        .evaluate_at(&resources, &executor, &metrics, 1_000)
        .await
        .unwrap();
    assert_eq!(report.actions_executed, 0);
    assert_eq!(report.actions_dry_run, 1);
    assert_eq!(report.actions[0].status, "DryRun");
    assert!(report.actions[0].dry_run);
    assert!(report.actions[0].message.starts_with("dry-run:"));
    assert!(executor.calls().is_empty());
    assert_eq!(engine.audit().len(), 1);
    let rendered = metrics.render();
    assert!(rendered.contains("ksp_autopilot_dry_run_total"));
    assert!(rendered.contains("status=\"dry_run\""));
}

#[tokio::test]
async fn dry_run_engine_setting_overrides_rule_flag() {
    let engine = AutopilotEngine::new(AutopilotEngineSettings {
        dry_run: true,
        ..Default::default()
    });
    engine
        .upsert_rule(rule(
            "forced-dry",
            spec(
                "volume:*",
                vec![condition("volume_used_percent", ">", 80.0)],
                vec![action("alert", &[])],
            ),
        ))
        .unwrap();
    let metrics = std::sync::Arc::new(Metrics::new());
    let executor = SafetyExecutor::new(None);
    let resources = vec![snapshot(
        "volume",
        "vol-1",
        &[("volume_used_percent", 95.0)],
        MIB,
        0,
        1,
        1,
    )];
    let report = engine
        .evaluate_at(&resources, &executor, &metrics, 1_000)
        .await
        .unwrap();
    assert_eq!(report.actions_dry_run, 1);
    assert!(executor.calls().is_empty());
}

#[tokio::test]
async fn approval_required_rule_records_pending_approval() {
    let mut rule_spec = spec(
        "volume:*",
        vec![condition("volume_used_percent", ">", 80.0)],
        vec![action("expandVolume", &[("increment_percent", "20")])],
    );
    rule_spec.approval_required = true;
    let engine = AutopilotEngine::new(AutopilotEngineSettings::default());
    engine
        .upsert_rule(rule("approval-expand", rule_spec))
        .unwrap();
    let metrics = std::sync::Arc::new(Metrics::new());
    let executor = SafetyExecutor::new(None);
    let resources = vec![snapshot(
        "volume",
        "vol-1",
        &[("volume_used_percent", 90.0)],
        2 * MIB,
        MIB,
        1,
        1,
    )];
    let report = engine
        .evaluate_at(&resources, &executor, &metrics, 1_000)
        .await
        .unwrap();
    assert_eq!(report.actions_executed, 0);
    assert_eq!(report.actions_pending_approval, 1);
    assert_eq!(report.actions[0].status, "PendingApproval");
    assert!(report.actions[0].approval_required);
    assert!(executor.calls().is_empty());
    let rendered = metrics.render();
    assert!(rendered.contains("ksp_autopilot_pending_approvals_total"));
    assert!(rendered.contains(names::AUTOPILOT_PENDING_APPROVALS));
}

#[tokio::test]
async fn engine_retries_transient_failures_with_backoff_then_succeeds() {
    let engine = AutopilotEngine::new(AutopilotEngineSettings {
        safety: SafetyPolicy {
            retry_attempts: 3,
            retry_backoff_ms: 1,
            ..Default::default()
        },
        ..Default::default()
    });
    engine
        .upsert_rule(rule(
            "retry-expand",
            spec(
                "volume:*",
                vec![condition("volume_used_percent", ">", 80.0)],
                vec![action("expandVolume", &[("increment_percent", "20")])],
            ),
        ))
        .unwrap();
    let metrics = std::sync::Arc::new(Metrics::new());
    let executor = SafetyExecutor::with_failures(None, 2);
    let resources = vec![snapshot(
        "volume",
        "vol-1",
        &[("volume_used_percent", 90.0)],
        2 * MIB,
        MIB,
        1,
        1,
    )];
    let report = engine
        .evaluate_at(&resources, &executor, &metrics, 1_000)
        .await
        .unwrap();
    assert_eq!(report.actions_executed, 1);
    assert_eq!(report.actions_failed, 0);
    assert_eq!(report.actions[0].status, "Success");
    assert_eq!(executor.calls(), vec!["expandVolume:vol-1:3145728"]);
    let rendered = metrics.render();
    assert!(rendered.contains("ksp_autopilot_action_errors_total{action=\"expandVolume\",attempt=\"1\",rule=\"retry-expand\"} 1"));
    assert!(rendered.contains("ksp_autopilot_action_errors_total{action=\"expandVolume\",attempt=\"2\",rule=\"retry-expand\"} 1"));
}

#[tokio::test]
async fn engine_fails_after_exhausting_retries() {
    let engine = AutopilotEngine::new(AutopilotEngineSettings {
        safety: SafetyPolicy {
            retry_attempts: 2,
            retry_backoff_ms: 0,
            failure_alert_threshold: 99,
            ..Default::default()
        },
        ..Default::default()
    });
    engine
        .upsert_rule(rule(
            "exhaust-retries",
            spec(
                "volume:*",
                vec![condition("volume_used_percent", ">", 80.0)],
                vec![action("expandVolume", &[("increment_percent", "20")])],
            ),
        ))
        .unwrap();
    let metrics = std::sync::Arc::new(Metrics::new());
    let executor = SafetyExecutor::with_failures(None, 10);
    let resources = vec![snapshot(
        "volume",
        "vol-1",
        &[("volume_used_percent", 90.0)],
        2 * MIB,
        MIB,
        1,
        1,
    )];
    let report = engine
        .evaluate_at(&resources, &executor, &metrics, 1_000)
        .await
        .unwrap();
    assert_eq!(report.actions_failed, 1);
    assert_eq!(report.actions_executed, 0);
    assert_eq!(report.actions[0].status, "Failed");
    assert!(report.actions[0].error.contains("injected failure"));
    assert!(executor.calls().is_empty());
    let rendered = metrics.render();
    assert!(rendered.contains("attempt=\"2\""));
    assert!(!rendered.contains("ksp_autopilot_failure_alerts_total"));
}

#[tokio::test]
async fn repeated_failures_emit_alert_metric_and_success_resets_counter() {
    let engine = AutopilotEngine::new(AutopilotEngineSettings {
        safety: SafetyPolicy {
            retry_attempts: 1,
            retry_backoff_ms: 0,
            failure_alert_threshold: 2,
            ..Default::default()
        },
        ..Default::default()
    });
    let mut failing_spec = spec(
        "volume:*",
        vec![condition("volume_used_percent", ">", 80.0)],
        vec![action("expandVolume", &[("increment_percent", "20")])],
    );
    failing_spec.cooldown_seconds = 0;
    engine
        .upsert_rule(rule("failing-rule", failing_spec))
        .unwrap();
    let metrics = std::sync::Arc::new(Metrics::new());
    let executor = SafetyExecutor::with_failures(None, 100);
    let resources = vec![snapshot(
        "volume",
        "vol-1",
        &[("volume_used_percent", 90.0)],
        2 * MIB,
        MIB,
        1,
        1,
    )];

    let first = engine
        .evaluate_at(&resources, &executor, &metrics, 1_000)
        .await
        .unwrap();
    assert_eq!(first.actions_failed, 1);
    assert!(
        !metrics
            .render()
            .contains("ksp_autopilot_failure_alerts_total")
    );

    let second = engine
        .evaluate_at(&resources, &executor, &metrics, 2_000)
        .await
        .unwrap();
    assert_eq!(second.actions_failed, 1);
    let rendered = metrics.render();
    assert!(rendered.contains(
        "ksp_autopilot_failure_alerts_total{action=\"expandVolume\",rule=\"failing-rule\"} 1"
    ));

    // A success clears the consecutive-failure counter.
    executor.failures_remaining.store(0, Ordering::SeqCst);
    let success = engine
        .evaluate_at(&resources, &executor, &metrics, 3_000)
        .await
        .unwrap();
    assert_eq!(success.actions_executed, 1);

    executor.failures_remaining.store(1, Ordering::SeqCst);
    let after_reset = engine
        .evaluate_at(&resources, &executor, &metrics, 4_000)
        .await
        .unwrap();
    assert_eq!(after_reset.actions_failed, 1);
    let rendered = metrics.render();
    assert!(rendered.contains(
        "ksp_autopilot_failure_alerts_total{action=\"expandVolume\",rule=\"failing-rule\"} 1"
    ));
}

#[tokio::test]
async fn cooldown_skips_repeated_actions_until_window_expires() {
    let mut rule_spec = spec(
        "volume:*",
        vec![condition("volume_used_percent", ">", 50.0)],
        vec![action("alert", &[])],
    );
    rule_spec.cooldown_seconds = 60;
    let engine = AutopilotEngine::new(AutopilotEngineSettings::default());
    engine.upsert_rule(rule("cooled", rule_spec)).unwrap();
    let metrics = std::sync::Arc::new(Metrics::new());
    let executor = SafetyExecutor::new(None);
    let resources = vec![snapshot(
        "volume",
        "vol-1",
        &[("volume_used_percent", 80.0)],
        MIB,
        0,
        1,
        1,
    )];

    let first = engine
        .evaluate_at(&resources, &executor, &metrics, 1_000)
        .await
        .unwrap();
    assert_eq!(first.actions_executed, 1);
    let second = engine
        .evaluate_at(&resources, &executor, &metrics, 2_000)
        .await
        .unwrap();
    assert_eq!(second.actions_executed, 0);
    assert_eq!(second.actions_skipped_cooldown, 1);
    assert!(second.actions.is_empty());
    let third = engine
        .evaluate_at(&resources, &executor, &metrics, 62_000)
        .await
        .unwrap();
    assert_eq!(third.actions_executed, 1);
    assert_eq!(engine.audit().len(), 2);
    assert!(
        metrics
            .render()
            .contains("ksp_autopilot_cooldown_skips_total")
    );
}

#[tokio::test]
async fn max_actions_per_cycle_caps_multi_resource_actions() {
    let engine = AutopilotEngine::new(AutopilotEngineSettings {
        safety: SafetyPolicy {
            max_actions_per_cycle: 1,
            ..Default::default()
        },
        ..Default::default()
    });
    engine
        .upsert_rule(rule(
            "cap",
            spec(
                "volume:*",
                vec![condition("volume_used_percent", ">", 10.0)],
                vec![action("alert", &[])],
            ),
        ))
        .unwrap();
    let metrics = std::sync::Arc::new(Metrics::new());
    let executor = SafetyExecutor::new(None);
    let resources = vec![
        snapshot(
            "volume",
            "vol-1",
            &[("volume_used_percent", 90.0)],
            MIB,
            0,
            1,
            1,
        ),
        snapshot(
            "volume",
            "vol-2",
            &[("volume_used_percent", 90.0)],
            MIB,
            0,
            1,
            1,
        ),
    ];
    let report = engine
        .evaluate_at(&resources, &executor, &metrics, 1_000)
        .await
        .unwrap();
    assert_eq!(report.actions_executed, 1);
    assert_eq!(report.actions.len(), 1);
    assert_eq!(executor.calls().len(), 1);
    assert!(
        metrics
            .render()
            .contains("ksp_autopilot_skipped_total{reason=\"max_actions_per_cycle\"} 1")
    );
}

#[tokio::test]
async fn invalid_action_parameters_are_rejected_without_calling_executor() {
    let engine = AutopilotEngine::new(AutopilotEngineSettings::default());
    let invalid_rule = AutopilotRule::new(
        "bad-params",
        "default",
        spec(
            "volume:*",
            vec![condition("volume_used_percent", ">", 80.0)],
            vec![action("expandVolume", &[("increment_percent", "-5")])],
        ),
    );
    assert!(invalid_rule.is_err());
    let executor = SafetyExecutor::new(None);
    assert!(executor.calls().is_empty());
    assert!(engine.audit().is_empty());
}

#[tokio::test]
async fn manual_execution_supports_approval_and_validates_requests() {
    let engine = AutopilotEngine::new(AutopilotEngineSettings {
        safety: SafetyPolicy {
            retry_attempts: 1,
            retry_backoff_ms: 0,
            ..Default::default()
        },
        ..Default::default()
    });
    let metrics = std::sync::Arc::new(Metrics::new());
    let resource = snapshot(
        "volume",
        "vol-1",
        &[("volume_used_percent", 50.0)],
        2 * MIB,
        MIB,
        1,
        1,
    );
    let executor = SafetyExecutor::new(Some(resource));

    let pending_request = ExecuteAutopilotActionRequest {
        action_id: String::new(),
        rule_name: "manual".into(),
        action_type: "expandVolume".into(),
        target_type: "volume".into(),
        target_id: "vol-1".into(),
        parameters: params(&[("increment_percent", "50")]),
        dry_run: false,
        approval_required: true,
        approved: false,
    };
    let pending = engine
        .execute_manual(&pending_request, &executor, &metrics)
        .await
        .unwrap();
    assert!(!pending.executed);
    assert_eq!(pending.status, "PendingApproval");
    assert!(executor.calls().is_empty());
    let action_id = pending.action.as_ref().unwrap().action_id.clone();
    assert!(!action_id.is_empty());

    let approve_request = ExecuteAutopilotActionRequest {
        action_id: action_id.clone(),
        approved: true,
        ..Default::default()
    };
    let approved = engine
        .execute_manual(&approve_request, &executor, &metrics)
        .await
        .unwrap();
    assert!(approved.executed);
    assert_eq!(approved.status, "Success");
    assert_eq!(executor.calls(), vec!["expandVolume:vol-1:3145728"]);
    assert_eq!(engine.audit().get(&action_id).unwrap().status, "Success");

    let dry_request = ExecuteAutopilotActionRequest {
        rule_name: "manual".into(),
        action_type: "expandVolume".into(),
        target_type: "volume".into(),
        target_id: "vol-1".into(),
        parameters: params(&[("increment_percent", "50")]),
        dry_run: true,
        ..Default::default()
    };
    let dry = engine
        .execute_manual(&dry_request, &executor, &metrics)
        .await
        .unwrap();
    assert!(!dry.executed);
    assert_eq!(dry.status, "DryRun");

    let missing_type = ExecuteAutopilotActionRequest::default();
    assert!(
        engine
            .execute_manual(&missing_type, &executor, &metrics)
            .await
            .is_err()
    );

    let no_resource = SafetyExecutor::new(None);
    assert!(
        engine
            .execute_manual(&dry_request, &no_resource, &metrics)
            .await
            .is_err()
    );

    let bad_param_request = ExecuteAutopilotActionRequest {
        rule_name: "manual".into(),
        action_type: "expandVolume".into(),
        target_type: "volume".into(),
        target_id: "vol-1".into(),
        parameters: params(&[("increment_percent", "-5")]),
        ..Default::default()
    };
    assert!(
        engine
            .execute_manual(&bad_param_request, &executor, &metrics)
            .await
            .is_err()
    );

    // Safety limits are reported as failed responses rather than panics.
    let too_large_request = ExecuteAutopilotActionRequest {
        rule_name: "manual".into(),
        action_type: "expandVolume".into(),
        target_type: "volume".into(),
        target_id: "vol-1".into(),
        parameters: params(&[("increment_bytes", &(2048 * GIB).to_string())]),
        ..Default::default()
    };
    let too_large = engine
        .execute_manual(&too_large_request, &executor, &metrics)
        .await
        .unwrap();
    assert!(!too_large.executed);
    assert_eq!(too_large.status, "Failed");
    assert!(too_large.error.contains("safety limit"));
    let _ = build_plan(
        "alert",
        &BTreeMap::new(),
        &snapshot("pool", "n", &[], MIB, 0, 0, 0),
    );
}
