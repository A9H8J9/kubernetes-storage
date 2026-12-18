//! Autopilot rule evaluation, safety enforcement, retries and auditing.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::autopilot::actions::{
    ActionPlan, AutopilotActionExecutor, build_plan, parameter_dry_run,
};
use crate::autopilot::audit::{AuditLog, DEFAULT_HISTORY_LIMIT};
use crate::autopilot::cooldown::CooldownTracker;
use crate::autopilot::metrics::ResourceSnapshot;
use crate::autopilot::rule::{AutopilotRule, parse_selector};
use crate::autopilot::safety::SafetyPolicy;
use crate::core::error::AppError;
use crate::core::health::now_ms;
use crate::observability::Metrics;
use crate::observability::http::names;
use crate::proto::ksp::{
    AutopilotAction, ExecuteAutopilotActionRequest, ExecuteAutopilotActionResponse,
};

#[derive(Debug, Clone, PartialEq, Default)]
pub struct AutopilotEngineSettings {
    pub dry_run: bool,
    pub approval_required: bool,
    pub safety: SafetyPolicy,
}

#[derive(Debug, Clone, Default)]
pub struct EvaluationReport {
    pub rules_evaluated: usize,
    pub resources_matched: usize,
    pub conditions_matched: usize,
    pub actions_executed: usize,
    pub actions_dry_run: usize,
    pub actions_pending_approval: usize,
    pub actions_failed: usize,
    pub actions_skipped_cooldown: usize,
    pub actions: Vec<AutopilotAction>,
}

pub struct AutopilotEngine {
    settings: AutopilotEngineSettings,
    rules: Mutex<BTreeMap<String, AutopilotRule>>,
    cooldown: CooldownTracker,
    audit: AuditLog,
    consecutive_failures: Mutex<BTreeMap<String, u32>>,
}

impl AutopilotEngine {
    pub fn new(settings: AutopilotEngineSettings) -> Self {
        Self {
            settings,
            rules: Mutex::new(BTreeMap::new()),
            cooldown: CooldownTracker::new(),
            audit: AuditLog::with_capacity(DEFAULT_HISTORY_LIMIT),
            consecutive_failures: Mutex::new(BTreeMap::new()),
        }
    }

    pub fn settings(&self) -> &AutopilotEngineSettings {
        &self.settings
    }

    pub fn cooldown(&self) -> &CooldownTracker {
        &self.cooldown
    }

    pub fn audit(&self) -> &AuditLog {
        &self.audit
    }

    pub fn audit_recent(&self, limit: usize, rule_filter: &str) -> Vec<AutopilotAction> {
        self.audit.recent(limit, rule_filter)
    }

    pub fn upsert_rule(&self, rule: AutopilotRule) -> Result<AutopilotRule, AppError> {
        rule.spec.validate()?;
        if let Ok(mut rules) = self.rules.lock() {
            rules.insert(rule.name.clone(), rule.clone());
        }
        Ok(rule)
    }

    pub fn add_rule(&self, rule: AutopilotRule) -> Result<AutopilotRule, AppError> {
        self.upsert_rule(rule)
    }

    pub fn remove_rule(&self, name: &str) -> Option<AutopilotRule> {
        self.rules
            .lock()
            .ok()
            .and_then(|mut rules| rules.remove(name))
    }

    pub fn rule(&self, name: &str) -> Option<AutopilotRule> {
        self.rules
            .lock()
            .ok()
            .and_then(|rules| rules.get(name).cloned())
    }

    pub fn list_rules(&self) -> Vec<AutopilotRule> {
        self.rules
            .lock()
            .map(|rules| rules.values().cloned().collect())
            .unwrap_or_default()
    }

    pub fn rule_count(&self) -> usize {
        self.rules.lock().map(|rules| rules.len()).unwrap_or(0)
    }

    pub fn clear_rules(&self) {
        if let Ok(mut rules) = self.rules.lock() {
            rules.clear();
        }
    }

    pub async fn evaluate(
        &self,
        resources: &[ResourceSnapshot],
        executor: &dyn AutopilotActionExecutor,
        metrics: &Arc<Metrics>,
    ) -> Result<EvaluationReport, AppError> {
        self.evaluate_at(resources, executor, metrics, now_ms())
            .await
    }

    pub async fn evaluate_at(
        &self,
        resources: &[ResourceSnapshot],
        executor: &dyn AutopilotActionExecutor,
        metrics: &Arc<Metrics>,
        timestamp_ms: i64,
    ) -> Result<EvaluationReport, AppError> {
        let rules = self.list_rules();
        let mut report = EvaluationReport::default();
        metrics.counter_inc(names::AUTOPILOT_EVALUATIONS_TOTAL, &[]);
        metrics.gauge_set(names::AUTOPILOT_RULES, &[], rules.len() as f64);

        let mut attempted = 0usize;
        for rule in rules {
            if !rule.spec.enabled {
                continue;
            }
            report.rules_evaluated += 1;
            let selector = parse_selector(&rule.spec.selector)?;
            for resource in resources {
                if !selector.matches(resource) {
                    continue;
                }
                report.resources_matched += 1;
                let mut matched = true;
                for condition in &rule.spec.conditions {
                    let Some(actual) = resource.metric(&condition.metric) else {
                        matched = false;
                        break;
                    };
                    if !condition.evaluate(actual).unwrap_or(false) {
                        matched = false;
                        break;
                    }
                }
                if !matched {
                    continue;
                }
                report.conditions_matched += 1;
                for action_spec in &rule.spec.actions {
                    let key = CooldownTracker::make_key(
                        &rule.name,
                        &resource.resource_type,
                        &resource.resource_id,
                        &action_spec.action_type,
                    );
                    if self
                        .cooldown
                        .is_active(&key, timestamp_ms, rule.spec.cooldown_seconds)
                    {
                        report.actions_skipped_cooldown += 1;
                        metrics.counter_inc(
                            names::AUTOPILOT_COOLDOWN_SKIPS_TOTAL,
                            &[
                                ("rule", rule.name.as_str()),
                                ("action", action_spec.action_type.as_str()),
                            ],
                        );
                        continue;
                    }
                    if attempted >= self.settings.safety.max_actions_per_cycle {
                        metrics.counter_inc(
                            names::AUTOPILOT_SKIPPED_TOTAL,
                            &[("reason", "max_actions_per_cycle")],
                        );
                        continue;
                    }
                    attempted += 1;
                    let action = self
                        .run_rule_action(
                            &rule,
                            action_spec,
                            resource,
                            executor,
                            metrics,
                            timestamp_ms,
                        )
                        .await;
                    self.cooldown.record(&key, timestamp_ms);
                    match action.status.as_str() {
                        "Success" => report.actions_executed += 1,
                        "DryRun" => report.actions_dry_run += 1,
                        "PendingApproval" => report.actions_pending_approval += 1,
                        "Failed" => report.actions_failed += 1,
                        _ => {}
                    }
                    report.actions.push(action);
                }
            }
        }
        Ok(report)
    }

    async fn run_rule_action(
        &self,
        rule: &AutopilotRule,
        action_spec: &crate::autopilot::rule::RuleActionSpec,
        resource: &ResourceSnapshot,
        executor: &dyn AutopilotActionExecutor,
        metrics: &Arc<Metrics>,
        timestamp_ms: i64,
    ) -> AutopilotAction {
        let action_id = format!("act-{}", uuid::Uuid::new_v4());
        let parameters: BTreeMap<String, String> = action_spec.parameters.clone();
        let mut action = AutopilotAction {
            action_id: action_id.clone(),
            rule_name: rule.name.clone(),
            action_type: action_spec.action_type.clone(),
            target_type: resource.resource_type.clone(),
            target_id: resource.resource_id.clone(),
            status: String::new(),
            dry_run: false,
            approval_required: false,
            message: String::new(),
            parameters: parameters.clone().into_iter().collect(),
            timestamp_ms,
            error: String::new(),
            previous_state: String::new(),
            new_state: String::new(),
        };

        let plan = match build_plan(&action_spec.action_type, &parameters, resource) {
            Ok(plan) => plan,
            Err(error) => {
                return self.finish_failure(action, error, rule, resource, metrics);
            }
        };
        let (previous, next, description) = plan.describe(resource);
        action.previous_state = previous;
        action.new_state = next;

        let dry_run = self.settings.dry_run || rule.spec.dry_run || parameter_dry_run(&parameters);
        let approval_required = self.settings.approval_required || rule.spec.approval_required;
        action.dry_run = dry_run;
        action.approval_required = approval_required;

        if let Err(error) = self
            .settings
            .safety
            .validate_plan(&plan, &parameters, resource)
        {
            return self.finish_failure(action, error, rule, resource, metrics);
        }

        if dry_run {
            action.status = "DryRun".to_string();
            action.message = format!("dry-run: {description}");
            metrics.counter_inc(
                names::AUTOPILOT_DRY_RUN_TOTAL,
                &[("rule", rule.name.as_str()), ("action", plan.action_type())],
            );
            metrics.counter_inc(
                names::AUTOPILOT_ACTIONS_TOTAL,
                &[
                    ("rule", rule.name.as_str()),
                    ("action", plan.action_type()),
                    ("status", "dry_run"),
                ],
            );
            return self.audit.record(action);
        }

        if approval_required {
            action.status = "PendingApproval".to_string();
            action.message = format!("approval required: {description}");
            metrics.counter_inc(
                names::AUTOPILOT_PENDING_APPROVALS_TOTAL,
                &[("rule", rule.name.as_str()), ("action", plan.action_type())],
            );
            metrics.counter_inc(
                names::AUTOPILOT_ACTIONS_TOTAL,
                &[
                    ("rule", rule.name.as_str()),
                    ("action", plan.action_type()),
                    ("status", "pending_approval"),
                ],
            );
            return self.audit.record(action);
        }

        match self
            .execute_with_retries(&plan, &rule.name, resource, executor, metrics)
            .await
        {
            Ok(message) => {
                action.status = "Success".to_string();
                action.message = message;
                self.clear_failure(
                    &rule.name,
                    &resource.resource_type,
                    &resource.resource_id,
                    plan.action_type(),
                );
                metrics.counter_inc(
                    names::AUTOPILOT_ACTIONS_TOTAL,
                    &[
                        ("rule", rule.name.as_str()),
                        ("action", plan.action_type()),
                        ("status", "success"),
                    ],
                );
                if plan.action_type() == "alert" {
                    metrics.counter_inc(
                        names::AUTOPILOT_ALERTS_TOTAL,
                        &[
                            ("rule", rule.name.as_str()),
                            (
                                "target",
                                format!("{}:{}", resource.resource_type, resource.resource_id)
                                    .as_str(),
                            ),
                        ],
                    );
                }
                self.audit.record(action)
            }
            Err(error) => self.finish_failure(action, error, rule, resource, metrics),
        }
    }

    fn finish_failure(
        &self,
        mut action: AutopilotAction,
        error: AppError,
        rule: &AutopilotRule,
        resource: &ResourceSnapshot,
        metrics: &Arc<Metrics>,
    ) -> AutopilotAction {
        action.status = "Failed".to_string();
        action.error = error.to_string();
        action.message = format!(
            "{}:{} {} action failed: {}",
            resource.resource_type, resource.resource_id, action.action_type, error
        );
        metrics.counter_inc(
            names::AUTOPILOT_ACTIONS_TOTAL,
            &[
                ("rule", rule.name.as_str()),
                ("action", action.action_type.as_str()),
                ("status", "failed"),
            ],
        );
        let count = self.record_failure(
            &rule.name,
            &resource.resource_type,
            &resource.resource_id,
            &action.action_type,
        );
        if count >= self.settings.safety.failure_alert_threshold {
            metrics.counter_inc(
                names::AUTOPILOT_FAILURE_ALERTS_TOTAL,
                &[
                    ("rule", rule.name.as_str()),
                    ("action", action.action_type.as_str()),
                ],
            );
            tracing::warn!(
                rule = %rule.name,
                target = %format!("{}:{}", resource.resource_type, resource.resource_id),
                action = %action.action_type,
                consecutive_failures = count,
                error = %action.error,
                "autopilot action repeatedly failed"
            );
        }
        self.audit.record(action)
    }

    fn failure_key(
        rule_name: &str,
        resource_type: &str,
        resource_id: &str,
        action_type: &str,
    ) -> String {
        format!("{rule_name}|{resource_type}|{resource_id}|{action_type}")
    }

    fn record_failure(
        &self,
        rule_name: &str,
        resource_type: &str,
        resource_id: &str,
        action_type: &str,
    ) -> u32 {
        let key = Self::failure_key(rule_name, resource_type, resource_id, action_type);
        let mut failures = match self.consecutive_failures.lock() {
            Ok(failures) => failures,
            Err(_) => return 0,
        };
        let count = failures.entry(key).or_insert(0);
        *count = count.saturating_add(1);
        *count
    }

    fn clear_failure(
        &self,
        rule_name: &str,
        resource_type: &str,
        resource_id: &str,
        action_type: &str,
    ) {
        let key = Self::failure_key(rule_name, resource_type, resource_id, action_type);
        if let Ok(mut failures) = self.consecutive_failures.lock() {
            failures.remove(&key);
        }
    }

    async fn execute_with_retries(
        &self,
        plan: &ActionPlan,
        rule_name: &str,
        target: &ResourceSnapshot,
        executor: &dyn AutopilotActionExecutor,
        metrics: &Arc<Metrics>,
    ) -> Result<String, AppError> {
        let attempts = self.settings.safety.retry_attempts.max(1);
        let backoff_ms = self.settings.safety.retry_backoff_ms;
        let mut last_error = None;
        for attempt in 1..=attempts {
            let result = match plan {
                ActionPlan::ExpandVolume { new_size_bytes } => {
                    executor
                        .execute_expand_volume(&target.resource_id, *new_size_bytes)
                        .await
                }
                ActionPlan::AddReplica { replication_factor } => {
                    executor
                        .execute_add_replica(&target.resource_id, *replication_factor)
                        .await
                }
                ActionPlan::ExpandPool { new_capacity_bytes } => {
                    executor
                        .execute_expand_pool(&target.resource_id, *new_capacity_bytes)
                        .await
                }
                ActionPlan::Alert { message } => {
                    executor
                        .execute_alert(
                            rule_name,
                            &target.resource_type,
                            &target.resource_id,
                            message,
                        )
                        .await
                }
            };
            match result {
                Ok(message) => return Ok(message),
                Err(error) => {
                    metrics.counter_inc(
                        names::AUTOPILOT_ACTION_ERRORS_TOTAL,
                        &[
                            ("rule", rule_name),
                            ("action", plan.action_type()),
                            ("attempt", attempt.to_string().as_str()),
                        ],
                    );
                    last_error = Some(error);
                    if attempt < attempts && backoff_ms > 0 {
                        let factor = 1u64 << (attempt - 1).min(10);
                        let delay = backoff_ms.saturating_mul(factor);
                        if delay > 0 {
                            tokio::time::sleep(Duration::from_millis(delay)).await;
                        }
                    }
                }
            }
        }
        Err(last_error.unwrap_or_else(|| AppError::Unavailable("action failed".into())))
    }

    /// Executes an explicit action request (used for approvals and CLI/API).
    pub async fn execute_manual(
        &self,
        request: &ExecuteAutopilotActionRequest,
        executor: &dyn AutopilotActionExecutor,
        metrics: &Arc<Metrics>,
    ) -> Result<ExecuteAutopilotActionResponse, AppError> {
        let timestamp_ms = now_ms();
        let existing = if request.action_id.is_empty() {
            None
        } else {
            self.audit.get(&request.action_id)
        };
        let rule_name = if !request.rule_name.is_empty() {
            request.rule_name.clone()
        } else {
            existing
                .as_ref()
                .map(|action| action.rule_name.clone())
                .unwrap_or_default()
        };
        let action_type = if !request.action_type.is_empty() {
            request.action_type.clone()
        } else {
            existing
                .as_ref()
                .map(|action| action.action_type.clone())
                .unwrap_or_default()
        };
        let target_type = if !request.target_type.is_empty() {
            request.target_type.clone()
        } else {
            existing
                .as_ref()
                .map(|action| action.target_type.clone())
                .unwrap_or_default()
        };
        let target_id = if !request.target_id.is_empty() {
            request.target_id.clone()
        } else {
            existing
                .as_ref()
                .map(|action| action.target_id.clone())
                .unwrap_or_default()
        };
        let parameters: BTreeMap<String, String> = if !request.parameters.is_empty() {
            request.parameters.clone().into_iter().collect()
        } else {
            existing
                .as_ref()
                .map(|action| action.parameters.clone().into_iter().collect())
                .unwrap_or_default()
        };
        if action_type.is_empty() {
            return Err(AppError::InvalidArgument(
                "execute autopilot action requires an action_type".into(),
            ));
        }
        if target_type.is_empty() || target_id.is_empty() {
            return Err(AppError::InvalidArgument(
                "execute autopilot action requires target_type and target_id".into(),
            ));
        }
        let normalized_target_type = match target_type.as_str() {
            "node" => "pool",
            other => other,
        };
        let Some(snapshot) = executor
            .lookup_resource(normalized_target_type, &target_id)
            .await?
        else {
            return Err(AppError::NotFound(format!(
                "target {target_type}:{target_id} not found"
            )));
        };
        let plan = build_plan(&action_type, &parameters, &snapshot)?;
        let (previous, next, description) = plan.describe(&snapshot);
        let action_id = if !request.action_id.is_empty() {
            request.action_id.clone()
        } else {
            format!("act-{}", uuid::Uuid::new_v4())
        };
        let dry_run = request.dry_run || self.settings.dry_run;
        let approval_required = request.approval_required || self.settings.approval_required;
        let mut action = AutopilotAction {
            action_id,
            rule_name,
            action_type: action_type.clone(),
            target_type: normalized_target_type.to_string(),
            target_id,
            status: String::new(),
            dry_run,
            approval_required,
            message: description.clone(),
            parameters: parameters.clone().into_iter().collect(),
            timestamp_ms,
            error: String::new(),
            previous_state: previous,
            new_state: next,
        };
        let response_for =
            |executed: bool, action: &AutopilotAction| ExecuteAutopilotActionResponse {
                executed,
                dry_run: action.dry_run,
                status: action.status.clone(),
                message: action.message.clone(),
                action: Some(action.clone()),
                error: action.error.clone(),
            };

        if dry_run {
            action.status = "DryRun".to_string();
            action.message = format!("dry-run: {description}");
            metrics.counter_inc(
                names::AUTOPILOT_DRY_RUN_TOTAL,
                &[
                    ("rule", action.rule_name.as_str()),
                    ("action", action_type.as_str()),
                ],
            );
            metrics.counter_inc(
                names::AUTOPILOT_ACTIONS_TOTAL,
                &[
                    ("rule", action.rule_name.as_str()),
                    ("action", action_type.as_str()),
                    ("status", "dry_run"),
                ],
            );
            let action = self.audit.upsert(action);
            return Ok(response_for(false, &action));
        }
        if approval_required && !request.approved {
            action.status = "PendingApproval".to_string();
            action.message = format!("approval required: {description}");
            metrics.counter_inc(
                names::AUTOPILOT_PENDING_APPROVALS_TOTAL,
                &[
                    ("rule", action.rule_name.as_str()),
                    ("action", action_type.as_str()),
                ],
            );
            metrics.counter_inc(
                names::AUTOPILOT_ACTIONS_TOTAL,
                &[
                    ("rule", action.rule_name.as_str()),
                    ("action", action_type.as_str()),
                    ("status", "pending_approval"),
                ],
            );
            let action = self.audit.upsert(action);
            return Ok(response_for(false, &action));
        }
        if let Err(error) = self
            .settings
            .safety
            .validate_plan(&plan, &parameters, &snapshot)
        {
            action.status = "Failed".to_string();
            action.error = error.to_string();
            action.message = format!("{description}: {error}");
            metrics.counter_inc(
                names::AUTOPILOT_ACTIONS_TOTAL,
                &[
                    ("rule", action.rule_name.as_str()),
                    ("action", action_type.as_str()),
                    ("status", "failed"),
                ],
            );
            let action = self.audit.upsert(action);
            return Ok(response_for(false, &action));
        }
        match self
            .execute_with_retries(
                &plan,
                &action.rule_name.clone(),
                &snapshot,
                executor,
                metrics,
            )
            .await
        {
            Ok(message) => {
                action.status = "Success".to_string();
                action.message = message;
                metrics.counter_inc(
                    names::AUTOPILOT_ACTIONS_TOTAL,
                    &[
                        ("rule", action.rule_name.as_str()),
                        ("action", action_type.as_str()),
                        ("status", "success"),
                    ],
                );
                let action = self.audit.upsert(action);
                Ok(response_for(true, &action))
            }
            Err(error) => {
                action.status = "Failed".to_string();
                action.error = error.to_string();
                action.message = format!("{description}: {error}");
                metrics.counter_inc(
                    names::AUTOPILOT_ACTIONS_TOTAL,
                    &[
                        ("rule", action.rule_name.as_str()),
                        ("action", action_type.as_str()),
                        ("status", "failed"),
                    ],
                );
                let action = self.audit.upsert(action);
                Ok(response_for(false, &action))
            }
        }
    }
}
