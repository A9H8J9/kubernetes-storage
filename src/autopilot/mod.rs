//! Phase 4 intelligent automation: rule engine, safety, cooldowns and audit.

pub mod actions;
pub mod audit;
pub mod cooldown;
pub mod engine;
pub mod metrics;
pub mod rule;
pub mod safety;

pub use actions::{ActionPlan, ActionType, AutopilotActionExecutor};
pub use audit::AuditLog;
pub use cooldown::CooldownTracker;
pub use engine::{AutopilotEngine, AutopilotEngineSettings, EvaluationReport};
pub use metrics::{
    MetricQueryFilter, ResourceSnapshot, SUPPORTED_METRICS, is_supported_metric, pool_snapshot,
    snapshots_from_state, volume_snapshot,
};
pub use rule::{
    AutopilotRule, AutopilotRuleSpec, ConditionOperator, RuleActionSpec, RuleCondition, Selector,
    parse_selector,
};
pub use safety::SafetyPolicy;
