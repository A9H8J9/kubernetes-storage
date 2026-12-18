//! Autopilot safety limits, dry-run/approval decisions and retry policy.

use std::collections::BTreeMap;

use crate::autopilot::actions::ActionPlan;
use crate::autopilot::metrics::ResourceSnapshot;
use crate::core::domain::{GIB, MAX_REPLICATION_FACTOR};
use crate::core::error::AppError;

pub const DEFAULT_MAX_EXPAND_BYTES: u64 = 1024 * GIB;
pub const DEFAULT_MAX_POOL_BYTES: u64 = 16 * 1024 * GIB;
pub const DEFAULT_MAX_ACTIONS_PER_CYCLE: usize = 32;
pub const DEFAULT_RETRY_ATTEMPTS: u32 = 3;
pub const DEFAULT_RETRY_BACKOFF_MS: u64 = 100;
pub const DEFAULT_FAILURE_ALERT_THRESHOLD: u32 = 3;

#[derive(Debug, Clone, PartialEq)]
pub struct SafetyPolicy {
    pub max_expand_bytes: u64,
    pub max_pool_bytes: u64,
    pub max_replication_factor: u32,
    pub max_actions_per_cycle: usize,
    pub retry_attempts: u32,
    pub retry_backoff_ms: u64,
    pub failure_alert_threshold: u32,
}

impl Default for SafetyPolicy {
    fn default() -> Self {
        Self {
            max_expand_bytes: DEFAULT_MAX_EXPAND_BYTES,
            max_pool_bytes: DEFAULT_MAX_POOL_BYTES,
            max_replication_factor: MAX_REPLICATION_FACTOR,
            max_actions_per_cycle: DEFAULT_MAX_ACTIONS_PER_CYCLE,
            retry_attempts: DEFAULT_RETRY_ATTEMPTS,
            retry_backoff_ms: DEFAULT_RETRY_BACKOFF_MS,
            failure_alert_threshold: DEFAULT_FAILURE_ALERT_THRESHOLD,
        }
    }
}

fn parameter<'a>(parameters: &'a BTreeMap<String, String>, keys: &[&str]) -> Option<&'a str> {
    for key in keys {
        if let Some(value) = parameters.get(*key) {
            return Some(value.as_str());
        }
    }
    None
}

fn parameter_u64(
    parameters: &BTreeMap<String, String>,
    keys: &[&str],
    name: &str,
) -> Result<Option<u64>, AppError> {
    match parameter(parameters, keys) {
        Some(value) => value.trim().parse::<u64>().map(Some).map_err(|error| {
            AppError::InvalidArgument(format!("invalid {name} value {value:?}: {error}"))
        }),
        None => Ok(None),
    }
}

impl SafetyPolicy {
    pub fn validate_plan(
        &self,
        plan: &ActionPlan,
        parameters: &BTreeMap<String, String>,
        target: &ResourceSnapshot,
    ) -> Result<(), AppError> {
        match plan {
            ActionPlan::ExpandVolume { new_size_bytes } => {
                if *new_size_bytes > self.max_expand_bytes {
                    return Err(AppError::FailedPrecondition(format!(
                        "safety limit: expandVolume target {} exceeds max_expand_bytes {}",
                        new_size_bytes, self.max_expand_bytes
                    )));
                }
                if let Some(rule_max) = parameter_u64(
                    parameters,
                    &["max_size_bytes", "maxSizeBytes"],
                    "max_size_bytes",
                )? && *new_size_bytes > rule_max
                {
                    return Err(AppError::FailedPrecondition(format!(
                        "safety limit: expandVolume target {} exceeds rule max_size_bytes {}",
                        new_size_bytes, rule_max
                    )));
                }
            }
            ActionPlan::ExpandPool { new_capacity_bytes } => {
                if *new_capacity_bytes > self.max_pool_bytes {
                    return Err(AppError::FailedPrecondition(format!(
                        "safety limit: expandPool target {} exceeds max_pool_bytes {}",
                        new_capacity_bytes, self.max_pool_bytes
                    )));
                }
                if let Some(rule_max) = parameter_u64(
                    parameters,
                    &["max_capacity_bytes", "maxCapacityBytes"],
                    "max_capacity_bytes",
                )? && *new_capacity_bytes > rule_max
                {
                    return Err(AppError::FailedPrecondition(format!(
                        "safety limit: expandPool target {} exceeds rule max_capacity_bytes {}",
                        new_capacity_bytes, rule_max
                    )));
                }
            }
            ActionPlan::AddReplica { replication_factor } => {
                let limit = self.max_replication_factor.min(MAX_REPLICATION_FACTOR);
                if *replication_factor > limit {
                    return Err(AppError::FailedPrecondition(format!(
                        "safety limit: addReplica target {} exceeds max_replication_factor {}",
                        replication_factor, limit
                    )));
                }
                if let Some(rule_max) = parameter_u64(
                    parameters,
                    &["max_replication_factor", "maxReplicationFactor"],
                    "max_replication_factor",
                )? && (*replication_factor as u64) > rule_max
                {
                    return Err(AppError::FailedPrecondition(format!(
                        "safety limit: addReplica target {} exceeds rule max_replication_factor {}",
                        replication_factor, rule_max
                    )));
                }
                if target.resource_type != "volume" {
                    return Err(AppError::InvalidArgument(
                        "addReplica target must be a volume".into(),
                    ));
                }
            }
            ActionPlan::Alert { .. } => {}
        }
        Ok(())
    }

    pub fn validate_policy(&self) -> Result<(), AppError> {
        if self.max_expand_bytes == 0 || self.max_pool_bytes == 0 {
            return Err(AppError::Configuration(
                "autopilot max expand and pool limits must be positive".into(),
            ));
        }
        if self.max_replication_factor == 0 || self.max_replication_factor > MAX_REPLICATION_FACTOR
        {
            return Err(AppError::Configuration(format!(
                "autopilot max_replication_factor must be between 1 and {MAX_REPLICATION_FACTOR}"
            )));
        }
        if self.retry_attempts == 0 {
            return Err(AppError::Configuration(
                "autopilot retry_attempts must be at least 1".into(),
            ));
        }
        if self.failure_alert_threshold == 0 {
            return Err(AppError::Configuration(
                "autopilot failure_alert_threshold must be at least 1".into(),
            ));
        }
        Ok(())
    }
}
