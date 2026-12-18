//! Autopilot action types, parameter parsing and action planning.

use std::collections::BTreeMap;

use async_trait::async_trait;

use crate::autopilot::metrics::ResourceSnapshot;
use crate::core::domain::{MAX_REPLICATION_FACTOR, MIB};
use crate::core::error::AppError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ActionType {
    ExpandVolume,
    AddReplica,
    ExpandPool,
    Alert,
}

impl ActionType {
    pub fn parse(value: &str) -> Result<Self, AppError> {
        let normalized: String = value
            .chars()
            .filter(|character| character.is_ascii_alphanumeric())
            .flat_map(char::to_lowercase)
            .collect();
        match normalized.as_str() {
            "expandvolume" => Ok(Self::ExpandVolume),
            "addreplica" | "addreplicas" => Ok(Self::AddReplica),
            "expandpool" => Ok(Self::ExpandPool),
            "alert" | "notify" => Ok(Self::Alert),
            _ => Err(AppError::InvalidArgument(format!(
                "unsupported autopilot action type {value:?}; expected expandVolume, addReplica, expandPool, or alert"
            ))),
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::ExpandVolume => "expandVolume",
            Self::AddReplica => "addReplica",
            Self::ExpandPool => "expandPool",
            Self::Alert => "alert",
        }
    }
}

fn param<'a>(parameters: &'a BTreeMap<String, String>, keys: &[&str]) -> Option<&'a str> {
    for key in keys {
        if let Some(value) = parameters.get(*key) {
            return Some(value.as_str());
        }
    }
    None
}

fn parse_u64(name: &str, value: &str) -> Result<u64, AppError> {
    value.trim().parse::<u64>().map_err(|error| {
        AppError::InvalidArgument(format!("invalid {name} value {value:?}: {error}"))
    })
}

fn parse_u32(name: &str, value: &str) -> Result<u32, AppError> {
    value.trim().parse::<u32>().map_err(|error| {
        AppError::InvalidArgument(format!("invalid {name} value {value:?}: {error}"))
    })
}

fn parse_percent(name: &str, value: &str) -> Result<f64, AppError> {
    let parsed = value.trim().parse::<f64>().map_err(|error| {
        AppError::InvalidArgument(format!("invalid {name} value {value:?}: {error}"))
    })?;
    if !parsed.is_finite() || parsed <= 0.0 || parsed > 1000.0 {
        return Err(AppError::InvalidArgument(format!(
            "{name} must be a finite percentage between 0 and 1000"
        )));
    }
    Ok(parsed)
}

fn round_up_mib(bytes: u64) -> u64 {
    bytes.div_ceil(MIB).saturating_mul(MIB)
}

pub fn validate_action_spec(
    action_type: &str,
    parameters: &BTreeMap<String, String>,
) -> Result<ActionType, AppError> {
    let kind = ActionType::parse(action_type)?;
    match kind {
        ActionType::ExpandVolume | ActionType::ExpandPool => {
            for key in ["size_bytes", "increment_bytes"] {
                if let Some(value) = param(parameters, &[key, &key.replace('_', "Bytes")]) {
                    let parsed = parse_u64(key, value)?;
                    if parsed == 0 {
                        return Err(AppError::InvalidArgument(format!("{key} must be positive")));
                    }
                }
            }
            if let Some(value) = param(
                parameters,
                &["increment_percent", "incrementPercent", "percent"],
            ) {
                parse_percent("increment_percent", value)?;
            }
            for key in ["max_size_bytes", "max_capacity_bytes"] {
                if let Some(value) = param(parameters, &[key, &key.replace("_bytes", "Bytes")])
                    && parse_u64(key, value)? == 0
                {
                    return Err(AppError::InvalidArgument(format!("{key} must be positive")));
                }
            }
        }
        ActionType::AddReplica => {
            if let Some(value) = param(parameters, &["increment", "count"]) {
                let increment = parse_u32("increment", value)?;
                if increment == 0 {
                    return Err(AppError::InvalidArgument(
                        "replica increment must be positive".into(),
                    ));
                }
            }
            if let Some(value) = param(
                parameters,
                &["max_replication_factor", "maxReplicationFactor"],
            ) {
                let limit = parse_u32("max_replication_factor", value)?;
                if limit == 0 || limit > MAX_REPLICATION_FACTOR {
                    return Err(AppError::InvalidArgument(format!(
                        "max_replication_factor must be between 1 and {MAX_REPLICATION_FACTOR}"
                    )));
                }
            }
        }
        ActionType::Alert => {}
    }
    Ok(kind)
}

/// Returns true when a dry-run override was requested in action parameters.
pub fn parameter_dry_run(parameters: &BTreeMap<String, String>) -> bool {
    param(parameters, &["dry_run", "dryRun"])
        .map(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes"
            )
        })
        .unwrap_or(false)
}

fn expansion_target(
    kind: &str,
    current: u64,
    parameters: &BTreeMap<String, String>,
    size_keys: &[&str],
    allow_unrounded: bool,
) -> Result<u64, AppError> {
    if let Some(value) = param(parameters, size_keys) {
        let target = parse_u64("size_bytes", value)?;
        if target <= current {
            return Err(AppError::InvalidArgument(format!(
                "{kind} target {target} must be greater than current size {current}"
            )));
        }
        if !allow_unrounded && target % MIB != 0 {
            return Err(AppError::InvalidArgument(format!(
                "{kind} target must be a multiple of 1 MiB"
            )));
        }
        return Ok(target);
    }
    let delta = if let Some(value) = param(parameters, &["increment_bytes", "incrementBytes"]) {
        let increment = parse_u64("increment_bytes", value)?;
        if increment == 0 {
            return Err(AppError::InvalidArgument(
                "increment_bytes must be positive".into(),
            ));
        }
        increment
    } else {
        let percent = match param(
            parameters,
            &["increment_percent", "incrementPercent", "percent"],
        ) {
            Some(value) => parse_percent("increment_percent", value)?,
            None => 20.0,
        };
        let raw = ((current as f64) * percent / 100.0).ceil();
        let raw = raw.clamp(1.0, u64::MAX as f64) as u64;
        if allow_unrounded {
            raw.max(1)
        } else {
            round_up_mib(raw).max(MIB)
        }
    };
    let target = current
        .checked_add(delta)
        .ok_or_else(|| AppError::InvalidArgument(format!("{kind} expansion overflows u64")))?;
    if !allow_unrounded && target % MIB != 0 {
        return Ok(round_up_mib(target));
    }
    Ok(target)
}

pub fn plan_expand_volume(
    current_size_bytes: u64,
    parameters: &BTreeMap<String, String>,
) -> Result<u64, AppError> {
    expansion_target(
        "volume",
        current_size_bytes,
        parameters,
        &[
            "size_bytes",
            "sizeBytes",
            "target_size_bytes",
            "targetSizeBytes",
        ],
        false,
    )
}

pub fn plan_expand_pool(
    current_capacity_bytes: u64,
    parameters: &BTreeMap<String, String>,
) -> Result<u64, AppError> {
    expansion_target(
        "pool",
        current_capacity_bytes,
        parameters,
        &[
            "size_bytes",
            "sizeBytes",
            "target_capacity_bytes",
            "targetCapacityBytes",
        ],
        true,
    )
}

pub fn plan_add_replica(
    current_replication_factor: u32,
    parameters: &BTreeMap<String, String>,
) -> Result<u32, AppError> {
    let increment = match param(parameters, &["increment", "count"]) {
        Some(value) => parse_u32("increment", value)?,
        None => 1,
    };
    if increment == 0 {
        return Err(AppError::InvalidArgument(
            "replica increment must be positive".into(),
        ));
    }
    let target = current_replication_factor
        .checked_add(increment)
        .ok_or_else(|| AppError::InvalidArgument("replication factor overflows u32".into()))?;
    if target > MAX_REPLICATION_FACTOR {
        return Err(AppError::FailedPrecondition(format!(
            "safety limit: target replication factor {target} exceeds platform maximum {MAX_REPLICATION_FACTOR}"
        )));
    }
    Ok(target)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ActionPlan {
    ExpandVolume { new_size_bytes: u64 },
    AddReplica { replication_factor: u32 },
    ExpandPool { new_capacity_bytes: u64 },
    Alert { message: String },
}

impl ActionPlan {
    pub fn action_type(&self) -> &'static str {
        match self {
            Self::ExpandVolume { .. } => "expandVolume",
            Self::AddReplica { .. } => "addReplica",
            Self::ExpandPool { .. } => "expandPool",
            Self::Alert { .. } => "alert",
        }
    }

    pub fn describe(&self, target: &ResourceSnapshot) -> (String, String, String) {
        match self {
            Self::ExpandVolume { new_size_bytes } => (
                format!("{}:{}", target.capacity_bytes, target.used_bytes),
                format!("{new_size_bytes}:{}", target.used_bytes),
                format!(
                    "expand volume {} from {} to {} bytes",
                    target.resource_id, target.capacity_bytes, new_size_bytes
                ),
            ),
            Self::AddReplica { replication_factor } => (
                format!(
                    "rf={};healthy={}",
                    target.replication_factor, target.healthy_replicas
                ),
                format!(
                    "rf={replication_factor};healthy={}",
                    target.healthy_replicas
                ),
                format!(
                    "increase replication factor of volume {} from {} to {}",
                    target.resource_id, target.replication_factor, replication_factor
                ),
            ),
            Self::ExpandPool { new_capacity_bytes } => (
                format!("{}:{}", target.capacity_bytes, target.used_bytes),
                format!("{new_capacity_bytes}:{}", target.used_bytes),
                format!(
                    "expand pool on node {} from {} to {} bytes",
                    target.resource_id, target.capacity_bytes, new_capacity_bytes
                ),
            ),
            Self::Alert { message } => (
                format!("{}:{}", target.capacity_bytes, target.used_bytes),
                String::new(),
                message.clone(),
            ),
        }
    }
}

pub fn build_plan(
    action_type: &str,
    parameters: &BTreeMap<String, String>,
    target: &ResourceSnapshot,
) -> Result<ActionPlan, AppError> {
    let kind = validate_action_spec(action_type, parameters)?;
    match kind {
        ActionType::ExpandVolume => {
            if target.resource_type != "volume" {
                return Err(AppError::InvalidArgument(format!(
                    "expandVolume requires a volume selector, got {}:{}",
                    target.resource_type, target.resource_id
                )));
            }
            Ok(ActionPlan::ExpandVolume {
                new_size_bytes: plan_expand_volume(target.capacity_bytes, parameters)?,
            })
        }
        ActionType::AddReplica => {
            if target.resource_type != "volume" {
                return Err(AppError::InvalidArgument(format!(
                    "addReplica requires a volume selector, got {}:{}",
                    target.resource_type, target.resource_id
                )));
            }
            Ok(ActionPlan::AddReplica {
                replication_factor: plan_add_replica(target.replication_factor, parameters)?,
            })
        }
        ActionType::ExpandPool => {
            if target.resource_type != "pool" && target.resource_type != "node" {
                return Err(AppError::InvalidArgument(format!(
                    "expandPool requires a pool/node selector, got {}:{}",
                    target.resource_type, target.resource_id
                )));
            }
            Ok(ActionPlan::ExpandPool {
                new_capacity_bytes: plan_expand_pool(target.capacity_bytes, parameters)?,
            })
        }
        ActionType::Alert => {
            let message = param(parameters, &["message", "summary"])
                .map(str::to_string)
                .unwrap_or_else(|| {
                    format!(
                        "autopilot alert for {} {}",
                        target.resource_type, target.resource_id
                    )
                });
            Ok(ActionPlan::Alert { message })
        }
    }
}

#[async_trait]
pub trait AutopilotActionExecutor: Send + Sync {
    async fn execute_expand_volume(
        &self,
        volume_id: &str,
        new_size_bytes: u64,
    ) -> Result<String, AppError>;
    async fn execute_add_replica(
        &self,
        volume_id: &str,
        replication_factor: u32,
    ) -> Result<String, AppError>;
    async fn execute_expand_pool(
        &self,
        node_id: &str,
        new_capacity_bytes: u64,
    ) -> Result<String, AppError>;
    async fn execute_alert(
        &self,
        rule_name: &str,
        target_type: &str,
        target_id: &str,
        message: &str,
    ) -> Result<String, AppError>;
    async fn lookup_resource(
        &self,
        _resource_type: &str,
        _resource_id: &str,
    ) -> Result<Option<ResourceSnapshot>, AppError> {
        Ok(None)
    }
}
