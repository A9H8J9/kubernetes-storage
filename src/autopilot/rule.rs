//! Autopilot rule model, selectors, conditions and CRD/proto conversions.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::autopilot::actions::validate_action_spec;
use crate::autopilot::metrics::{ResourceSnapshot, validate_metric};
use crate::core::error::AppError;

pub use crate::proto::ksp::AutopilotRule as ProtoAutopilotRule;

fn default_selector() -> String {
    "*".to_string()
}

pub fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RuleCondition {
    pub metric: String,
    pub operator: String,
    pub threshold: f64,
}

impl RuleCondition {
    pub fn operator(&self) -> Result<ConditionOperator, AppError> {
        ConditionOperator::parse(&self.operator)
    }

    pub fn evaluate(&self, value: f64) -> Result<bool, AppError> {
        Ok(self.operator()?.evaluate(value, self.threshold))
    }

    pub fn validate(&self) -> Result<(), AppError> {
        validate_metric(&self.metric)?;
        self.operator().map_err(|error| {
            AppError::InvalidArgument(format!(
                "condition for metric {} has invalid operator: {error}",
                self.metric
            ))
        })?;
        if !self.threshold.is_finite() {
            return Err(AppError::InvalidArgument(format!(
                "condition for metric {} has a non-finite threshold",
                self.metric
            )));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RuleActionSpec {
    #[serde(rename = "type", alias = "actionType", alias = "action_type")]
    pub action_type: String,
    #[serde(default)]
    pub parameters: BTreeMap<String, String>,
}

impl RuleActionSpec {
    pub fn validate(&self) -> Result<(), AppError> {
        validate_action_spec(&self.action_type, &self.parameters).map(|_| ())
    }
}

/// CRD `spec` for an `AutopilotRule`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AutopilotRuleSpec {
    #[serde(default = "default_selector")]
    pub selector: String,
    #[serde(default)]
    pub conditions: Vec<RuleCondition>,
    #[serde(default)]
    pub actions: Vec<RuleActionSpec>,
    #[serde(default, alias = "cooldown_seconds", alias = "cooldown")]
    pub cooldown_seconds: u64,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default, alias = "dry_run")]
    pub dry_run: bool,
    #[serde(default, alias = "approval_required")]
    pub approval_required: bool,
}

impl Default for AutopilotRuleSpec {
    fn default() -> Self {
        Self {
            selector: default_selector(),
            conditions: Vec::new(),
            actions: Vec::new(),
            cooldown_seconds: 0,
            enabled: true,
            dry_run: false,
            approval_required: false,
        }
    }
}

impl AutopilotRuleSpec {
    pub fn from_data(data: &serde_json::Value) -> Result<Self, String> {
        let spec = data
            .get("spec")
            .cloned()
            .ok_or_else(|| "AutopilotRule has no spec".to_string())?;
        let parsed: Self = serde_json::from_value(spec)
            .map_err(|error| format!("invalid AutopilotRule spec: {error}"))?;
        parsed
            .validate()
            .map_err(|error| format!("invalid AutopilotRule spec: {error}"))?;
        Ok(parsed)
    }

    pub fn validate(&self) -> Result<(), AppError> {
        parse_selector(&self.selector)?;
        if self.conditions.is_empty() {
            return Err(AppError::InvalidArgument(
                "autopilot rule requires at least one condition".into(),
            ));
        }
        for condition in &self.conditions {
            condition.validate()?;
        }
        if self.actions.is_empty() {
            return Err(AppError::InvalidArgument(
                "autopilot rule requires at least one action".into(),
            ));
        }
        for action in &self.actions {
            action.validate()?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct AutopilotRule {
    pub name: String,
    pub namespace: String,
    pub spec: AutopilotRuleSpec,
}

impl AutopilotRule {
    pub fn new(
        name: impl Into<String>,
        namespace: impl Into<String>,
        spec: AutopilotRuleSpec,
    ) -> Result<Self, AppError> {
        let name = name.into();
        if name.is_empty() || name.len() > 253 {
            return Err(AppError::InvalidArgument(
                "autopilot rule name must be 1..253 characters".into(),
            ));
        }
        spec.validate()?;
        Ok(Self {
            name,
            namespace: namespace.into(),
            spec,
        })
    }

    pub fn from_crd(
        name: &str,
        namespace: &str,
        data: &serde_json::Value,
    ) -> Result<Self, AppError> {
        let spec = AutopilotRuleSpec::from_data(data).map_err(AppError::InvalidArgument)?;
        Self::new(name, namespace, spec)
    }

    pub fn to_proto(&self) -> ProtoAutopilotRule {
        ProtoAutopilotRule {
            name: self.name.clone(),
            namespace: self.namespace.clone(),
            selector: self.spec.selector.clone(),
            conditions: self
                .spec
                .conditions
                .iter()
                .map(|condition| crate::proto::ksp::AutopilotCondition {
                    metric: condition.metric.clone(),
                    operator: condition.operator.clone(),
                    threshold: condition.threshold,
                })
                .collect(),
            actions: self
                .spec
                .actions
                .iter()
                .map(|action| crate::proto::ksp::AutopilotAction {
                    action_id: String::new(),
                    rule_name: self.name.clone(),
                    action_type: action.action_type.clone(),
                    target_type: String::new(),
                    target_id: String::new(),
                    status: "Configured".to_string(),
                    dry_run: self.spec.dry_run,
                    approval_required: self.spec.approval_required,
                    message: String::new(),
                    parameters: action.parameters.clone().into_iter().collect(),
                    timestamp_ms: 0,
                    error: String::new(),
                    previous_state: String::new(),
                    new_state: String::new(),
                })
                .collect(),
            cooldown_seconds: self.spec.cooldown_seconds,
            enabled: self.spec.enabled,
            dry_run: self.spec.dry_run,
            approval_required: self.spec.approval_required,
        }
    }

    pub fn from_proto(rule: ProtoAutopilotRule) -> Result<Self, AppError> {
        let name = rule.name.clone();
        let namespace = rule.namespace.clone();
        let conditions = rule
            .conditions
            .into_iter()
            .map(|condition| RuleCondition {
                metric: condition.metric,
                operator: condition.operator,
                threshold: condition.threshold,
            })
            .collect();
        let actions = rule
            .actions
            .into_iter()
            .map(|action| RuleActionSpec {
                action_type: action.action_type,
                parameters: action.parameters.into_iter().collect(),
            })
            .collect();
        let spec = AutopilotRuleSpec {
            selector: if rule.selector.is_empty() {
                "*".to_string()
            } else {
                rule.selector
            },
            conditions,
            actions,
            cooldown_seconds: rule.cooldown_seconds,
            enabled: rule.enabled,
            dry_run: rule.dry_run,
            approval_required: rule.approval_required,
        };
        Self::new(name, namespace, spec)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConditionOperator {
    GreaterThan,
    GreaterThanOrEqual,
    LessThan,
    LessThanOrEqual,
    Equal,
    NotEqual,
}

impl ConditionOperator {
    pub fn parse(value: &str) -> Result<Self, AppError> {
        let normalized: String = value
            .chars()
            .filter(|character| !matches!(character, '_' | '-' | ' '))
            .flat_map(char::to_lowercase)
            .collect();
        match normalized.as_str() {
            ">" | "gt" | "greaterthan" => Ok(Self::GreaterThan),
            ">=" | "gte" | "ge" | "greaterthanorequal" | "greaterthanorequalto" => {
                Ok(Self::GreaterThanOrEqual)
            }
            "<" | "lt" | "lessthan" => Ok(Self::LessThan),
            "<=" | "lte" | "le" | "lessthanorequal" | "lessthanorequalto" => {
                Ok(Self::LessThanOrEqual)
            }
            "=" | "==" | "eq" | "equal" | "equals" => Ok(Self::Equal),
            "!=" | "ne" | "notequal" | "notequals" => Ok(Self::NotEqual),
            _ => Err(AppError::InvalidArgument(format!(
                "unsupported condition operator {value:?}"
            ))),
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::GreaterThan => ">",
            Self::GreaterThanOrEqual => ">=",
            Self::LessThan => "<",
            Self::LessThanOrEqual => "<=",
            Self::Equal => "==",
            Self::NotEqual => "!=",
        }
    }

    pub fn evaluate(&self, actual: f64, threshold: f64) -> bool {
        if actual.is_nan() || threshold.is_nan() {
            return false;
        }
        match self {
            Self::GreaterThan => actual > threshold,
            Self::GreaterThanOrEqual => actual >= threshold,
            Self::LessThan => actual < threshold,
            Self::LessThanOrEqual => actual <= threshold,
            Self::Equal => (actual - threshold).abs() <= f64::EPSILON,
            Self::NotEqual => (actual - threshold).abs() > f64::EPSILON,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SelectorKind {
    Any,
    Volume,
    Pool,
    Node,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SelectorTarget {
    Any,
    Named(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Selector {
    pub kind: SelectorKind,
    pub target: SelectorTarget,
}

pub fn parse_selector(value: &str) -> Result<Selector, AppError> {
    let trimmed = value.trim();
    if trimmed.is_empty() || trimmed == "*" {
        return Ok(Selector {
            kind: SelectorKind::Any,
            target: SelectorTarget::Any,
        });
    }
    let Some((kind, target)) = trimmed.split_once(':') else {
        return Err(AppError::InvalidArgument(format!(
            "invalid selector {value:?}; expected *, volume:*, volume:<name|id>, pool:<node>, or node:<name>"
        )));
    };
    let kind = match kind.trim().to_ascii_lowercase().as_str() {
        "volume" | "volumes" => SelectorKind::Volume,
        "pool" | "pools" => SelectorKind::Pool,
        "node" | "nodes" => SelectorKind::Node,
        other => {
            return Err(AppError::InvalidArgument(format!(
                "unsupported selector kind {other:?}"
            )));
        }
    };
    let target = target.trim();
    if target.is_empty() {
        return Err(AppError::InvalidArgument(format!(
            "selector {value:?} is missing a target"
        )));
    }
    let target = if target == "*" {
        SelectorTarget::Any
    } else {
        SelectorTarget::Named(target.to_string())
    };
    Ok(Selector { kind, target })
}

impl Selector {
    pub fn matches(&self, snapshot: &ResourceSnapshot) -> bool {
        let type_matches = match self.kind {
            SelectorKind::Any => true,
            SelectorKind::Volume => snapshot.resource_type == "volume",
            SelectorKind::Pool | SelectorKind::Node => {
                snapshot.resource_type == "pool" || snapshot.resource_type == "node"
            }
        };
        if !type_matches {
            return false;
        }
        match &self.target {
            SelectorTarget::Any => true,
            SelectorTarget::Named(name) => name == &snapshot.resource_id || name == &snapshot.name,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proto_round_trip_preserves_rule() {
        let spec = AutopilotRuleSpec {
            selector: "volume:*".into(),
            conditions: vec![RuleCondition {
                metric: "volume_used_percent".into(),
                operator: "GreaterThan".into(),
                threshold: 80.0,
            }],
            actions: vec![RuleActionSpec {
                action_type: "expandVolume".into(),
                parameters: BTreeMap::from([("increment_percent".into(), "20".into())]),
            }],
            cooldown_seconds: 300,
            enabled: true,
            dry_run: false,
            approval_required: true,
        };
        let rule = AutopilotRule::new("auto-expand", "default", spec).unwrap();
        let round_trip = AutopilotRule::from_proto(rule.to_proto()).unwrap();
        assert_eq!(round_trip, rule);
    }
}
