//! `ksp autopilot`: rules, audit history and manual action execution.

use std::collections::BTreeMap;

use colored::Colorize;
use tabled::{Table, Tabled};

use crate::controlplane::api::ControlApi;
use crate::core::error::AppError;
use crate::core::health::now_ms;
use crate::proto::ksp::{
    ExecuteAutopilotActionRequest, GetAutopilotHistoryRequest, GetAutopilotRulesRequest,
};

#[derive(Tabled)]
struct RuleRow {
    name: String,
    selector: String,
    conditions: String,
    actions: String,
    cooldown: u64,
    enabled: bool,
    dry_run: bool,
    approval: bool,
}

#[derive(Tabled)]
struct ActionRow {
    timestamp_ms: i64,
    rule: String,
    action: String,
    target: String,
    status: String,
    dry_run: bool,
    message: String,
}

/// Shows rules and recent history. Equivalent to `ksp autopilot` with no
/// subcommand.
pub async fn render_overview(
    control: &dyn ControlApi,
    limit: u32,
    json: bool,
) -> Result<String, AppError> {
    let rules = control
        .rpc_get_autopilot_rules(GetAutopilotRulesRequest {})
        .await?
        .rules;
    let history = control
        .rpc_get_autopilot_history(GetAutopilotHistoryRequest {
            limit,
            rule_name: String::new(),
        })
        .await?
        .actions;
    if json {
        return serde_json::to_string_pretty(&serde_json::json!({
            "rules": rules.iter().map(rule_to_json).collect::<Vec<_>>(),
            "history": history.iter().map(action_to_json).collect::<Vec<_>>(),
        }))
        .map_err(|error| AppError::Internal(format!("cannot serialize autopilot: {error}")));
    }
    let mut output = String::new();
    output.push_str(&format!("{}\n", "Autopilot rules".bold()));
    output.push_str(&render_rule_table(&rules));
    output.push_str(&format!("\n{}\n", "Autopilot history".bold()));
    output.push_str(&render_action_table(&history));
    Ok(output)
}

pub async fn render_rules(control: &dyn ControlApi, json: bool) -> Result<String, AppError> {
    let rules = control
        .rpc_get_autopilot_rules(GetAutopilotRulesRequest {})
        .await?
        .rules;
    if json {
        return serde_json::to_string_pretty(&serde_json::json!({
            "rules": rules.iter().map(rule_to_json).collect::<Vec<_>>(),
        }))
        .map_err(|error| AppError::Internal(format!("cannot serialize rules: {error}")));
    }
    Ok(render_rule_table(&rules))
}

pub async fn render_history(
    control: &dyn ControlApi,
    limit: u32,
    rule_name: Option<&str>,
    json: bool,
) -> Result<String, AppError> {
    let response = control
        .rpc_get_autopilot_history(GetAutopilotHistoryRequest {
            limit,
            rule_name: rule_name.unwrap_or("").to_string(),
        })
        .await?;
    if json {
        return serde_json::to_string_pretty(&serde_json::json!({
            "actions": response.actions.iter().map(action_to_json).collect::<Vec<_>>(),
        }))
        .map_err(|error| AppError::Internal(format!("cannot serialize history: {error}")));
    }
    Ok(render_action_table(&response.actions))
}

#[derive(Debug, Clone)]
pub struct ExecuteOptions {
    pub action_id: Option<String>,
    pub action_type: String,
    pub target_type: String,
    pub target_id: String,
    pub rule_name: Option<String>,
    pub parameters: BTreeMap<String, String>,
    pub dry_run: bool,
    pub approval_required: bool,
    pub approved: bool,
    pub json: bool,
}

pub async fn execute_action(
    control: &dyn ControlApi,
    options: &ExecuteOptions,
) -> Result<String, AppError> {
    let response = control
        .rpc_execute_autopilot_action(ExecuteAutopilotActionRequest {
            action_id: options.action_id.clone().unwrap_or_default(),
            rule_name: options.rule_name.clone().unwrap_or_default(),
            action_type: options.action_type.clone(),
            target_type: options.target_type.clone(),
            target_id: options.target_id.clone(),
            parameters: options.parameters.clone().into_iter().collect(),
            dry_run: options.dry_run,
            approval_required: options.approval_required,
            approved: options.approved,
        })
        .await?;
    if options.json {
        return serde_json::to_string_pretty(&serde_json::json!({
            "executed": response.executed,
            "dry_run": response.dry_run,
            "status": response.status,
            "message": response.message,
            "error": response.error,
            "action": response.action.as_ref().map(action_to_json),
        }))
        .map_err(|error| AppError::Internal(format!("cannot serialize action: {error}")));
    }
    let colored_status = match response.status.as_str() {
        "Success" => response.status.green(),
        "Failed" => response.status.red(),
        "DryRun" => response.status.cyan(),
        _ => response.status.yellow(),
    };
    let mut output = format!(
        "status: {colored_status}\nexecuted: {}\ndry-run: {}\n",
        response.executed, response.dry_run
    );
    if !response.message.is_empty() {
        output.push_str(&format!("message: {}\n", response.message));
    }
    if !response.error.is_empty() {
        output.push_str(&format!("error: {}\n", response.error));
    }
    if let Some(action) = &response.action {
        output.push_str(&format!(
            "action: {} on {}:{} (previous {}, new {})\n",
            action.action_type,
            action.target_type,
            action.target_id,
            action.previous_state,
            action.new_state
        ));
    }
    Ok(output)
}

fn render_rule_table(rules: &[crate::proto::ksp::AutopilotRule]) -> String {
    if rules.is_empty() {
        return "(no autopilot rules configured)\n".to_string();
    }
    let rows: Vec<RuleRow> = rules
        .iter()
        .map(|rule| RuleRow {
            name: rule.name.clone(),
            selector: rule.selector.clone(),
            conditions: rule
                .conditions
                .iter()
                .map(|condition| {
                    format!(
                        "{} {} {}",
                        condition.metric, condition.operator, condition.threshold
                    )
                })
                .collect::<Vec<_>>()
                .join(", "),
            actions: rule
                .actions
                .iter()
                .map(|action| action.action_type.clone())
                .collect::<Vec<_>>()
                .join(", "),
            cooldown: rule.cooldown_seconds,
            enabled: rule.enabled,
            dry_run: rule.dry_run,
            approval: rule.approval_required,
        })
        .collect();
    format!("{}\n", Table::new(rows))
}

fn render_action_table(actions: &[crate::proto::ksp::AutopilotAction]) -> String {
    if actions.is_empty() {
        return "(no autopilot actions recorded)\n".to_string();
    }
    let rows: Vec<ActionRow> = actions
        .iter()
        .map(|action| ActionRow {
            timestamp_ms: if action.timestamp_ms == 0 {
                now_ms()
            } else {
                action.timestamp_ms
            },
            rule: action.rule_name.clone(),
            action: action.action_type.clone(),
            target: format!("{}:{}", action.target_type, action.target_id),
            status: action.status.clone(),
            dry_run: action.dry_run,
            message: action.message.clone(),
        })
        .collect();
    format!("{}\n", Table::new(rows))
}

fn rule_to_json(rule: &crate::proto::ksp::AutopilotRule) -> serde_json::Value {
    serde_json::json!({
        "name": rule.name,
        "namespace": rule.namespace,
        "selector": rule.selector,
        "conditions": rule.conditions.iter().map(|condition| serde_json::json!({
            "metric": condition.metric,
            "operator": condition.operator,
            "threshold": condition.threshold,
        })).collect::<Vec<_>>(),
        "actions": rule.actions.iter().map(|action| serde_json::json!({
            "type": action.action_type,
            "parameters": action.parameters,
        })).collect::<Vec<_>>(),
        "cooldown_seconds": rule.cooldown_seconds,
        "enabled": rule.enabled,
        "dry_run": rule.dry_run,
        "approval_required": rule.approval_required,
    })
}

fn action_to_json(action: &crate::proto::ksp::AutopilotAction) -> serde_json::Value {
    crate::autopilot::audit::action_to_json(action)
}
