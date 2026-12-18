//! `ksp status`: cluster and autopilot summary over gRPC.

use colored::Colorize;
use tabled::{Table, Tabled};

use crate::cli::format_bytes;
use crate::controlplane::api::ControlApi;
use crate::core::error::AppError;
use crate::proto::ksp::{
    ClusterStatusRequest, GetAutopilotHistoryRequest, GetAutopilotRulesRequest,
};

#[derive(Tabled)]
struct NodeRow {
    node: String,
    status: String,
    capacity: String,
    used: String,
    free: String,
    devices: u32,
}

pub async fn render_status(control: &dyn ControlApi, json: bool) -> Result<String, AppError> {
    let status = control.rpc_cluster_status(ClusterStatusRequest {}).await?;
    let rules = control
        .rpc_get_autopilot_rules(GetAutopilotRulesRequest {})
        .await
        .map(|response| response.rules)
        .unwrap_or_default();
    let history = control
        .rpc_get_autopilot_history(GetAutopilotHistoryRequest {
            limit: 250,
            rule_name: String::new(),
        })
        .await
        .map(|response| response.actions)
        .unwrap_or_default();
    let pending = history
        .iter()
        .filter(|action| action.status == "PendingApproval")
        .count();

    if json {
        let nodes: Vec<serde_json::Value> = status
            .nodes
            .iter()
            .map(|node| {
                serde_json::json!({
                    "name": node.name,
                    "address": node.address,
                    "status": node.status,
                    "capacity_bytes": node.capacity_bytes,
                    "used_bytes": node.used_bytes,
                    "free_bytes": node.capacity_bytes.saturating_sub(node.used_bytes),
                    "device_count": node.device_count,
                    "host": node.host,
                    "rack": node.rack,
                    "availability_zone": node.availability_zone,
                })
            })
            .collect();
        return serde_json::to_string_pretty(&serde_json::json!({
            "cluster": {
                "nodes": nodes,
                "total_capacity_bytes": status.total_capacity_bytes,
                "used_capacity_bytes": status.used_capacity_bytes,
                "available_capacity_bytes": status.total_capacity_bytes.saturating_sub(status.used_capacity_bytes),
                "volume_count": status.volume_count,
                "next_epoch": status.next_epoch,
            },
            "autopilot": {
                "rules": rules.len(),
                "history_count": history.len(),
                "pending_approvals": pending,
            }
        }))
        .map_err(|error| AppError::Internal(format!("cannot serialize status: {error}")));
    }

    let mut output = String::new();
    let ready = status
        .nodes
        .iter()
        .filter(|node| node.status.eq_ignore_ascii_case("Ready"))
        .count();
    output.push_str(&format!("{}\n", "Kubernetes Storage Platform".bold()));
    output.push_str(&format!(
        "nodes: {} ({} ready), volumes: {}, capacity: {} used / {} total\n",
        status.nodes.len(),
        ready,
        status.volume_count,
        format_bytes(status.used_capacity_bytes),
        format_bytes(status.total_capacity_bytes),
    ));
    output.push_str(&format!(
        "autopilot: {} rule(s), {} history entr(ies), {} pending approval(s)\n\n",
        rules.len(),
        history.len(),
        pending
    ));

    let rows: Vec<NodeRow> = status
        .nodes
        .iter()
        .map(|node| NodeRow {
            node: node.name.clone(),
            status: node.status.clone(),
            capacity: format_bytes(node.capacity_bytes),
            used: format_bytes(node.used_bytes),
            free: format_bytes(node.capacity_bytes.saturating_sub(node.used_bytes)),
            devices: node.device_count,
        })
        .collect();
    if rows.is_empty() {
        output.push_str("(no nodes registered)\n");
    } else {
        output.push_str(&Table::new(rows).to_string());
        output.push('\n');
    }

    if let Some(last) = history.first() {
        let target = format!("{}:{}", last.target_type, last.target_id);
        let timestamp = format_timestamp_safe(last.timestamp_ms);
        output.push_str(&format!(
            "\nlast autopilot action: {} {} {} -> {} ({})\n",
            last.rule_name, last.action_type, target, last.status, timestamp,
        ));
        let status_colored = match last.status.as_str() {
            "Success" => last.status.green(),
            "Failed" => last.status.red(),
            _ => last.status.yellow(),
        };
        output.push_str(&format!("status: {status_colored}\n"));
    }
    Ok(output)
}

fn format_timestamp_safe(timestamp_ms: i64) -> String {
    if timestamp_ms <= 0 {
        "-".to_string()
    } else {
        timestamp_ms.to_string()
    }
}
