//! `ksp metrics`: metric query and node metric visibility over gRPC.

use colored::Colorize;
use tabled::{Table, Tabled};

use crate::cli::format_bytes;
use crate::controlplane::api::ControlApi;
use crate::core::error::AppError;
use crate::proto::ksp::{GetMetricsRequest, GetNodeMetricsRequest, MetricQuery};

#[derive(Debug, Clone, Default)]
pub struct MetricsOptions {
    pub metric: Option<String>,
    pub resource_type: Option<String>,
    pub resource_id: Option<String>,
    pub node_name: Option<String>,
    pub node_metrics: Option<String>,
    pub json: bool,
}

#[derive(Tabled)]
struct MetricRow {
    metric: String,
    resource_type: String,
    resource_id: String,
    node_name: String,
    value: String,
}

#[derive(Tabled)]
struct NodeVolumeRow {
    volume: String,
    size: String,
    allocated: String,
    used_percent: String,
    epoch: u64,
}

pub async fn render_metrics(
    control: &dyn ControlApi,
    options: &MetricsOptions,
) -> Result<String, AppError> {
    if let Some(node_name) = &options.node_metrics {
        let response = control
            .rpc_get_node_metrics(GetNodeMetricsRequest {
                node_name: node_name.clone(),
            })
            .await?;
        if options.json {
            let volumes: Vec<serde_json::Value> = response
                .volumes
                .iter()
                .map(|volume| {
                    serde_json::json!({
                        "volume_id": volume.volume_id,
                        "size_bytes": volume.size_bytes,
                        "allocated_bytes": volume.allocated_bytes,
                        "used_bytes": volume.used_bytes,
                        "used_percent": volume.used_percent,
                        "epoch": volume.epoch,
                    })
                })
                .collect();
            return serde_json::to_string_pretty(&serde_json::json!({
                "node_name": response.node_name,
                "collected_at_ms": response.collected_at_ms,
                "pool": {
                    "capacity_bytes": response.pool_capacity_bytes,
                    "used_bytes": response.pool_used_bytes,
                    "free_bytes": response.pool_free_bytes,
                    "used_percent": response.pool_used_percent,
                },
                "volumes": volumes,
                "error": response.error,
            }))
            .map_err(|error| {
                AppError::Internal(format!("cannot serialize node metrics: {error}"))
            });
        }
        let mut output = String::new();
        output.push_str(&format!("{} {}\n", "Node".bold(), response.node_name));
        output.push_str(&format!(
            "pool: {} used / {} total ({} free, {:.2}% used)\n\n",
            format_bytes(response.pool_used_bytes),
            format_bytes(response.pool_capacity_bytes),
            format_bytes(response.pool_free_bytes),
            response.pool_used_percent,
        ));
        let rows: Vec<NodeVolumeRow> = response
            .volumes
            .iter()
            .map(|volume| NodeVolumeRow {
                volume: volume.volume_id.clone(),
                size: format_bytes(volume.size_bytes),
                allocated: format_bytes(volume.allocated_bytes),
                used_percent: format!("{:.2}%", volume.used_percent),
                epoch: volume.epoch,
            })
            .collect();
        if rows.is_empty() {
            output.push_str("(no volumes on node)\n");
        } else {
            output.push_str(&Table::new(rows).to_string());
            output.push('\n');
        }
        return Ok(output);
    }

    let query = MetricQuery {
        metric: options.metric.clone().unwrap_or_default(),
        resource_type: options.resource_type.clone().unwrap_or_default(),
        resource_id: options.resource_id.clone().unwrap_or_default(),
        node_name: options.node_name.clone().unwrap_or_default(),
    };
    let response = control
        .rpc_get_metrics(GetMetricsRequest { query: Some(query) })
        .await?;
    if options.json {
        let metrics: Vec<serde_json::Value> = response
            .metrics
            .iter()
            .map(|point| {
                serde_json::json!({
                    "metric": point.metric,
                    "resource_type": point.resource_type,
                    "resource_id": point.resource_id,
                    "node_name": point.node_name,
                    "value": point.value,
                    "timestamp_ms": point.timestamp_ms,
                    "labels": point.labels,
                })
            })
            .collect();
        return serde_json::to_string_pretty(&serde_json::json!({
            "collected_at_ms": response.collected_at_ms,
            "metrics": metrics,
        }))
        .map_err(|error| AppError::Internal(format!("cannot serialize metrics: {error}")));
    }
    if response.metrics.is_empty() {
        return Ok("(no metrics matched)\n".to_string());
    }
    let rows: Vec<MetricRow> = response
        .metrics
        .iter()
        .map(|point| MetricRow {
            metric: point.metric.clone(),
            resource_type: point.resource_type.clone(),
            resource_id: point.resource_id.clone(),
            node_name: if point.node_name.is_empty() {
                "-".to_string()
            } else {
                point.node_name.clone()
            },
            value: format_metric_value(point.value),
        })
        .collect();
    Ok(format!("{}\n", Table::new(rows)))
}

fn format_metric_value(value: f64) -> String {
    if value.fract() == 0.0 && value.abs() < 1e15 {
        format!("{value:.0}")
    } else {
        format!("{value:.4}")
    }
}
