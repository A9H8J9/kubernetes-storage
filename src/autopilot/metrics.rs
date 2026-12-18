//! Autopilot metric vocabulary and pure metric computation helpers.
//!
//! The supported metrics are derived either from control-plane state
//! (`volume_*`, `pool_*`, `replica_health`, `replication_factor`) or from
//! node-agent pool statistics reported through `GetNodeMetrics`.

use std::collections::{BTreeMap, HashMap};

use crate::core::domain::{StorageNode, Volume};
use crate::core::error::AppError;
use crate::proto::ksp::{MetricData, MetricQuery};

pub const VOLUME_USED_PERCENT: &str = "volume_used_percent";
pub const VOLUME_USED_BYTES: &str = "volume_used_bytes";
pub const VOLUME_CAPACITY_BYTES: &str = "volume_capacity_bytes";
pub const POOL_USED_PERCENT: &str = "pool_used_percent";
pub const POOL_AVAILABLE_BYTES: &str = "pool_available_bytes";
pub const REPLICA_HEALTH: &str = "replica_health";
pub const REPLICATION_FACTOR: &str = "replication_factor";

pub const SUPPORTED_METRICS: &[&str] = &[
    VOLUME_USED_PERCENT,
    VOLUME_USED_BYTES,
    VOLUME_CAPACITY_BYTES,
    POOL_USED_PERCENT,
    POOL_AVAILABLE_BYTES,
    REPLICA_HEALTH,
    REPLICATION_FACTOR,
];

pub fn is_supported_metric(metric: &str) -> bool {
    SUPPORTED_METRICS.contains(&metric)
}

pub fn validate_metric(metric: &str) -> Result<(), AppError> {
    if is_supported_metric(metric) {
        Ok(())
    } else {
        Err(AppError::InvalidArgument(format!(
            "unsupported autopilot metric {metric:?}; supported metrics: {}",
            SUPPORTED_METRICS.join(", ")
        )))
    }
}

/// Borrowed snapshot of one resource used by the autopilot engine.
#[derive(Debug, Clone, PartialEq)]
pub struct ResourceSnapshot {
    pub resource_type: String,
    pub resource_id: String,
    pub name: String,
    pub metrics: BTreeMap<String, f64>,
    pub capacity_bytes: u64,
    pub used_bytes: u64,
    pub replication_factor: u32,
    pub healthy_replicas: u32,
}

impl ResourceSnapshot {
    pub fn metric(&self, name: &str) -> Option<f64> {
        self.metrics.get(name).copied()
    }
}

pub fn volume_used_bytes(volume: &Volume) -> u64 {
    let healthy: Vec<_> = volume
        .replicas
        .iter()
        .filter(|replica| replica.status.is_available())
        .collect();
    if healthy.is_empty() {
        return 0;
    }
    let total: u128 = healthy
        .iter()
        .map(|replica| replica.used_bytes as u128)
        .sum();
    (total / healthy.len() as u128) as u64
}

pub fn volume_metric_map(volume: &Volume) -> BTreeMap<String, f64> {
    let capacity = volume.spec.size_bytes;
    let used = volume_used_bytes(volume);
    let healthy = volume.healthy_replicas();
    let target = volume.spec.replication_factor.max(1);
    let used_percent = if capacity > 0 {
        (used as f64 * 100.0) / capacity as f64
    } else {
        0.0
    };
    let mut metrics = BTreeMap::new();
    metrics.insert(VOLUME_USED_PERCENT.to_string(), used_percent);
    metrics.insert(VOLUME_USED_BYTES.to_string(), used as f64);
    metrics.insert(VOLUME_CAPACITY_BYTES.to_string(), capacity as f64);
    metrics.insert(REPLICA_HEALTH.to_string(), healthy as f64 / target as f64);
    metrics.insert(
        REPLICATION_FACTOR.to_string(),
        volume.spec.replication_factor as f64,
    );
    metrics
}

pub fn pool_metric_map(node: &StorageNode) -> BTreeMap<String, f64> {
    let used_percent = if node.capacity_bytes > 0 {
        (node.used_bytes as f64 * 100.0) / node.capacity_bytes as f64
    } else {
        0.0
    };
    let mut metrics = BTreeMap::new();
    metrics.insert(POOL_USED_PERCENT.to_string(), used_percent);
    metrics.insert(
        POOL_AVAILABLE_BYTES.to_string(),
        node.available_bytes() as f64,
    );
    metrics
}

pub fn volume_snapshot(volume: &Volume) -> ResourceSnapshot {
    ResourceSnapshot {
        resource_type: "volume".to_string(),
        resource_id: volume.id.to_string(),
        name: volume.name.clone(),
        metrics: volume_metric_map(volume),
        capacity_bytes: volume.spec.size_bytes,
        used_bytes: volume_used_bytes(volume),
        replication_factor: volume.spec.replication_factor,
        healthy_replicas: volume.healthy_replicas() as u32,
    }
}

pub fn pool_snapshot(node: &StorageNode) -> ResourceSnapshot {
    ResourceSnapshot {
        resource_type: "pool".to_string(),
        resource_id: node.id.to_string(),
        name: node.id.to_string(),
        metrics: pool_metric_map(node),
        capacity_bytes: node.capacity_bytes,
        used_bytes: node.used_bytes,
        replication_factor: 0,
        healthy_replicas: 0,
    }
}

pub fn snapshots_from_state(
    volumes: impl IntoIterator<Item = Volume>,
    nodes: impl IntoIterator<Item = StorageNode>,
) -> Vec<ResourceSnapshot> {
    let mut snapshots = Vec::new();
    for volume in volumes {
        snapshots.push(volume_snapshot(&volume));
    }
    for node in nodes {
        snapshots.push(pool_snapshot(&node));
    }
    snapshots
}

fn data(
    metric: &str,
    resource_type: &str,
    resource_id: &str,
    node_name: &str,
    value: f64,
    timestamp_ms: i64,
    labels: &[(&str, &str)],
) -> MetricData {
    let mut label_map = HashMap::new();
    for (key, value) in labels {
        label_map.insert((*key).to_string(), (*value).to_string());
    }
    MetricData {
        metric: metric.to_string(),
        resource_type: resource_type.to_string(),
        resource_id: resource_id.to_string(),
        node_name: node_name.to_string(),
        value,
        timestamp_ms,
        labels: label_map,
    }
}

pub fn volume_metric_data(volume: &Volume, timestamp_ms: i64) -> Vec<MetricData> {
    let values = volume_metric_map(volume);
    let mut samples = Vec::new();
    for metric in [
        VOLUME_USED_PERCENT,
        VOLUME_USED_BYTES,
        VOLUME_CAPACITY_BYTES,
        REPLICA_HEALTH,
        REPLICATION_FACTOR,
    ] {
        if let Some(value) = values.get(metric) {
            samples.push(data(
                metric,
                "volume",
                volume.id.as_str(),
                "",
                *value,
                timestamp_ms,
                &[("volume_name", volume.name.as_str())],
            ));
        }
    }
    samples
}

pub fn pool_metric_data(node: &StorageNode, timestamp_ms: i64) -> Vec<MetricData> {
    let values = pool_metric_map(node);
    let mut samples = Vec::new();
    for metric in [POOL_USED_PERCENT, POOL_AVAILABLE_BYTES] {
        if let Some(value) = values.get(metric) {
            samples.push(data(
                metric,
                "pool",
                node.id.as_str(),
                node.id.as_str(),
                *value,
                timestamp_ms,
                &[],
            ));
        }
    }
    samples
}

/// Returns true when a metric point matches every non-empty field of a query.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MetricQueryFilter {
    pub metric: String,
    pub resource_type: String,
    pub resource_id: String,
    pub node_name: String,
}

impl MetricQueryFilter {
    pub fn from_proto(query: &MetricQuery) -> Self {
        Self {
            metric: query.metric.clone(),
            resource_type: query.resource_type.clone(),
            resource_id: query.resource_id.clone(),
            node_name: query.node_name.clone(),
        }
    }

    pub fn matches(&self, point: &MetricData) -> bool {
        let field_matches = |filter: &str, value: &str| filter.is_empty() || filter == value;
        field_matches(&self.metric, point.metric.as_str())
            && field_matches(&self.resource_type, point.resource_type.as_str())
            && field_matches(&self.resource_id, point.resource_id.as_str())
            && field_matches(&self.node_name, point.node_name.as_str())
    }
}

pub fn matches_query(point: &MetricData, query: &MetricQuery) -> bool {
    MetricQueryFilter::from_proto(query).matches(point)
}

/// Builds an agent pool metrics report from a `GetNodeMetricsResponse`.
pub fn node_metric_data(
    node_name: &str,
    response: &crate::proto::ksp::GetNodeMetricsResponse,
    timestamp_ms: i64,
) -> Vec<MetricData> {
    let mut samples = Vec::new();
    samples.push(data(
        POOL_USED_PERCENT,
        "pool",
        node_name,
        node_name,
        response.pool_used_percent,
        timestamp_ms,
        &[("source", "agent")],
    ));
    samples.push(data(
        POOL_AVAILABLE_BYTES,
        "pool",
        node_name,
        node_name,
        response.pool_free_bytes as f64,
        timestamp_ms,
        &[("source", "agent")],
    ));
    for volume in &response.volumes {
        samples.push(data(
            VOLUME_USED_PERCENT,
            "volume",
            &volume.volume_id,
            node_name,
            volume.used_percent,
            timestamp_ms,
            &[("source", "agent")],
        ));
        samples.push(data(
            VOLUME_USED_BYTES,
            "volume",
            &volume.volume_id,
            node_name,
            volume.used_bytes as f64,
            timestamp_ms,
            &[("source", "agent")],
        ));
        samples.push(data(
            VOLUME_CAPACITY_BYTES,
            "volume",
            &volume.volume_id,
            node_name,
            volume.size_bytes as f64,
            timestamp_ms,
            &[("source", "agent")],
        ));
    }
    samples
}
