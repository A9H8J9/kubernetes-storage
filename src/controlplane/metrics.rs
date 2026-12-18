//! In-memory control-plane metric collection and storage.

use std::collections::BTreeMap;
use std::sync::RwLock;
use std::sync::atomic::{AtomicI64, Ordering};

use crate::autopilot::metrics::{
    MetricQueryFilter, POOL_USED_PERCENT, matches_query, node_metric_data, pool_metric_data,
    volume_metric_data,
};
use crate::controlplane::state::ClusterState;
use crate::core::domain::NodeStatus;
use crate::core::health::now_ms;
use crate::observability::Metrics;
use crate::observability::http::names;
use crate::proto::ksp::{GetNodeMetricsResponse, MetricData, MetricQuery};

#[derive(Debug, Default)]
pub struct MetricStore {
    entries: RwLock<BTreeMap<String, MetricData>>,
    collected_at_ms: AtomicI64,
}

impl MetricStore {
    pub fn new() -> Self {
        Self::default()
    }

    fn key(point: &MetricData) -> String {
        format!(
            "{}|{}|{}|{}",
            point.metric, point.resource_type, point.resource_id, point.node_name
        )
    }

    /// Replaces the store contents with a fresh cluster collection.
    pub fn replace(&self, samples: Vec<MetricData>, collected_at_ms: i64) {
        if let Ok(mut entries) = self.entries.write() {
            entries.clear();
            for point in samples {
                entries.insert(Self::key(&point), point);
            }
        }
        self.collected_at_ms
            .store(collected_at_ms, Ordering::SeqCst);
    }

    /// Inserts or updates samples without dropping unrelated stored metrics.
    pub fn upsert(&self, samples: Vec<MetricData>, collected_at_ms: i64) {
        if let Ok(mut entries) = self.entries.write() {
            for point in samples {
                entries.insert(Self::key(&point), point);
            }
        }
        self.collected_at_ms
            .store(collected_at_ms, Ordering::SeqCst);
    }

    pub fn query(&self, query: &MetricQuery) -> Vec<MetricData> {
        let filter = MetricQueryFilter::from_proto(query);
        let Ok(entries) = self.entries.read() else {
            return Vec::new();
        };
        let mut points: Vec<MetricData> = entries
            .values()
            .filter(|point| matches_query(point, query) && filter.matches(point))
            .cloned()
            .collect();
        points.sort_by(|left, right| {
            (
                left.metric.as_str(),
                left.resource_type.as_str(),
                left.resource_id.as_str(),
                left.node_name.as_str(),
            )
                .cmp(&(
                    right.metric.as_str(),
                    right.resource_type.as_str(),
                    right.resource_id.as_str(),
                    right.node_name.as_str(),
                ))
        });
        points
    }

    pub fn all(&self) -> Vec<MetricData> {
        self.query(&MetricQuery::default())
    }

    pub fn len(&self) -> usize {
        self.entries
            .read()
            .map(|entries| entries.len())
            .unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn collected_at_ms(&self) -> i64 {
        self.collected_at_ms.load(Ordering::SeqCst)
    }

    pub fn clear(&self) {
        if let Ok(mut entries) = self.entries.write() {
            entries.clear();
        }
        self.collected_at_ms.store(0, Ordering::SeqCst);
    }
}

/// Builds point-in-time metric samples from durable control-plane state.
pub fn collect_state_samples(state: &ClusterState, timestamp_ms: i64) -> Vec<MetricData> {
    let mut samples = Vec::new();
    for volume in state.volumes.values() {
        samples.extend(volume_metric_data(volume, timestamp_ms));
    }
    for node in state.nodes.values() {
        samples.extend(pool_metric_data(node, timestamp_ms));
    }
    samples
}

pub fn collect_metrics(state: &ClusterState) -> (Vec<MetricData>, i64) {
    let timestamp_ms = now_ms();
    (collect_state_samples(state, timestamp_ms), timestamp_ms)
}

pub fn node_response_samples(
    node_name: &str,
    response: &GetNodeMetricsResponse,
    timestamp_ms: i64,
) -> Vec<MetricData> {
    node_metric_data(node_name, response, timestamp_ms)
}

/// Updates Prometheus gauges used by `/metrics` from durable state.
pub fn sync_state_metrics(metrics: &Metrics, state: &ClusterState) {
    let now = now_ms();
    for node in state.nodes.values() {
        let node_label = node.id.as_str();
        metrics.gauge_set(
            names::NODE_HEALTHY,
            &[("node", node_label)],
            if node.status == NodeStatus::Ready {
                1.0
            } else {
                0.0
            },
        );
        metrics.gauge_set(
            names::NODE_LAST_HEARTBEAT_SECONDS,
            &[("node", node_label)],
            now.saturating_sub(node.last_heartbeat_ms).max(0) as f64 / 1000.0,
        );
        metrics.gauge_set(
            names::POOL_CAPACITY_BYTES,
            &[("node", node_label)],
            node.capacity_bytes as f64,
        );
        metrics.gauge_set(
            names::POOL_USED_BYTES,
            &[("node", node_label)],
            node.used_bytes as f64,
        );
        metrics.gauge_set(
            names::POOL_FREE_BYTES,
            &[("node", node_label)],
            node.available_bytes() as f64,
        );
        metrics.gauge_set(
            names::POOL_AVAILABLE_BYTES,
            &[("node", node_label)],
            node.available_bytes() as f64,
        );
        let used_percent = if node.capacity_bytes > 0 {
            node.used_bytes as f64 * 100.0 / node.capacity_bytes as f64
        } else {
            0.0
        };
        metrics.gauge_set(
            names::POOL_USED_PERCENT,
            &[("node", node_label)],
            used_percent,
        );
    }
    metrics.gauge_set(names::VOLUMES_TOTAL, &[], state.volumes.len() as f64);
    for volume in state.volumes.values() {
        let volume_label = volume.id.as_str();
        let healthy = volume.healthy_replicas();
        let target = volume.spec.replication_factor.max(1);
        metrics.gauge_set(
            names::VOLUME_HEALTHY_REPLICAS,
            &[("volume", volume_label)],
            healthy as f64,
        );
        metrics.gauge_set(
            names::VOLUME_REPLICATION_FACTOR,
            &[("volume", volume_label)],
            volume.spec.replication_factor as f64,
        );
        metrics.gauge_set(
            names::VOLUME_CAPACITY_BYTES,
            &[("volume", volume_label)],
            volume.spec.size_bytes as f64,
        );
        let used = crate::autopilot::metrics::volume_used_bytes(volume);
        metrics.gauge_set(
            names::VOLUME_USED_BYTES,
            &[("volume", volume_label)],
            used as f64,
        );
        let used_percent = if volume.spec.size_bytes > 0 {
            used as f64 * 100.0 / volume.spec.size_bytes as f64
        } else {
            0.0
        };
        metrics.gauge_set(
            names::VOLUME_USED_PERCENT,
            &[("volume", volume_label)],
            used_percent,
        );
        metrics.gauge_set(
            names::REPLICA_HEALTH,
            &[("volume", volume_label)],
            healthy as f64 / target as f64,
        );
    }
    let _ = POOL_USED_PERCENT;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::domain::{AccessMode, Volume, VolumeSpec, VolumeStatus};
    use crate::core::health::Condition;
    use crate::core::ids::VolumeId;

    fn sample(metric: &str, title: &str, id: &str, value: f64) -> MetricData {
        MetricData {
            metric: metric.into(),
            resource_type: title.into(),
            resource_id: id.into(),
            node_name: String::new(),
            value,
            timestamp_ms: 1,
            labels: Default::default(),
        }
    }

    #[test]
    fn store_replaces_and_filters_metrics() {
        let store = MetricStore::new();
        let mut state = ClusterState::new();
        state.volumes.insert(
            "vol-1".into(),
            Volume {
                id: VolumeId::new("vol-1").unwrap(),
                name: "data".into(),
                spec: VolumeSpec {
                    size_bytes: 4 * 1024 * 1024,
                    replication_factor: 2,
                    access_mode: AccessMode::SingleNodeWriter,
                    ..Default::default()
                },
                status: VolumeStatus::Pending,
                replicas: Vec::new(),
                epoch: 1,
                created_at_ms: 1,
                attached_node: None,
                condition: Condition::healthy("init"),
                error: String::new(),
            },
        );
        let (samples, timestamp) = collect_metrics(&state);
        let sample_count = samples.len();
        store.replace(samples, timestamp);
        assert!(!store.is_empty());
        let filtered = store.query(&MetricQuery {
            metric: "volume_capacity_bytes".into(),
            resource_type: "volume".into(),
            resource_id: "vol-1".into(),
            node_name: String::new(),
        });
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].value, (4 * 1024 * 1024) as f64);

        store.upsert(vec![sample("custom_metric", "pool", "node-a", 12.0)], 4);
        assert_eq!(store.all().len(), sample_count + 1);
        assert_eq!(store.collected_at_ms(), 4);
        store.clear();
        assert!(store.is_empty());
    }
}
