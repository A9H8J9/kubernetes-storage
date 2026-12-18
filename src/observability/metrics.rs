//! Lightweight Prometheus-compatible metrics registry.
//!
//! The registry keeps labeled counters, gauges and histograms in memory and
//! renders them in the Prometheus text exposition format. It has no external
//! dependency and is cheap enough for hot paths.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

const HISTOGRAM_BUCKETS: &[f64] = &[
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct SeriesKey {
    name: String,
    labels: Vec<(String, String)>,
}

#[derive(Debug, Default, Clone)]
struct HistogramValue {
    buckets: Vec<u64>,
    sum: f64,
    count: u64,
}

#[derive(Debug, Default)]
struct Registry {
    counters: BTreeMap<SeriesKey, u64>,
    gauges: BTreeMap<SeriesKey, f64>,
    histograms: BTreeMap<SeriesKey, HistogramValue>,
}

#[derive(Debug, Default)]
pub struct Metrics {
    registry: Mutex<Registry>,
}

impl Metrics {
    pub fn new() -> Self {
        Self::default()
    }

    fn key(name: &str, labels: &[(&str, &str)]) -> SeriesKey {
        let mut labels: Vec<(String, String)> = labels
            .iter()
            .map(|(k, v)| (sanitize_label(k), escape_label_value(v)))
            .collect();
        labels.sort();
        SeriesKey {
            name: sanitize_metric_name(name),
            labels,
        }
    }

    pub fn counter_inc(&self, name: &str, labels: &[(&str, &str)]) {
        self.counter_add(name, labels, 1);
    }

    pub fn counter_add(&self, name: &str, labels: &[(&str, &str)], value: u64) {
        let key = Self::key(name, labels);
        if let Ok(mut registry) = self.registry.lock() {
            *registry.counters.entry(key).or_insert(0) += value;
        }
    }

    pub fn gauge_set(&self, name: &str, labels: &[(&str, &str)], value: f64) {
        let key = Self::key(name, labels);
        if let Ok(mut registry) = self.registry.lock() {
            registry.gauges.insert(key, value);
        }
    }

    pub fn observe(&self, name: &str, labels: &[(&str, &str)], seconds: f64) {
        let key = Self::key(name, labels);
        if let Ok(mut registry) = self.registry.lock() {
            let histogram = registry
                .histograms
                .entry(key)
                .or_insert_with(|| HistogramValue {
                    buckets: vec![0; HISTOGRAM_BUCKETS.len()],
                    sum: 0.0,
                    count: 0,
                });
            for (index, bound) in HISTOGRAM_BUCKETS.iter().enumerate() {
                if seconds <= *bound {
                    histogram.buckets[index] += 1;
                }
            }
            histogram.sum += seconds;
            histogram.count += 1;
        }
    }

    /// Runs a closure and records its duration under `<name>_seconds`.
    pub fn time<T>(&self, name: &str, labels: &[(&str, &str)], f: impl FnOnce() -> T) -> T {
        let started = Instant::now();
        let result = f();
        self.observe(
            &format!("{name}_seconds"),
            labels,
            started.elapsed().as_secs_f64(),
        );
        result
    }

    pub fn render(&self) -> String {
        let Ok(registry) = self.registry.lock() else {
            return String::new();
        };
        let mut output = String::new();
        for (key, value) in &registry.counters {
            output.push_str(&format_series(&key.name, &key.labels));
            output.push_str(&format!(" {value}\n"));
        }
        for (key, value) in &registry.gauges {
            output.push_str(&format_series(&key.name, &key.labels));
            output.push_str(&format!(" {value}\n"));
        }
        for (key, histogram) in &registry.histograms {
            for (index, bound) in HISTOGRAM_BUCKETS.iter().enumerate() {
                let mut labels = key.labels.clone();
                labels.push(("le".to_string(), bound.to_string()));
                output.push_str(&format_series(&format!("{}_bucket", key.name), &labels));
                output.push_str(&format!(" {}\n", histogram.buckets[index]));
            }
            let mut labels = key.labels.clone();
            labels.push(("le".to_string(), "+Inf".to_string()));
            output.push_str(&format_series(&format!("{}_bucket", key.name), &labels));
            output.push_str(&format!(" {}\n", histogram.count));
            output.push_str(&format_series(&format!("{}_sum", key.name), &key.labels));
            output.push_str(&format!(" {}\n", histogram.sum));
            output.push_str(&format_series(&format!("{}_count", key.name), &key.labels));
            output.push_str(&format!(" {}\n", histogram.count));
        }
        output
    }
}

fn format_series(name: &str, labels: &[(String, String)]) -> String {
    if labels.is_empty() {
        return name.to_string();
    }
    let rendered: Vec<String> = labels
        .iter()
        .map(|(key, value)| format!("{key}=\"{value}\""))
        .collect();
    format!("{name}{{{}}}", rendered.join(","))
}

fn sanitize_metric_name(name: &str) -> String {
    name.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == ':' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

fn sanitize_label(name: &str) -> String {
    name.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

fn escape_label_value(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

/// Shared HTTP health state.
#[derive(Debug, Clone)]
pub struct HealthState {
    ready: std::sync::Arc<AtomicBool>,
    live: std::sync::Arc<AtomicBool>,
}

impl Default for HealthState {
    fn default() -> Self {
        Self {
            ready: std::sync::Arc::new(AtomicBool::new(false)),
            live: std::sync::Arc::new(AtomicBool::new(true)),
        }
    }
}

impl HealthState {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn set_ready(&self, ready: bool) {
        self.ready.store(ready, Ordering::SeqCst);
    }

    pub fn set_live(&self, live: bool) {
        self.live.store(live, Ordering::SeqCst);
    }

    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::SeqCst)
    }

    pub fn is_live(&self) -> bool {
        self.live.load(Ordering::SeqCst)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_counter_gauge_and_histogram() {
        let metrics = Metrics::new();
        metrics.counter_inc("ksp_volume_ops_total", &[("op", "create")]);
        metrics.counter_add("ksp_volume_ops_total", &[("op", "create")], 2);
        metrics.gauge_set("ksp_pool_capacity_bytes", &[("node", "worker-1")], 1024.0);
        metrics.observe("ksp_operation_seconds", &[], 0.02);

        let text = metrics.render();
        assert!(text.contains("ksp_volume_ops_total{op=\"create\"} 3\n"));
        assert!(text.contains("ksp_pool_capacity_bytes{node=\"worker-1\"} 1024\n"));
        assert!(text.contains("ksp_operation_seconds_bucket{le=\"+Inf\"} 1\n"));
        assert!(text.contains("ksp_operation_seconds_count 1\n"));
        assert!(text.contains("ksp_operation_seconds_sum 0.02\n"));
    }

    #[test]
    fn escapes_label_values_and_sanitizes_names() {
        let metrics = Metrics::new();
        metrics.counter_inc("bad-name", &[("weird-label", "a\"b\nc")]);
        let text = metrics.render();
        assert!(text.contains("bad_name{weird_label=\"a\\\"b\\nc\"} 1\n"));
    }

    #[test]
    fn histogram_buckets_are_cumulative() {
        let metrics = Metrics::new();
        metrics.observe("op_seconds", &[], 0.003);
        metrics.observe("op_seconds", &[], 0.2);
        let text = metrics.render();
        assert!(text.contains("op_seconds_bucket{le=\"0.005\"} 1\n"));
        assert!(text.contains("op_seconds_bucket{le=\"0.25\"} 2\n"));
        assert!(text.contains("op_seconds_count 2\n"));
    }

    #[test]
    fn health_state_tracks_readiness() {
        let state = HealthState::new();
        assert!(state.is_live());
        assert!(!state.is_ready());
        state.set_ready(true);
        assert!(state.is_ready());
    }
}
