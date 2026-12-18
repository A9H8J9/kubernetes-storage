//! Observability: structured logs, Prometheus metrics and health endpoints.

pub mod http;
pub mod metrics;

pub use http::names;
pub use metrics::{HealthState, Metrics};

use tracing_subscriber::EnvFilter;

/// Initializes structured logging. Audit events use the `audit` target.
pub fn init_logging(level: &str) {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new(format!("{level},audit=info")));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(true)
        .try_init();
}

/// Emits a structured audit record for a sensitive storage operation.
pub fn audit_event(service: &str, operation: &str, target: &str, result: &str) {
    tracing::info!(
        target: "audit",
        service = service,
        operation = operation,
        resource = target,
        result = result,
        "audit event"
    );
}
