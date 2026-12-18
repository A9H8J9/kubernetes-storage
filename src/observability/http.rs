//! HTTP endpoint for metrics, liveness and readiness.

use std::sync::Arc;

use async_trait::async_trait;
use axum::Json;
use axum::Router;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use serde::Deserialize;

use crate::core::error::AppError;
use crate::observability::metrics::{HealthState, Metrics};

#[derive(Clone)]
struct HttpState {
    metrics: Arc<Metrics>,
    health: HealthState,
    service: &'static str,
}

/// Optional data provider used by the HTTP `/status`, `/audit` and enhanced
/// `/metrics` endpoints. Services that only expose health and metrics pass
/// `None` and keep the historical behavior.
#[async_trait]
pub trait HttpProvider: Send + Sync {
    async fn status_json(&self) -> Result<serde_json::Value, AppError>;
    async fn audit_json(&self, limit: usize) -> Result<serde_json::Value, AppError>;
    async fn refresh_metrics(&self) -> Result<(), AppError> {
        Ok(())
    }
}

#[derive(Clone)]
struct FullHttpState {
    base: HttpState,
    provider: Option<Arc<dyn HttpProvider>>,
}

pub async fn serve(
    bind: &str,
    metrics: Arc<Metrics>,
    health: HealthState,
    service: &'static str,
) -> Result<(), AppError> {
    serve_with_provider(bind, metrics, health, service, None).await
}

pub async fn serve_with_provider(
    bind: &str,
    metrics: Arc<Metrics>,
    health: HealthState,
    service: &'static str,
    provider: Option<Arc<dyn HttpProvider>>,
) -> Result<(), AppError> {
    let listener = tokio::net::TcpListener::bind(bind)
        .await
        .map_err(|error| AppError::Configuration(format!("cannot bind {bind}: {error}")))?;
    serve_listener_with_provider(listener, metrics, health, service, provider).await
}

pub async fn serve_listener_with_provider(
    listener: tokio::net::TcpListener,
    metrics: Arc<Metrics>,
    health: HealthState,
    service: &'static str,
    provider: Option<Arc<dyn HttpProvider>>,
) -> Result<(), AppError> {
    let state = FullHttpState {
        base: HttpState {
            metrics,
            health,
            service,
        },
        provider,
    };
    let app = Router::new()
        .route("/metrics", get(full_metrics_handler))
        .route("/status", get(status_handler))
        .route("/audit", get(audit_handler))
        .route("/healthz", get(full_live_handler))
        .route("/readyz", get(full_ready_handler))
        .route("/", get(full_root_handler))
        .with_state(state);
    axum::serve(listener, app)
        .await
        .map_err(|error| AppError::Internal(format!("metrics server failed: {error}")))
}

async fn full_metrics_handler(State(state): State<FullHttpState>) -> Response {
    if let Some(provider) = &state.provider
        && let Err(error) = provider.refresh_metrics().await
    {
        tracing::warn!(error = %error, "failed to refresh control plane metrics");
    }
    metrics_handler(State(state.base)).await.into_response()
}

async fn full_live_handler(State(state): State<FullHttpState>) -> Response {
    live_handler(State(state.base)).await.into_response()
}

async fn full_ready_handler(State(state): State<FullHttpState>) -> Response {
    ready_handler(State(state.base)).await.into_response()
}

async fn full_root_handler(State(state): State<FullHttpState>) -> Response {
    root_handler(State(state.base)).await.into_response()
}

#[derive(Debug, Deserialize, Default)]
struct AuditParams {
    limit: Option<usize>,
}

async fn status_handler(State(state): State<FullHttpState>) -> Response {
    let Some(provider) = &state.provider else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({ "error": "status provider is not configured" })),
        )
            .into_response();
    };
    match provider.status_json().await {
        Ok(value) => (StatusCode::OK, Json(value)).into_response(),
        Err(error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({ "error": error.to_string() })),
        )
            .into_response(),
    }
}

async fn audit_handler(
    State(state): State<FullHttpState>,
    Query(params): Query<AuditParams>,
) -> Response {
    let Some(provider) = &state.provider else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({ "error": "audit provider is not configured" })),
        )
            .into_response();
    };
    let limit = params.limit.unwrap_or(100);
    match provider.audit_json(limit).await {
        Ok(value) => (StatusCode::OK, Json(value)).into_response(),
        Err(error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({ "error": error.to_string() })),
        )
            .into_response(),
    }
}

async fn metrics_handler(State(state): State<HttpState>) -> impl IntoResponse {
    (
        StatusCode::OK,
        [("content-type", "text/plain; version=0.0.4")],
        state.metrics.render(),
    )
}

async fn live_handler(State(state): State<HttpState>) -> impl IntoResponse {
    if state.health.is_live() {
        (StatusCode::OK, "ok\n")
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "not live\n")
    }
}

async fn ready_handler(State(state): State<HttpState>) -> impl IntoResponse {
    if state.health.is_ready() {
        (StatusCode::OK, "ready\n")
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "not ready\n")
    }
}

async fn root_handler(State(state): State<HttpState>) -> impl IntoResponse {
    format!(
        "kubernetes-storage {} ({})\n",
        state.service,
        crate::VERSION
    )
}

/// Standard platform metric names used across services.
pub mod names {
    pub const VOLUME_OPS_TOTAL: &str = "ksp_volume_ops_total";
    pub const VOLUME_OP_ERRORS_TOTAL: &str = "ksp_volume_op_errors_total";
    pub const OPERATION_DURATION_SECONDS: &str = "ksp_operation_duration_seconds";
    pub const POOL_CAPACITY_BYTES: &str = "ksp_pool_capacity_bytes";
    pub const POOL_USED_BYTES: &str = "ksp_pool_used_bytes";
    pub const POOL_FREE_BYTES: &str = "ksp_pool_free_bytes";
    pub const NODE_HEALTHY: &str = "ksp_node_healthy";
    pub const NODE_LAST_HEARTBEAT_SECONDS: &str = "ksp_node_last_heartbeat_age_seconds";
    pub const VOLUME_HEALTHY_REPLICAS: &str = "ksp_volume_healthy_replicas";
    pub const VOLUME_REPLICATION_FACTOR: &str = "ksp_volume_replication_factor";
    pub const VOLUMES_TOTAL: &str = "ksp_volumes_total";
    pub const REPLICA_REBUILDS_TOTAL: &str = "ksp_replica_rebuilds_total";
    pub const REPLICA_SYNC_BYTES_TOTAL: &str = "ksp_replica_sync_bytes_total";
    pub const REPLICATION_OPS_TOTAL: &str = "ksp_replication_ops_total";
    pub const ENGINE_IO_BYTES_TOTAL: &str = "ksp_engine_io_bytes_total";
    pub const ENGINE_CHECKSUM_ERRORS_TOTAL: &str = "ksp_engine_checksum_errors_total";
    pub const ENGINE_OUT_OF_ORDER_WRITES_TOTAL: &str = "ksp_engine_out_of_order_writes_total";
    pub const LEASE_OPERATIONS_TOTAL: &str = "ksp_lease_operations_total";
    pub const REPLICATION_DIVERGENT_READS_TOTAL: &str = "ksp_replication_divergent_reads_total";
    pub const NBD_REQUESTS_TOTAL: &str = "ksp_nbd_requests_total";
    pub const NBD_REQUEST_DURATION_SECONDS: &str = "ksp_nbd_request_duration_seconds";
    pub const NBD_QUORUM_FAILURES_TOTAL: &str = "ksp_nbd_quorum_failures_total";
    pub const NBD_EXPORTS_TOTAL: &str = "ksp_nbd_exports_total";
    pub const NBD_ROUTE_CACHE_ENTRIES: &str = "ksp_nbd_route_cache_entries";
    pub const REFCOUNT_ANOMALIES_TOTAL: &str = "ksp_refcount_anomalies_total";
    pub const SNAPSHOT_OPS_TOTAL: &str = "ksp_snapshot_ops_total";
    pub const POOL_USED_PERCENT: &str = "ksp_pool_used_percent";
    pub const POOL_AVAILABLE_BYTES: &str = "ksp_pool_available_bytes";
    pub const VOLUME_USED_BYTES: &str = "ksp_volume_used_bytes";
    pub const VOLUME_CAPACITY_BYTES: &str = "ksp_volume_capacity_bytes";
    pub const VOLUME_USED_PERCENT: &str = "ksp_volume_used_percent";
    pub const REPLICA_HEALTH: &str = "ksp_replica_health";
    pub const AUTOPILOT_EVALUATIONS_TOTAL: &str = "ksp_autopilot_evaluations_total";
    pub const AUTOPILOT_RULES: &str = "ksp_autopilot_rules";
    pub const AUTOPILOT_ACTIONS_TOTAL: &str = "ksp_autopilot_actions_total";
    pub const AUTOPILOT_ACTION_ERRORS_TOTAL: &str = "ksp_autopilot_action_errors_total";
    pub const AUTOPILOT_FAILURE_ALERTS_TOTAL: &str = "ksp_autopilot_failure_alerts_total";
    pub const AUTOPILOT_ALERTS_TOTAL: &str = "ksp_autopilot_alerts_total";
    pub const AUTOPILOT_DRY_RUN_TOTAL: &str = "ksp_autopilot_dry_run_total";
    pub const AUTOPILOT_PENDING_APPROVALS_TOTAL: &str = "ksp_autopilot_pending_approvals_total";
    pub const AUTOPILOT_PENDING_APPROVALS: &str = "ksp_autopilot_pending_approvals";
    pub const AUTOPILOT_COOLDOWN_SKIPS_TOTAL: &str = "ksp_autopilot_cooldown_skips_total";
    pub const AUTOPILOT_SKIPPED_TOTAL: &str = "ksp_autopilot_skipped_total";
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn serves_metrics_and_health() {
        let metrics = Arc::new(Metrics::new());
        metrics.counter_inc(names::VOLUME_OPS_TOTAL, &[("op", "create")]);
        let health = HealthState::new();
        health.set_ready(true);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = HttpState {
            metrics,
            health,
            service: "test",
        };
        let app = Router::new()
            .route("/metrics", get(metrics_handler))
            .route("/healthz", get(live_handler))
            .route("/readyz", get(ready_handler))
            .with_state(state);
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        // Minimal HTTP/1.1 client using a raw TCP connection.
        let fetch = |path: &'static str| async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
            let request =
                format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
            stream.write_all(request.as_bytes()).await.unwrap();
            let mut response = String::new();
            stream.read_to_string(&mut response).await.unwrap();
            response
        };

        let metrics_response = fetch("/metrics").await;
        assert!(metrics_response.contains("200 OK"));
        assert!(metrics_response.contains("ksp_volume_ops_total{op=\"create\"} 1"));
        assert!(fetch("/readyz").await.contains("200 OK"));
        assert!(fetch("/healthz").await.contains("200 OK"));
        server.abort();
    }
}
