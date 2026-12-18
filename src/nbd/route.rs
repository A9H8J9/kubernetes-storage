//! Volume route resolution and caching.
//!
//! A route describes which agents currently hold healthy replicas for a volume
//! and at which fencing epoch. The control plane is consulted only when a
//! cached route is missing, expired, or invalidated by an epoch change; it is
//! not in the per-I/O path.
//!
//! Invalidation rules:
//! - the TTL bounds how long a route can be reused without refreshing;
//! - a write that fails below quorum triggers an explicit refresh, and the
//!   write is retried once if the refreshed epoch is newer;
//! - `invalidate_if_epoch` only removes the exact cached epoch, so a racing
//!   refresh that installed a newer route is not discarded.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use tokio::sync::RwLock;
use tonic::transport::Channel;

use crate::agent::{AgentApi, GrpcAgentClient, TOKEN_HEADER};
use crate::controlplane::ControlPlane;
use crate::core::error::AppError;
use crate::core::ids::{NodeId, ReplicaId, VolumeId};
use crate::observability::Metrics;
use crate::observability::http::names;
use crate::proto::ksp::GetVolumeRouteRequest;
use crate::proto::ksp::control_plane_client::ControlPlaneClient;
use crate::replication::ReplicaTarget;

/// A resolved data-path route. Transport handles are included so callers can
/// issue replica I/O without another control-plane round trip.
#[derive(Clone)]
pub struct VolumeRoute {
    pub volume_id: VolumeId,
    pub epoch: u64,
    pub size_bytes: u64,
    pub replication_factor: u32,
    pub targets: Vec<ReplicaTarget>,
}

impl std::fmt::Debug for VolumeRoute {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("VolumeRoute")
            .field("volume_id", &self.volume_id)
            .field("epoch", &self.epoch)
            .field("size_bytes", &self.size_bytes)
            .field("replication_factor", &self.replication_factor)
            .field("target_count", &self.targets.len())
            .finish()
    }
}

impl VolumeRoute {
    pub fn target_count(&self) -> usize {
        self.targets.len()
    }
}

#[async_trait]
pub trait VolumeRouteSource: Send + Sync {
    async fn fetch_route(&self, volume_id: &str) -> Result<VolumeRoute, AppError>;
}

struct CacheEntry {
    route: VolumeRoute,
    fetched_at: Instant,
}

/// TTL cache with explicit epoch-aware invalidation.
pub struct RouteCache {
    source: Arc<dyn VolumeRouteSource>,
    ttl: Duration,
    fetch_timeout: Duration,
    entries: RwLock<BTreeMap<String, CacheEntry>>,
    /// Serializes refreshes. Route refreshes are rare; a single lock keeps the
    /// implementation simple and avoids duplicate control-plane calls.
    refresh_lock: tokio::sync::Mutex<()>,
    metrics: Arc<Metrics>,
}

impl RouteCache {
    pub fn new(
        source: Arc<dyn VolumeRouteSource>,
        ttl: Duration,
        fetch_timeout: Duration,
        metrics: Arc<Metrics>,
    ) -> Self {
        Self {
            source,
            ttl,
            fetch_timeout,
            entries: RwLock::new(BTreeMap::new()),
            refresh_lock: tokio::sync::Mutex::new(()),
            metrics,
        }
    }

    /// Returns a route from cache when it is younger than the TTL, otherwise
    /// refreshes it.
    pub async fn route(&self, volume_id: &str) -> Result<VolumeRoute, AppError> {
        if let Some(route) = self.cached_fresh(volume_id).await {
            return Ok(route);
        }
        let _guard = self.refresh_lock.lock().await;
        // Another task may have refreshed while this one waited.
        if let Some(route) = self.cached_fresh(volume_id).await {
            return Ok(route);
        }
        self.fetch_and_store(volume_id).await
    }

    /// Forces a fetch even when the cached entry is still fresh. Used after a
    /// quorum failure to discover a new epoch or replica set.
    pub async fn refresh(&self, volume_id: &str) -> Result<VolumeRoute, AppError> {
        let _guard = self.refresh_lock.lock().await;
        self.fetch_and_store(volume_id).await
    }

    pub async fn invalidate(&self, volume_id: &str) {
        let mut entries = self.entries.write().await;
        entries.remove(volume_id);
        self.update_gauge(entries.len());
    }

    /// Removes the entry only when it still carries `epoch`. This prevents a
    /// slow failure handler from dropping a newer route installed meanwhile.
    pub async fn invalidate_if_epoch(&self, volume_id: &str, epoch: u64) {
        let mut entries = self.entries.write().await;
        if entries
            .get(volume_id)
            .is_some_and(|entry| entry.route.epoch == epoch)
        {
            entries.remove(volume_id);
            self.update_gauge(entries.len());
        }
    }

    pub async fn cached_epoch(&self, volume_id: &str) -> Option<u64> {
        self.entries
            .read()
            .await
            .get(volume_id)
            .map(|entry| entry.route.epoch)
    }

    pub async fn len(&self) -> usize {
        self.entries.read().await.len()
    }

    pub async fn is_empty(&self) -> bool {
        self.len().await == 0
    }

    async fn cached_fresh(&self, volume_id: &str) -> Option<VolumeRoute> {
        let entries = self.entries.read().await;
        let entry = entries.get(volume_id)?;
        if entry.fetched_at.elapsed() < self.ttl {
            Some(entry.route.clone())
        } else {
            None
        }
    }

    async fn fetch_and_store(&self, volume_id: &str) -> Result<VolumeRoute, AppError> {
        let fetched = tokio::time::timeout(self.fetch_timeout, self.source.fetch_route(volume_id))
            .await
            .map_err(|_| {
                AppError::Timeout(format!(
                    "route fetch for volume {volume_id} timed out after {:?}",
                    self.fetch_timeout
                ))
            })??;

        if fetched.volume_id.as_str() != volume_id {
            return Err(AppError::Internal(format!(
                "route source returned volume {} for request {volume_id}",
                fetched.volume_id
            )));
        }

        let mut entries = self.entries.write().await;
        entries.insert(
            volume_id.to_string(),
            CacheEntry {
                route: fetched.clone(),
                fetched_at: Instant::now(),
            },
        );
        self.update_gauge(entries.len());
        Ok(fetched)
    }

    fn update_gauge(&self, entries: usize) {
        self.metrics
            .gauge_set(names::NBD_ROUTE_CACHE_ENTRIES, &[], entries as f64);
    }
}

/// Resolves a route through the control plane and builds in-process agents
/// from a caller-supplied registry. Used by tests and single-process setups.
pub struct InProcessRouteSource {
    control: Arc<ControlPlane>,
    agents: BTreeMap<String, Arc<dyn AgentApi>>,
}

impl InProcessRouteSource {
    pub fn new(
        control: Arc<ControlPlane>,
        agents: impl IntoIterator<Item = (NodeId, Arc<dyn AgentApi>)>,
    ) -> Self {
        Self {
            control,
            agents: agents
                .into_iter()
                .map(|(node, agent)| (node.to_string(), agent))
                .collect(),
        }
    }
}

#[async_trait]
impl VolumeRouteSource for InProcessRouteSource {
    async fn fetch_route(&self, volume_id: &str) -> Result<VolumeRoute, AppError> {
        let info = self.control.volume_route_info(volume_id).await?;
        let mut targets = Vec::new();
        for replica in &info.replicas {
            if let Some(agent) = self.agents.get(replica.node_id.as_str()) {
                targets.push(ReplicaTarget {
                    node_id: replica.node_id.clone(),
                    replica_id: replica.replica_id.clone(),
                    agent: Arc::clone(agent),
                });
            }
        }
        if targets.is_empty() {
            return Err(AppError::Unavailable(format!(
                "volume {volume_id} has no reachable in-process replicas"
            )));
        }
        Ok(VolumeRoute {
            volume_id: info.volume_id,
            epoch: info.epoch,
            size_bytes: info.size_bytes,
            replication_factor: info.replication_factor,
            targets,
        })
    }
}

/// Fetches routes over the control-plane gRPC service and builds gRPC agent
/// clients for each replica endpoint.
pub struct GrpcRouteSource {
    endpoint: String,
    token: Option<String>,
}

impl GrpcRouteSource {
    pub fn new(endpoint: impl Into<String>, token: Option<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            token,
        }
    }

    async fn connect(&self) -> Result<ControlPlaneClient<Channel>, AppError> {
        let channel = Channel::from_shared(self.endpoint.clone())
            .map_err(|error| {
                AppError::InvalidArgument(format!(
                    "invalid control plane endpoint {}: {error}",
                    self.endpoint
                ))
            })?
            .connect_timeout(Duration::from_secs(3))
            .connect()
            .await
            .map_err(|error| {
                AppError::Unavailable(format!(
                    "cannot connect to control plane {}: {error}",
                    self.endpoint
                ))
            })?;
        Ok(ControlPlaneClient::new(channel))
    }

    fn authorized<T>(&self, mut request: tonic::Request<T>) -> Result<tonic::Request<T>, AppError> {
        if let Some(token) = &self.token {
            let value = tonic::metadata::MetadataValue::try_from(token.as_str())
                .map_err(|_| AppError::Configuration("invalid auth token".into()))?;
            request.metadata_mut().insert(TOKEN_HEADER, value);
        }
        Ok(request)
    }

    fn map_status(status: tonic::Status) -> AppError {
        match status.code() {
            tonic::Code::NotFound => AppError::NotFound(status.message().to_string()),
            tonic::Code::InvalidArgument => AppError::InvalidArgument(status.message().to_string()),
            tonic::Code::FailedPrecondition => {
                AppError::FailedPrecondition(status.message().to_string())
            }
            tonic::Code::PermissionDenied => {
                AppError::PermissionDenied(status.message().to_string())
            }
            tonic::Code::Unavailable => AppError::Unavailable(status.message().to_string()),
            tonic::Code::DeadlineExceeded => AppError::Timeout(status.message().to_string()),
            _ => AppError::Unavailable(format!("get_volume_route failed: {}", status.message())),
        }
    }
}

#[async_trait]
impl VolumeRouteSource for GrpcRouteSource {
    async fn fetch_route(&self, volume_id: &str) -> Result<VolumeRoute, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(GetVolumeRouteRequest {
            volume_id: volume_id.to_string(),
        }))?;
        let response = client
            .get_volume_route(request)
            .await
            .map_err(Self::map_status)?
            .into_inner();
        let route = response.route.ok_or_else(|| {
            AppError::NotFound(format!("control plane returned no route for {volume_id}"))
        })?;
        if route.volume_id != volume_id {
            return Err(AppError::Internal(format!(
                "control plane returned route for {} when {volume_id} was requested",
                route.volume_id
            )));
        }
        let volume = VolumeId::new(route.volume_id)?;
        let mut targets = Vec::new();
        for replica in &route.replicas {
            if replica.endpoint.is_empty() {
                return Err(AppError::Internal(format!(
                    "route for {volume_id} has an empty endpoint on node {}",
                    replica.node_id
                )));
            }
            targets.push(ReplicaTarget {
                node_id: NodeId::new(replica.node_id.clone())?,
                replica_id: ReplicaId::new(replica.replica_id.clone())?,
                agent: Arc::new(GrpcAgentClient::new(
                    normalize_endpoint(&replica.endpoint),
                    self.token.clone(),
                )),
            });
        }
        if targets.is_empty() {
            return Err(AppError::Unavailable(format!(
                "volume {volume_id} has no reachable replicas"
            )));
        }
        Ok(VolumeRoute {
            volume_id: volume,
            epoch: route.epoch,
            size_bytes: route.size_bytes,
            replication_factor: route.replication_factor,
            targets,
        })
    }
}

fn normalize_endpoint(endpoint: &str) -> String {
    if endpoint.starts_with("http://") || endpoint.starts_with("https://") {
        endpoint.to_string()
    } else {
        format!("http://{endpoint}")
    }
}

/// Monotonic counter used by tests and diagnostics.
#[derive(Debug, Default)]
pub struct RouteFetchCounter(AtomicU64);

impl RouteFetchCounter {
    pub fn get(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }

    pub fn inc(&self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicBool;

    struct FakeSource {
        route: RwLock<VolumeRoute>,
        calls: RouteFetchCounter,
        delay: Duration,
        fail: AtomicBool,
    }

    impl FakeSource {
        fn new(route: VolumeRoute) -> Arc<Self> {
            Self::with_delay(route, Duration::ZERO)
        }

        fn with_delay(route: VolumeRoute, delay: Duration) -> Arc<Self> {
            Arc::new(Self {
                route: RwLock::new(route),
                calls: RouteFetchCounter::default(),
                delay,
                fail: AtomicBool::new(false),
            })
        }

        async fn set_route(&self, route: VolumeRoute) {
            *self.route.write().await = route;
        }
    }

    #[async_trait]
    impl VolumeRouteSource for FakeSource {
        async fn fetch_route(&self, _volume_id: &str) -> Result<VolumeRoute, AppError> {
            self.calls.inc();
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            if self.fail.load(Ordering::SeqCst) {
                return Err(AppError::Unavailable("injected route failure".into()));
            }
            Ok(self.route.read().await.clone())
        }
    }

    fn route(epoch: u64) -> VolumeRoute {
        VolumeRoute {
            volume_id: VolumeId::new("vol-1").unwrap(),
            epoch,
            size_bytes: 4 * 1024 * 1024,
            replication_factor: 3,
            targets: Vec::new(),
        }
    }

    fn cache(source: Arc<FakeSource>, ttl_ms: u64, timeout_ms: u64) -> RouteCache {
        RouteCache::new(
            source,
            Duration::from_millis(ttl_ms),
            Duration::from_millis(timeout_ms),
            Arc::new(Metrics::new()),
        )
    }

    #[tokio::test]
    async fn fresh_cache_does_not_refetch() {
        let source = FakeSource::new(route(1));
        let cache = cache(Arc::clone(&source), 1_000, 100);
        assert_eq!(cache.route("vol-1").await.unwrap().epoch, 1);
        assert_eq!(cache.route("vol-1").await.unwrap().epoch, 1);
        assert_eq!(source.calls.get(), 1);
        assert_eq!(cache.len().await, 1);
    }

    #[tokio::test]
    async fn ttl_expiry_refetches() {
        let source = FakeSource::new(route(1));
        let cache = cache(Arc::clone(&source), 1, 100);
        assert_eq!(cache.route("vol-1").await.unwrap().epoch, 1);
        tokio::time::sleep(Duration::from_millis(5)).await;
        source.set_route(route(2)).await;
        assert_eq!(cache.route("vol-1").await.unwrap().epoch, 2);
        assert_eq!(source.calls.get(), 2);
    }

    #[tokio::test]
    async fn invalidation_forces_refetch() {
        let source = FakeSource::new(route(1));
        let cache = cache(Arc::clone(&source), 60_000, 100);
        assert_eq!(cache.route("vol-1").await.unwrap().epoch, 1);
        cache.invalidate("vol-1").await;
        source.set_route(route(2)).await;
        assert_eq!(cache.route("vol-1").await.unwrap().epoch, 2);
        assert_eq!(source.calls.get(), 2);
    }

    #[tokio::test]
    async fn epoch_invalidation_only_removes_matching_entry() {
        let source = FakeSource::new(route(2));
        let cache = cache(Arc::clone(&source), 60_000, 100);
        assert_eq!(cache.route("vol-1").await.unwrap().epoch, 2);

        // A stale failure handler for epoch 1 must not remove the epoch 2 route.
        cache.invalidate_if_epoch("vol-1", 1).await;
        assert_eq!(cache.cached_epoch("vol-1").await, Some(2));
        assert_eq!(cache.route("vol-1").await.unwrap().epoch, 2);
        assert_eq!(source.calls.get(), 1);

        cache.invalidate_if_epoch("vol-1", 2).await;
        assert_eq!(cache.cached_epoch("vol-1").await, None);
    }

    #[tokio::test]
    async fn refresh_bypasses_a_fresh_entry() {
        let source = FakeSource::new(route(1));
        let cache = cache(Arc::clone(&source), 60_000, 100);
        assert_eq!(cache.route("vol-1").await.unwrap().epoch, 1);
        source.set_route(route(3)).await;
        assert_eq!(cache.refresh("vol-1").await.unwrap().epoch, 3);
        assert_eq!(source.calls.get(), 2);
    }

    #[tokio::test]
    async fn fetch_timeout_is_reported() {
        let source = FakeSource::with_delay(route(1), Duration::from_millis(100));
        let cache = cache(Arc::clone(&source), 1_000, 5);
        let error = cache.route("vol-1").await.unwrap_err();
        assert!(matches!(error, AppError::Timeout(_)));
        assert_eq!(cache.len().await, 0);
    }

    #[tokio::test]
    async fn source_error_is_not_cached() {
        let source = FakeSource::new(route(1));
        source.fail.store(true, Ordering::SeqCst);
        let cache = cache(Arc::clone(&source), 1_000, 100);
        assert!(cache.route("vol-1").await.is_err());
        assert_eq!(cache.len().await, 0);

        source.fail.store(false, Ordering::SeqCst);
        assert_eq!(cache.route("vol-1").await.unwrap().epoch, 1);
        assert_eq!(source.calls.get(), 2);
    }

    #[tokio::test]
    async fn mismatched_volume_id_is_rejected() {
        let mut wrong = route(1);
        wrong.volume_id = VolumeId::new("vol-2").unwrap();
        let source = FakeSource::new(wrong);
        let cache = cache(source, 1_000, 100);
        let error = cache.route("vol-1").await.unwrap_err();
        assert!(error.to_string().contains("route source returned volume"));
    }
}
