//! NBD backends.
//!
//! `ReplicatedBlockBackend` maps block requests to the replication
//! coordinator. A request is complete only after a quorum of replicas has
//! acknowledged it; the engine fsyncs data, CRC sidecars and journal metadata
//! before acknowledging, so an NBD write reply is already durable on quorum.
//!
//! FLUSH is a barrier: the NBD server processes requests in order, so all
//! earlier writes have completed before FLUSH runs. The backend then verifies
//! that a quorum of agents is reachable. If the engine ever gains a write-back
//! cache, FLUSH must be extended with an explicit per-replica fsync RPC.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures::future::join_all;

use crate::core::error::AppError;
use crate::core::ids::VolumeId;
use crate::nbd::protocol::{
    NBD_ERR_EEXIST, NBD_ERR_EINVAL, NBD_ERR_EIO, NBD_ERR_ENOENT, NBD_ERR_EPERM,
};
use crate::nbd::route::{RouteCache, VolumeRoute};
use crate::observability::Metrics;
use crate::observability::http::names;
use crate::replication::{LeaseProvider, ReplicationCoordinator, VolumeLease, quorum_for};

/// Block size used by the engine, the NBD device and the server range checks.
pub const NBD_BLOCK_SIZE: usize = 4096;

#[async_trait]
pub trait BlockBackend: Send + Sync {
    fn volume_id(&self) -> &str;
    fn size_bytes(&self) -> u64;
    async fn read(&self, offset: u64, length: usize) -> Result<Vec<u8>, AppError>;
    async fn write(&self, offset: u64, data: &[u8], fua: bool) -> Result<(), AppError>;
    async fn flush(&self) -> Result<(), AppError>;
}

/// Maps an application error to a positive NBD errno value.
pub fn errno_for(error: &AppError) -> u32 {
    match error {
        AppError::InvalidArgument(_) => NBD_ERR_EINVAL,
        AppError::PermissionDenied(_) => NBD_ERR_EPERM,
        AppError::AlreadyExists(_) => NBD_ERR_EEXIST,
        AppError::NotFound(_) => NBD_ERR_ENOENT,
        AppError::Timeout(_)
        | AppError::Unavailable(_)
        | AppError::FailedPrecondition(_)
        | AppError::Configuration(_)
        | AppError::Storage(_)
        | AppError::Engine(_)
        | AppError::Internal(_) => NBD_ERR_EIO,
    }
}

#[derive(Clone)]
struct HeldLease {
    lease: VolumeLease,
    expires_at: Instant,
}

struct LeaseState {
    lease: tokio::sync::RwLock<Option<HeldLease>>,
    next_seq: AtomicU64,
    committed_seq: AtomicU64,
    fenced: AtomicBool,
    renewing: AtomicBool,
}

#[derive(Clone)]
struct LeaseContext {
    provider: Arc<dyn LeaseProvider>,
    node_name: String,
    renew_interval: Duration,
    state: Arc<LeaseState>,
}

pub struct ReplicatedBlockBackend {
    volume_id: VolumeId,
    size_bytes: u64,
    routes: std::sync::Arc<RouteCache>,
    coordinator: ReplicationCoordinator,
    quorum_timeout: Duration,
    metrics: std::sync::Arc<Metrics>,
    lease: Option<LeaseContext>,
}

impl ReplicatedBlockBackend {
    pub fn new(
        volume_id: VolumeId,
        route: VolumeRoute,
        routes: std::sync::Arc<RouteCache>,
        coordinator: ReplicationCoordinator,
        quorum_timeout: Duration,
        metrics: std::sync::Arc<Metrics>,
    ) -> Self {
        Self {
            volume_id,
            size_bytes: route.size_bytes,
            routes,
            coordinator,
            quorum_timeout,
            metrics,
            lease: None,
        }
    }

    /// Enables per-write sequence numbers, committed-sequence quorum reads
    /// and lease fencing. Without this builder the backend keeps the
    /// Step 2.1 behavior for compatibility with existing callers.
    pub fn with_lease_provider(
        mut self,
        provider: Arc<dyn LeaseProvider>,
        node_name: impl Into<String>,
        renew_interval: Duration,
    ) -> Self {
        let state = Arc::new(LeaseState {
            lease: tokio::sync::RwLock::new(None),
            next_seq: AtomicU64::new(0),
            committed_seq: AtomicU64::new(0),
            fenced: AtomicBool::new(false),
            renewing: AtomicBool::new(false),
        });
        self.lease = Some(LeaseContext {
            provider,
            node_name: node_name.into(),
            renew_interval: renew_interval.max(Duration::from_millis(1)),
            state,
        });
        self
    }

    async fn acquire_active_lease(&self) -> Result<VolumeLease, AppError> {
        let ctx = self.lease.as_ref().ok_or_else(|| {
            AppError::Internal("lease provider is not configured for this backend".into())
        })?;
        if ctx.state.fenced.load(Ordering::SeqCst) {
            return Err(AppError::Unavailable(
                "lease lost; volume writes are fenced".into(),
            ));
        }
        {
            let guard = ctx.state.lease.read().await;
            if let Some(held) = guard.as_ref()
                && Instant::now() < held.expires_at
            {
                return Ok(held.lease.clone());
            }
        }
        let mut guard = ctx.state.lease.write().await;
        if let Some(held) = guard.as_ref() {
            if Instant::now() < held.expires_at {
                return Ok(held.lease.clone());
            }
            // The previous local lease expired before renewal succeeded.
            *guard = None;
            ctx.state.fenced.store(true, Ordering::SeqCst);
            return Err(AppError::Unavailable(
                "lease expired; volume writes are fenced".into(),
            ));
        }
        let lease = ctx
            .provider
            .acquire(self.volume_id.as_str(), &ctx.node_name, "nbd-writer")
            .await
            .map_err(|error| AppError::Unavailable(format!("lease acquire failed: {error}")))?;
        let held = HeldLease {
            expires_at: Instant::now() + Duration::from_millis(lease.ttl_ms.max(1)),
            lease: lease.clone(),
        };
        *guard = Some(held);
        ctx.state.next_seq.store(0, Ordering::SeqCst);
        ctx.state.committed_seq.store(0, Ordering::SeqCst);
        spawn_lease_renewal(ctx.clone(), self.volume_id.to_string());
        Ok(lease)
    }

    async fn write_leased(&self, offset: u64, data: &[u8]) -> Result<(), AppError> {
        let ctx = self
            .lease
            .as_ref()
            .ok_or_else(|| AppError::Internal("lease provider missing".into()))?;
        let payload = data.to_vec();
        let mut route = self.routes.route(self.volume_id.as_str()).await?;
        for attempt in 0..2 {
            let lease = self.acquire_active_lease().await?;
            if route.epoch != lease.epoch {
                route = self.routes.refresh(self.volume_id.as_str()).await?;
                if route.epoch != lease.epoch {
                    return Err(AppError::FailedPrecondition(format!(
                        "route epoch {} does not match lease epoch {}",
                        route.epoch, lease.epoch
                    )));
                }
            }
            let seq = ctx.state.next_seq.load(Ordering::SeqCst) + 1;
            let request_id = format!("{}:{seq}", lease.lease_id);
            let result = tokio::time::timeout(
                self.quorum_timeout,
                self.coordinator.write_versioned(
                    &self.volume_id,
                    lease.epoch,
                    seq,
                    &request_id,
                    &ctx.node_name,
                    &lease.lease_id,
                    &lease.fencing_token,
                    route.replication_factor,
                    &route.targets,
                    offset,
                    payload.clone(),
                ),
            )
            .await;
            match result {
                Err(_) => {
                    self.record_quorum_failure("write_timeout");
                    return Err(AppError::Timeout(format!(
                        "quorum write at offset {offset} timed out after {:?}",
                        self.quorum_timeout
                    )));
                }
                Ok(Ok(_)) => {
                    ctx.state.next_seq.store(seq, Ordering::SeqCst);
                    ctx.state.committed_seq.store(seq, Ordering::SeqCst);
                    return Ok(());
                }
                Ok(Err(error)) => {
                    self.record_quorum_failure("write_below_quorum");
                    if matches!(error, AppError::PermissionDenied(_)) {
                        // A replica rejected our lease identity or fencing
                        // token: the lease is no longer valid.
                        ctx.state.fenced.store(true, Ordering::SeqCst);
                        *ctx.state.lease.write().await = None;
                        return Err(AppError::Unavailable(format!(
                            "lease lost during write: {error}"
                        )));
                    }
                    if attempt == 0
                        && let Ok(fresh) = self.routes.refresh(self.volume_id.as_str()).await
                        && fresh.epoch > lease.epoch
                    {
                        if fresh.size_bytes < offset + data.len() as u64 {
                            return Err(AppError::FailedPrecondition(format!(
                                "volume size changed to {} during write retry",
                                fresh.size_bytes
                            )));
                        }
                        route = fresh;
                        // A new epoch invalidates the old lease; try
                        // once to acquire a lease at the new epoch.
                        *ctx.state.lease.write().await = None;
                        ctx.state.renewing.store(false, Ordering::SeqCst);
                        continue;
                    }
                    return Err(error);
                }
            }
        }
        unreachable!("the leased write retry loop always returns")
    }

    async fn read_leased(&self, offset: u64, length: usize) -> Result<Vec<u8>, AppError> {
        let ctx = self
            .lease
            .as_ref()
            .ok_or_else(|| AppError::Internal("lease provider missing".into()))?;
        let lease = self.acquire_active_lease().await?;
        let mut route = self.routes.route(self.volume_id.as_str()).await?;
        if route.epoch != lease.epoch {
            route = self.routes.refresh(self.volume_id.as_str()).await?;
            if route.epoch != lease.epoch {
                return Err(AppError::FailedPrecondition(format!(
                    "route epoch {} does not match lease epoch {}",
                    route.epoch, lease.epoch
                )));
            }
        }
        let required = quorum_for(route.replication_factor);
        let min_seq = ctx.state.committed_seq.load(Ordering::SeqCst);
        let result = tokio::time::timeout(
            self.quorum_timeout,
            self.coordinator.read_quorum(
                &self.volume_id,
                lease.epoch,
                min_seq,
                &ctx.node_name,
                &lease.lease_id,
                &lease.fencing_token,
                required,
                &route.targets,
                offset,
                length as u32,
            ),
        )
        .await;
        match result {
            Err(_) => {
                self.record_quorum_failure("read_timeout");
                Err(AppError::Timeout(format!(
                    "quorum read at offset {offset} timed out after {:?}",
                    self.quorum_timeout
                )))
            }
            Ok(Err(error)) => {
                self.record_quorum_failure("read_failed");
                if matches!(error, AppError::PermissionDenied(_)) {
                    ctx.state.fenced.store(true, Ordering::SeqCst);
                    *ctx.state.lease.write().await = None;
                    Err(AppError::Unavailable(format!(
                        "lease lost during read: {error}"
                    )))
                } else {
                    Err(error)
                }
            }
            Ok(Ok(data)) if data.len() == length => Ok(data),
            Ok(Ok(data)) => {
                self.record_quorum_failure("short_read");
                Err(AppError::Internal(format!(
                    "replica read returned {} bytes for a {length}-byte request",
                    data.len()
                )))
            }
        }
    }

    fn check_range(&self, offset: u64, length: usize) -> Result<(), AppError> {
        if length == 0 {
            return Err(AppError::InvalidArgument(
                "zero-length NBD I/O is not supported".into(),
            ));
        }
        if !offset.is_multiple_of(NBD_BLOCK_SIZE as u64) || !length.is_multiple_of(NBD_BLOCK_SIZE) {
            return Err(AppError::InvalidArgument(format!(
                "NBD I/O offset {offset} and length {length} must be {NBD_BLOCK_SIZE}-byte aligned"
            )));
        }
        let end = offset.checked_add(length as u64).ok_or_else(|| {
            AppError::InvalidArgument(format!(
                "NBD I/O offset {offset} plus length {length} overflows"
            ))
        })?;
        if end > self.size_bytes {
            return Err(AppError::InvalidArgument(format!(
                "NBD I/O [{offset}, {end}) exceeds volume size {}",
                self.size_bytes
            )));
        }
        Ok(())
    }

    fn record_quorum_failure(&self, reason: &str) {
        self.metrics
            .counter_inc(names::NBD_QUORUM_FAILURES_TOTAL, &[("reason", reason)]);
    }
}

#[async_trait]
impl BlockBackend for ReplicatedBlockBackend {
    fn volume_id(&self) -> &str {
        self.volume_id.as_str()
    }

    fn size_bytes(&self) -> u64 {
        self.size_bytes
    }

    async fn read(&self, offset: u64, length: usize) -> Result<Vec<u8>, AppError> {
        self.check_range(offset, length)?;
        if self.lease.is_some() {
            return self.read_leased(offset, length).await;
        }
        let route = self.routes.route(self.volume_id.as_str()).await?;
        let result = tokio::time::timeout(
            self.quorum_timeout,
            self.coordinator
                .read(&self.volume_id, &route.targets, offset, length as u32),
        )
        .await;
        match result {
            Err(_) => {
                self.record_quorum_failure("read_timeout");
                Err(AppError::Timeout(format!(
                    "replica read at offset {offset} timed out after {:?}",
                    self.quorum_timeout
                )))
            }
            Ok(Err(error)) => {
                self.record_quorum_failure("read_failed");
                Err(error)
            }
            Ok(Ok(data)) if data.len() == length => Ok(data),
            Ok(Ok(data)) => {
                self.record_quorum_failure("short_read");
                Err(AppError::Internal(format!(
                    "replica read returned {} bytes for a {length}-byte request",
                    data.len()
                )))
            }
        }
    }

    async fn write(&self, offset: u64, data: &[u8], _fua: bool) -> Result<(), AppError> {
        self.check_range(offset, data.len())?;
        if self.lease.is_some() {
            return self.write_leased(offset, data).await;
        }
        let payload = data.to_vec();
        let mut route = self.routes.route(self.volume_id.as_str()).await?;

        for attempt in 0..2 {
            let result = tokio::time::timeout(
                self.quorum_timeout,
                self.coordinator.write(
                    &self.volume_id,
                    route.epoch,
                    route.replication_factor,
                    &route.targets,
                    offset,
                    payload.clone(),
                ),
            )
            .await;

            match result {
                Err(_) => {
                    // The write may exist on a minority. The block layer sees
                    // EIO and retries; writes are idempotent by offset.
                    self.record_quorum_failure("write_timeout");
                    return Err(AppError::Timeout(format!(
                        "quorum write at offset {offset} timed out after {:?}",
                        self.quorum_timeout
                    )));
                }
                Ok(Ok(_)) => return Ok(()),
                Ok(Err(error)) => {
                    self.record_quorum_failure("write_below_quorum");
                    if attempt == 0 {
                        // A membership change bumps the epoch. Refresh once;
                        // retry only when a newer epoch is visible.
                        match self.routes.refresh(self.volume_id.as_str()).await {
                            Ok(fresh) if fresh.epoch > route.epoch => {
                                if fresh.size_bytes < offset + data.len() as u64 {
                                    return Err(AppError::FailedPrecondition(format!(
                                        "volume size changed to {} during write retry",
                                        fresh.size_bytes
                                    )));
                                }
                                route = fresh;
                                continue;
                            }
                            _ => return Err(error),
                        }
                    }
                    return Err(error);
                }
            }
        }
        unreachable!("the write retry loop always returns")
    }

    async fn flush(&self) -> Result<(), AppError> {
        if let Some(ctx) = &self.lease
            && ctx.state.fenced.load(Ordering::SeqCst)
        {
            self.record_quorum_failure("flush_below_quorum");
            return Err(AppError::Unavailable(
                "flush refused after lease loss".into(),
            ));
        }
        let route = self.routes.route(self.volume_id.as_str()).await?;
        let required = quorum_for(route.replication_factor);
        if route.targets.len() < required {
            self.record_quorum_failure("flush_below_quorum");
            return Err(AppError::Unavailable(format!(
                "flush has {} replicas but needs {required}",
                route.targets.len()
            )));
        }

        let futures = route.targets.iter().map(|target| target.agent.health());
        let result = tokio::time::timeout(self.quorum_timeout, join_all(futures)).await;
        match result {
            Err(_) => {
                self.record_quorum_failure("flush_timeout");
                Err(AppError::Timeout(format!(
                    "flush reachability check timed out after {:?}",
                    self.quorum_timeout
                )))
            }
            Ok(results) => {
                let healthy = results
                    .iter()
                    .filter(|result| matches!(result, Ok(response) if response.healthy))
                    .count();
                if healthy >= required {
                    Ok(())
                } else {
                    self.record_quorum_failure("flush_below_quorum");
                    Err(AppError::Unavailable(format!(
                        "flush reached {healthy}/{required} required replicas"
                    )))
                }
            }
        }
    }
}

fn spawn_lease_renewal(ctx: LeaseContext, volume_id: String) {
    if ctx.state.renewing.swap(true, Ordering::SeqCst) {
        return;
    }
    let weak = Arc::downgrade(&ctx.state);
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(ctx.renew_interval).await;
            let Some(state) = weak.upgrade() else {
                break;
            };
            if state.fenced.load(Ordering::SeqCst) {
                break;
            }
            let held = state.lease.read().await.clone();
            let Some(held) = held else {
                break;
            };
            let committed_seq = state.committed_seq.load(Ordering::SeqCst);
            match ctx
                .provider
                .renew(
                    &volume_id,
                    &ctx.node_name,
                    &held.lease.lease_id,
                    committed_seq,
                )
                .await
            {
                Ok(lease) => {
                    let mut guard = state.lease.write().await;
                    if guard
                        .as_ref()
                        .is_some_and(|active| active.lease.lease_id == lease.lease_id)
                    {
                        *guard = Some(HeldLease {
                            expires_at: Instant::now() + Duration::from_millis(lease.ttl_ms.max(1)),
                            lease,
                        });
                    }
                }
                Err(error) => {
                    tracing::warn!(volume = %volume_id, error = %error, "lease renewal failed; fencing local writer");
                    state.fenced.store(true, Ordering::SeqCst);
                    *state.lease.write().await = None;
                    break;
                }
            }
        }
        if let Some(state) = weak.upgrade() {
            state.renewing.store(false, Ordering::SeqCst);
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use async_trait::async_trait;
    use tokio::sync::RwLock;

    use crate::agent::AgentApi;
    use crate::agent::api::InProcessAgent;
    use crate::agent::service::AgentService;
    use crate::core::config::AppConfig;
    use crate::core::ids::{NodeId, ReplicaId};
    use crate::engine::{PoolEngine, PoolOptions};
    use crate::nbd::route::VolumeRouteSource;
    use crate::proto::ksp::{
        AgentHealthResponse, CreateReplicaRequest, DeleteReplicaRequest, DeleteReplicaResponse,
        ExpandReplicaRequest, ListReplicasRequest, ListReplicasResponse, NodeInventory,
        ReadBlocksRequest, ReadBlocksResponse, ReplicaDescriptor, ReplicaStatusRequest,
        ReplicaStatusResponse, WriteBlocksRequest, WriteBlocksResponse,
    };
    use crate::replication::ReplicaTarget;

    struct TestNode {
        _dir: tempfile::TempDir,
        service: Arc<AgentService>,
        agent: Arc<dyn AgentApi>,
    }

    fn make_nodes(count: usize) -> Vec<TestNode> {
        (0..count)
            .map(|i| {
                let dir = tempfile::tempdir().unwrap();
                let pool_dir = dir.path().join("pool");
                let engine = Arc::new(
                    PoolEngine::create(
                        &pool_dir,
                        PoolOptions {
                            pool_id: format!("pool-{i}"),
                            node_name: format!("node-{i}"),
                            capacity_bytes: 16 * 1024 * 1024,
                            extent_size_bytes: 4 * 1024 * 1024,
                        },
                    )
                    .unwrap(),
                );
                let config = AppConfig {
                    node_name: format!("node-{i}"),
                    ..Default::default()
                };
                let service = Arc::new(AgentService::new(
                    &config,
                    &pool_dir,
                    engine,
                    Arc::new(Metrics::new()),
                ));
                TestNode {
                    _dir: dir,
                    agent: Arc::new(InProcessAgent::new(Arc::clone(&service))),
                    service,
                }
            })
            .collect()
    }

    fn targets(nodes: &[TestNode]) -> Vec<ReplicaTarget> {
        nodes
            .iter()
            .enumerate()
            .map(|(i, node)| ReplicaTarget {
                node_id: NodeId::new(format!("node-{i}")).unwrap(),
                replica_id: ReplicaId::new(format!("rep-{i}")).unwrap(),
                agent: Arc::clone(&node.agent),
            })
            .collect()
    }

    async fn create_replicas(targets: &[ReplicaTarget], volume: &str, size: u64, epoch: u64) {
        for target in targets {
            target
                .agent
                .create_replica(CreateReplicaRequest {
                    volume_id: volume.into(),
                    replica_id: target.replica_id.to_string(),
                    size_bytes: size,
                    epoch,
                })
                .await
                .unwrap();
        }
    }

    struct StaticSource {
        route: RwLock<VolumeRoute>,
    }

    impl StaticSource {
        fn new(route: VolumeRoute) -> Arc<Self> {
            Arc::new(Self {
                route: RwLock::new(route),
            })
        }

        async fn set_route(&self, route: VolumeRoute) {
            *self.route.write().await = route;
        }
    }

    #[async_trait]
    impl VolumeRouteSource for StaticSource {
        async fn fetch_route(&self, _volume_id: &str) -> Result<VolumeRoute, AppError> {
            Ok(self.route.read().await.clone())
        }
    }

    fn route(targets: Vec<ReplicaTarget>, epoch: u64) -> VolumeRoute {
        VolumeRoute {
            volume_id: VolumeId::new("vol-1").unwrap(),
            epoch,
            size_bytes: 64 * 1024,
            replication_factor: 3,
            targets,
        }
    }

    fn backend_with(
        source: Arc<StaticSource>,
        targets: Vec<ReplicaTarget>,
        epoch: u64,
        timeout_ms: u64,
        metrics: Arc<Metrics>,
    ) -> ReplicatedBlockBackend {
        let route = route(targets, epoch);
        let cache = Arc::new(RouteCache::new(
            source,
            std::time::Duration::from_secs(60),
            std::time::Duration::from_secs(1),
            Arc::clone(&metrics),
        ));
        ReplicatedBlockBackend::new(
            VolumeId::new("vol-1").unwrap(),
            route,
            cache,
            ReplicationCoordinator::new(Arc::clone(&metrics)),
            std::time::Duration::from_millis(timeout_ms),
            metrics,
        )
    }

    #[tokio::test]
    async fn write_and_read_are_replicated() {
        let nodes = make_nodes(3);
        let targets = targets(&nodes);
        create_replicas(&targets, "vol-1", 64 * 1024, 1).await;
        let source = StaticSource::new(route(targets.clone(), 1));
        let metrics = Arc::new(Metrics::new());
        let backend = backend_with(source, targets.clone(), 1, 1_000, Arc::clone(&metrics));

        let data = vec![0x5a; 8192];
        backend.write(4096, &data, true).await.unwrap();
        let read = backend.read(4096, 8192).await.unwrap();
        assert_eq!(read, data);
        for node in &nodes {
            assert_eq!(
                node.service.engine().read("vol-1", 4096, 8192).unwrap(),
                data
            );
        }
        backend.flush().await.unwrap();
        let rendered = metrics.render();
        assert!(!rendered.contains("ksp_nbd_quorum_failures_total"));
    }

    #[tokio::test]
    async fn write_below_quorum_fails() {
        let nodes = make_nodes(3);
        let targets = targets(&nodes);
        create_replicas(&targets, "vol-1", 64 * 1024, 1).await;
        let mut mixed = targets.clone();
        mixed[1].agent = Arc::new(FailingAgent {
            inner: Arc::clone(&targets[1].agent),
        });
        mixed[2].agent = Arc::new(FailingAgent {
            inner: Arc::clone(&targets[2].agent),
        });
        let source = StaticSource::new(route(mixed.clone(), 1));
        let metrics = Arc::new(Metrics::new());
        let backend = backend_with(source, mixed, 1, 1_000, Arc::clone(&metrics));

        let error = backend.write(0, &vec![1; 4096], false).await.unwrap_err();
        assert!(matches!(error, AppError::Unavailable(_)));
        assert!(
            metrics
                .render()
                .contains("ksp_nbd_quorum_failures_total{reason=\"write_below_quorum\"}")
        );
    }

    #[tokio::test]
    async fn quorum_timeout_returns_timeout() {
        let nodes = make_nodes(3);
        let targets = targets(&nodes);
        create_replicas(&targets, "vol-1", 64 * 1024, 1).await;
        let slow = targets
            .iter()
            .map(|target| {
                Arc::new(SlowAgent {
                    inner: Arc::clone(&target.agent),
                    delay: std::time::Duration::from_millis(200),
                }) as Arc<dyn AgentApi>
            })
            .collect::<Vec<_>>();
        let slow_targets = targets
            .iter()
            .zip(slow.iter())
            .map(|(target, agent)| ReplicaTarget {
                node_id: target.node_id.clone(),
                replica_id: target.replica_id.clone(),
                agent: Arc::clone(agent),
            })
            .collect::<Vec<_>>();
        let source = StaticSource::new(route(slow_targets.clone(), 1));
        let metrics = Arc::new(Metrics::new());
        let backend = backend_with(source, slow_targets, 1, 20, Arc::clone(&metrics));

        let started = std::time::Instant::now();
        let error = backend.write(0, &vec![1; 4096], false).await.unwrap_err();
        assert!(matches!(error, AppError::Timeout(_)));
        assert!(started.elapsed() < std::time::Duration::from_millis(500));
    }

    #[tokio::test]
    async fn flush_requires_a_quorum_of_healthy_agents() {
        let nodes = make_nodes(3);
        let targets = targets(&nodes);
        create_replicas(&targets, "vol-1", 64 * 1024, 1).await;
        let source = StaticSource::new(route(targets.clone(), 1));
        let metrics = Arc::new(Metrics::new());
        let backend = backend_with(source, targets.clone(), 1, 1_000, Arc::clone(&metrics));
        backend.flush().await.unwrap();

        let mut mixed = targets;
        let second = Arc::clone(&mixed[1].agent);
        let third = Arc::clone(&mixed[2].agent);
        mixed[1].agent = Arc::new(FailingHealthAgent { inner: second });
        mixed[2].agent = Arc::new(FailingHealthAgent { inner: third });
        let source = StaticSource::new(route(mixed.clone(), 1));
        let backend = backend_with(source, mixed, 1, 1_000, metrics);
        let error = backend.flush().await.unwrap_err();
        assert!(matches!(error, AppError::Unavailable(_)));
    }

    #[tokio::test]
    async fn range_and_alignment_are_checked() {
        let nodes = make_nodes(1);
        let targets = targets(&nodes);
        create_replicas(&targets, "vol-1", 64 * 1024, 1).await;
        let source = StaticSource::new(route(targets.clone(), 1));
        let backend = backend_with(source, targets, 1, 1_000, Arc::new(Metrics::new()));

        assert!(matches!(
            backend.read(1, 4096).await.unwrap_err(),
            AppError::InvalidArgument(_)
        ));
        assert!(matches!(
            backend.read(0, 0).await.unwrap_err(),
            AppError::InvalidArgument(_)
        ));
        assert!(matches!(
            backend
                .write(64 * 1024, &vec![0; 4096], false)
                .await
                .unwrap_err(),
            AppError::InvalidArgument(_)
        ));
    }

    #[tokio::test]
    async fn newer_epoch_is_refreshed_and_write_retried() {
        let nodes = make_nodes(3);
        let targets = targets(&nodes);
        create_replicas(&targets, "vol-1", 64 * 1024, 1).await;
        let source = StaticSource::new(route(targets.clone(), 1));
        let metrics = Arc::new(Metrics::new());
        let backend = backend_with(
            Arc::clone(&source),
            targets.clone(),
            1,
            1_000,
            Arc::clone(&metrics),
        );

        // First write populates the route cache at epoch 1.
        backend.write(0, &vec![1; 4096], false).await.unwrap();

        // A membership change fences replicas at epoch 2.
        for node in &nodes {
            node.service.engine().set_epoch("vol-1", 2).unwrap();
        }
        source.set_route(route(targets, 2)).await;

        // Cached epoch 1 is rejected; the backend refreshes, sees epoch 2 and
        // retries successfully.
        backend.write(0, &vec![2; 4096], false).await.unwrap();
        for node in &nodes {
            assert_eq!(
                node.service.engine().read("vol-1", 0, 4096).unwrap(),
                vec![2; 4096]
            );
        }
    }

    /// Wrapper that fails writes, for quorum testing.
    struct FailingAgent {
        inner: Arc<dyn AgentApi>,
    }

    /// Wrapper that reports unhealthy, for flush testing.
    struct FailingHealthAgent {
        inner: Arc<dyn AgentApi>,
    }

    /// Wrapper that delays every operation, for timeout testing.
    struct SlowAgent {
        inner: Arc<dyn AgentApi>,
        delay: std::time::Duration,
    }

    macro_rules! delegate {
        ($self:ident, $method:ident, $request:expr) => {
            $self.inner.$method($request).await
        };
    }

    #[async_trait]
    impl AgentApi for FailingAgent {
        async fn health(&self) -> Result<AgentHealthResponse, AppError> {
            self.inner.health().await
        }
        async fn get_inventory(&self) -> Result<NodeInventory, AppError> {
            self.inner.get_inventory().await
        }
        async fn create_replica(
            &self,
            request: CreateReplicaRequest,
        ) -> Result<ReplicaDescriptor, AppError> {
            delegate!(self, create_replica, request)
        }
        async fn delete_replica(
            &self,
            request: DeleteReplicaRequest,
        ) -> Result<DeleteReplicaResponse, AppError> {
            delegate!(self, delete_replica, request)
        }
        async fn expand_replica(
            &self,
            request: ExpandReplicaRequest,
        ) -> Result<ReplicaDescriptor, AppError> {
            delegate!(self, expand_replica, request)
        }
        async fn write_blocks(
            &self,
            _request: WriteBlocksRequest,
        ) -> Result<WriteBlocksResponse, AppError> {
            Err(AppError::Unavailable("injected write failure".into()))
        }
        async fn read_blocks(
            &self,
            request: ReadBlocksRequest,
        ) -> Result<ReadBlocksResponse, AppError> {
            delegate!(self, read_blocks, request)
        }
        async fn replica_status(
            &self,
            request: ReplicaStatusRequest,
        ) -> Result<ReplicaStatusResponse, AppError> {
            delegate!(self, replica_status, request)
        }
        async fn list_replicas(
            &self,
            request: ListReplicasRequest,
        ) -> Result<ListReplicasResponse, AppError> {
            delegate!(self, list_replicas, request)
        }
        async fn set_lease(
            &self,
            request: crate::proto::ksp::SetLeaseRequest,
        ) -> Result<crate::proto::ksp::SetLeaseResponse, AppError> {
            delegate!(self, set_lease, request)
        }
    }

    #[async_trait]
    impl AgentApi for FailingHealthAgent {
        async fn health(&self) -> Result<AgentHealthResponse, AppError> {
            Ok(AgentHealthResponse {
                healthy: false,
                node_name: "unhealthy".into(),
                version: String::new(),
                uptime_seconds: 0,
            })
        }
        async fn get_inventory(&self) -> Result<NodeInventory, AppError> {
            self.inner.get_inventory().await
        }
        async fn create_replica(
            &self,
            request: CreateReplicaRequest,
        ) -> Result<ReplicaDescriptor, AppError> {
            delegate!(self, create_replica, request)
        }
        async fn delete_replica(
            &self,
            request: DeleteReplicaRequest,
        ) -> Result<DeleteReplicaResponse, AppError> {
            delegate!(self, delete_replica, request)
        }
        async fn expand_replica(
            &self,
            request: ExpandReplicaRequest,
        ) -> Result<ReplicaDescriptor, AppError> {
            delegate!(self, expand_replica, request)
        }
        async fn write_blocks(
            &self,
            request: WriteBlocksRequest,
        ) -> Result<WriteBlocksResponse, AppError> {
            delegate!(self, write_blocks, request)
        }
        async fn read_blocks(
            &self,
            request: ReadBlocksRequest,
        ) -> Result<ReadBlocksResponse, AppError> {
            delegate!(self, read_blocks, request)
        }
        async fn replica_status(
            &self,
            request: ReplicaStatusRequest,
        ) -> Result<ReplicaStatusResponse, AppError> {
            delegate!(self, replica_status, request)
        }
        async fn list_replicas(
            &self,
            request: ListReplicasRequest,
        ) -> Result<ListReplicasResponse, AppError> {
            delegate!(self, list_replicas, request)
        }
        async fn set_lease(
            &self,
            request: crate::proto::ksp::SetLeaseRequest,
        ) -> Result<crate::proto::ksp::SetLeaseResponse, AppError> {
            delegate!(self, set_lease, request)
        }
    }

    #[async_trait]
    impl AgentApi for SlowAgent {
        async fn health(&self) -> Result<AgentHealthResponse, AppError> {
            tokio::time::sleep(self.delay).await;
            self.inner.health().await
        }
        async fn get_inventory(&self) -> Result<NodeInventory, AppError> {
            self.inner.get_inventory().await
        }
        async fn create_replica(
            &self,
            request: CreateReplicaRequest,
        ) -> Result<ReplicaDescriptor, AppError> {
            delegate!(self, create_replica, request)
        }
        async fn delete_replica(
            &self,
            request: DeleteReplicaRequest,
        ) -> Result<DeleteReplicaResponse, AppError> {
            delegate!(self, delete_replica, request)
        }
        async fn expand_replica(
            &self,
            request: ExpandReplicaRequest,
        ) -> Result<ReplicaDescriptor, AppError> {
            delegate!(self, expand_replica, request)
        }
        async fn write_blocks(
            &self,
            request: WriteBlocksRequest,
        ) -> Result<WriteBlocksResponse, AppError> {
            tokio::time::sleep(self.delay).await;
            self.inner.write_blocks(request).await
        }
        async fn read_blocks(
            &self,
            request: ReadBlocksRequest,
        ) -> Result<ReadBlocksResponse, AppError> {
            tokio::time::sleep(self.delay).await;
            self.inner.read_blocks(request).await
        }
        async fn replica_status(
            &self,
            request: ReplicaStatusRequest,
        ) -> Result<ReplicaStatusResponse, AppError> {
            delegate!(self, replica_status, request)
        }
        async fn list_replicas(
            &self,
            request: ListReplicasRequest,
        ) -> Result<ListReplicasResponse, AppError> {
            delegate!(self, list_replicas, request)
        }
        async fn set_lease(
            &self,
            request: crate::proto::ksp::SetLeaseRequest,
        ) -> Result<crate::proto::ksp::SetLeaseResponse, AppError> {
            delegate!(self, set_lease, request)
        }
    }
}
