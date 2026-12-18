//! End-to-end NBD data-path tests.
//!
//! These tests speak the real NBD wire protocol over a Unix socket pair, go
//! through the real `ReplicatedBlockBackend`, the real replication coordinator
//! and real engines on temporary directories. They do not need root or a
//! kernel NBD device; `tests/nbd_device.rs`-style kernel validation is out of
//! scope for this phase.
//!
//! Covered:
//! - WRITE with FUA, READ and FLUSH across three replicas;
//! - a write below quorum returns EIO;
//! - FLUSH below quorum returns EIO;
//! - a cached route is refreshed after an epoch change and the write retried;
//! - an abrupt client disconnect ends the session cleanly.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;

use kubernetes_storage::agent::AgentApi;
use kubernetes_storage::agent::api::InProcessAgent;
use kubernetes_storage::agent::service::AgentService;
use kubernetes_storage::controlplane::{ControlPlane, ControlPlaneConfig};
use kubernetes_storage::core::config::AppConfig;
use kubernetes_storage::core::domain::{AccessMode, VolumeSpec};
use kubernetes_storage::core::error::AppError;
use kubernetes_storage::core::ids::{NodeId, ReplicaId, VolumeId};
use kubernetes_storage::engine::{PoolEngine, PoolOptions};
use kubernetes_storage::nbd::protocol::{
    NBD_CMD_FLAG_FUA, NBD_CMD_FLUSH, NBD_CMD_READ, NBD_CMD_WRITE, NBD_ERR_EIO, NBD_REQUEST_MAGIC,
};
use kubernetes_storage::nbd::{
    BlockBackend, InProcessRouteSource, NbdServerConfig, ReplicatedBlockBackend, Reply, Request,
    RouteCache, SessionEnd, SessionSummary, VolumeRoute, VolumeRouteSource, serve_connection,
};
use kubernetes_storage::observability::Metrics;
use kubernetes_storage::proto::ksp::{CreateReplicaRequest, RegisterNodeRequest};
use kubernetes_storage::replication::{ReplicaTarget, ReplicationCoordinator};

const VOLUME_BYTES: u64 = 64 * 1024;
const BLOCK: u32 = 4096;

struct TestNode {
    _dir: tempfile::TempDir,
    service: Arc<AgentService>,
    agent: Arc<dyn AgentApi>,
}

fn make_node(name: &str) -> TestNode {
    let dir = tempfile::tempdir().unwrap();
    let pool_dir = dir.path().join("pool");
    let engine = Arc::new(
        PoolEngine::create(
            &pool_dir,
            PoolOptions {
                pool_id: format!("pool-{name}"),
                node_name: name.to_string(),
                capacity_bytes: 16 * 1024 * 1024,
                extent_size_bytes: 4 * 1024 * 1024,
            },
        )
        .unwrap(),
    );
    let config = AppConfig {
        node_name: name.to_string(),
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
}

fn targets(nodes: &[TestNode]) -> Vec<ReplicaTarget> {
    nodes
        .iter()
        .enumerate()
        .map(|(index, node)| ReplicaTarget {
            node_id: NodeId::new(format!("node-{index}")).unwrap(),
            replica_id: ReplicaId::new(format!("rep-{index}")).unwrap(),
            agent: Arc::clone(&node.agent),
        })
        .collect()
}

async fn create_replicas(targets: &[ReplicaTarget], volume: &str, size: u64, epoch: u64) {
    for target in targets {
        target
            .agent
            .create_replica(CreateReplicaRequest {
                volume_id: volume.to_string(),
                replica_id: target.replica_id.to_string(),
                size_bytes: size,
                epoch,
            })
            .await
            .unwrap();
    }
}

struct MutableRouteSource {
    route: RwLock<VolumeRoute>,
    calls: AtomicU64,
}

impl MutableRouteSource {
    fn new(route: VolumeRoute) -> Arc<Self> {
        Arc::new(Self {
            route: RwLock::new(route),
            calls: AtomicU64::new(0),
        })
    }

    async fn set_route(&self, route: VolumeRoute) {
        *self.route.write().await = route;
    }

    fn calls(&self) -> u64 {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl VolumeRouteSource for MutableRouteSource {
    async fn fetch_route(&self, volume_id: &str) -> Result<VolumeRoute, AppError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let route = self.route.read().await.clone();
        if route.volume_id.as_str() != volume_id {
            return Err(AppError::NotFound(format!("volume {volume_id} not found")));
        }
        Ok(route)
    }
}

async fn setup(
    node_count: usize,
    replica_count: usize,
    volume: &str,
    replication_factor: u32,
) -> (Vec<TestNode>, Vec<ReplicaTarget>, VolumeRoute) {
    let nodes = (0..node_count)
        .map(|i| make_node(&format!("node-{i}")))
        .collect::<Vec<_>>();
    let targets = targets(&nodes);
    create_replicas(&targets[..replica_count], volume, VOLUME_BYTES, 1).await;
    let route = VolumeRoute {
        volume_id: VolumeId::new(volume).unwrap(),
        epoch: 1,
        size_bytes: VOLUME_BYTES,
        replication_factor,
        targets: targets.clone(),
    };
    (nodes, targets, route)
}

fn backend(
    source: Arc<MutableRouteSource>,
    route: VolumeRoute,
    metrics: Arc<Metrics>,
    quorum_timeout: Duration,
) -> Arc<dyn BlockBackend> {
    backend_from(source, route, metrics, quorum_timeout)
}

fn backend_from(
    source: Arc<dyn VolumeRouteSource>,
    route: VolumeRoute,
    metrics: Arc<Metrics>,
    quorum_timeout: Duration,
) -> Arc<dyn BlockBackend> {
    let cache = Arc::new(RouteCache::new(
        source,
        Duration::from_secs(60),
        Duration::from_secs(2),
        Arc::clone(&metrics),
    ));
    let backend = ReplicatedBlockBackend::new(
        route.volume_id.clone(),
        route,
        cache,
        ReplicationCoordinator::new(Arc::clone(&metrics)),
        quorum_timeout,
        Arc::clone(&metrics),
    );
    Arc::new(backend)
}

struct RunningServer {
    client: tokio::net::UnixStream,
    task: tokio::task::JoinHandle<Result<SessionSummary, AppError>>,
}

fn start_server(backend: Arc<dyn BlockBackend>, metrics: Arc<Metrics>) -> RunningServer {
    let (client, server_stream) = tokio::net::UnixStream::pair().unwrap();
    let shutdown = CancellationToken::new();
    let task = tokio::spawn(serve_connection(
        server_stream,
        backend,
        NbdServerConfig {
            request_timeout: Duration::from_secs(2),
            max_request_bytes: 64 * 1024,
            shutdown_grace: Duration::from_secs(1),
        },
        metrics,
        shutdown,
    ));
    RunningServer { client, task }
}

async fn exchange(client: &mut tokio::net::UnixStream, request: &Request, payload: &[u8]) -> Reply {
    client.write_all(&request.encode()).await.unwrap();
    if !payload.is_empty() {
        client.write_all(payload).await.unwrap();
    }
    Reply::read_from(client).await.unwrap()
}

async fn read_blocks(
    client: &mut tokio::net::UnixStream,
    offset: u64,
    length: u32,
) -> (Reply, Vec<u8>) {
    let reply = exchange(
        client,
        &Request::new(NBD_CMD_READ, 0, [1; 8], offset, length),
        &[],
    )
    .await;
    let mut data = vec![0u8; length as usize];
    if reply.is_ok() {
        client.read_exact(&mut data).await.unwrap();
    }
    (reply, data)
}

fn pattern(seed: u8, length: usize) -> Vec<u8> {
    (0..length)
        .map(|index| seed.wrapping_add((index % 251) as u8))
        .collect()
}

#[tokio::test]
async fn nbd_write_read_flush_replicates_to_all_nodes() {
    let (nodes, _targets, route) = setup(3, 3, "vol-nbd-1", 3).await;
    let source = MutableRouteSource::new(route.clone());
    let metrics = Arc::new(Metrics::new());
    let backend = backend(source, route, Arc::clone(&metrics), Duration::from_secs(1));
    let mut server = start_server(backend, Arc::clone(&metrics));

    let payload = pattern(0x5a, BLOCK as usize);
    let reply = exchange(
        &mut server.client,
        &Request::new(NBD_CMD_WRITE, NBD_CMD_FLAG_FUA, [2; 8], 0, BLOCK),
        &payload,
    )
    .await;
    assert_eq!(reply.error, 0, "write should succeed");

    let (reply, data) = read_blocks(&mut server.client, 0, BLOCK).await;
    assert_eq!(reply.error, 0, "read should succeed");
    assert_eq!(data, payload);

    let reply = exchange(
        &mut server.client,
        &Request::new(NBD_CMD_FLUSH, 0, [3; 8], 0, 0),
        &[],
    )
    .await;
    assert_eq!(reply.error, 0, "flush should succeed");

    // Every replica really holds the data, not just the first responder.
    for node in &nodes {
        let stored = node
            .service
            .engine()
            .read("vol-nbd-1", 0, BLOCK as usize)
            .unwrap();
        assert_eq!(stored, payload);
    }

    let summary = {
        drop(server.client);
        server.task.await.unwrap().unwrap()
    };
    assert_eq!(summary.requests, 3);
    assert_eq!(summary.writes, 1);
    assert_eq!(summary.reads, 1);
    assert_eq!(summary.flushes, 1);
    assert_eq!(summary.end, Some(SessionEnd::ClientDisconnect));

    let rendered = metrics.render();
    assert!(rendered.contains("ksp_nbd_requests_total{op=\"write\",result=\"ok\"} 1"));
    assert!(rendered.contains("ksp_nbd_requests_total{op=\"read\",result=\"ok\"} 1"));
    assert!(rendered.contains("ksp_nbd_requests_total{op=\"flush\",result=\"ok\"} 1"));
    assert!(rendered.contains("ksp_nbd_request_duration_seconds"));
}

#[tokio::test]
async fn nbd_write_below_quorum_returns_eio() {
    // Only one of three replicas exists; RF 3 requires two acknowledgements.
    let (_nodes, _targets, route) = setup(3, 1, "vol-nbd-2", 3).await;
    let source = MutableRouteSource::new(route.clone());
    let metrics = Arc::new(Metrics::new());
    let backend = backend(source, route, Arc::clone(&metrics), Duration::from_secs(1));
    let mut server = start_server(backend, Arc::clone(&metrics));

    let reply = exchange(
        &mut server.client,
        &Request::new(NBD_CMD_WRITE, 0, [4; 8], 0, BLOCK),
        &vec![7u8; BLOCK as usize],
    )
    .await;
    assert_eq!(reply.error, NBD_ERR_EIO);
    assert_eq!(reply.handle, [4; 8]);

    drop(server.client);
    server.task.await.unwrap().unwrap();
    let rendered = metrics.render();
    assert!(rendered.contains("ksp_nbd_quorum_failures_total{reason=\"write_below_quorum\"}"));
    assert!(rendered.contains("ksp_nbd_requests_total{op=\"write\",result=\"error\"} 1"));
}

#[tokio::test]
async fn nbd_flush_below_quorum_returns_eio() {
    let (_nodes, targets, mut route) = setup(3, 1, "vol-nbd-3", 3).await;
    // Simulate the control plane filtering two offline replicas out of the
    // route: RF 3 needs two reachable targets, but only one is available.
    route.targets = targets[..1].to_vec();
    let source = MutableRouteSource::new(route.clone());
    let metrics = Arc::new(Metrics::new());
    let backend = backend(source, route, Arc::clone(&metrics), Duration::from_secs(1));
    let mut server = start_server(backend, Arc::clone(&metrics));

    let reply = exchange(
        &mut server.client,
        &Request::new(NBD_CMD_FLUSH, 0, [5; 8], 0, 0),
        &[],
    )
    .await;
    assert_eq!(reply.error, NBD_ERR_EIO);

    drop(server.client);
    server.task.await.unwrap().unwrap();
    assert!(
        metrics
            .render()
            .contains("ksp_nbd_quorum_failures_total{reason=\"flush_below_quorum\"}")
    );
}

#[tokio::test]
async fn nbd_refreshes_route_after_epoch_change_and_retries() {
    let (nodes, _targets, route) = setup(3, 3, "vol-nbd-4", 3).await;
    let source = MutableRouteSource::new(route.clone());
    let metrics = Arc::new(Metrics::new());
    let backend = backend(
        Arc::clone(&source),
        route.clone(),
        Arc::clone(&metrics),
        Duration::from_secs(1),
    );
    let mut server = start_server(backend, Arc::clone(&metrics));

    let first = pattern(0x11, BLOCK as usize);
    let reply = exchange(
        &mut server.client,
        &Request::new(NBD_CMD_WRITE, 0, [6; 8], 0, BLOCK),
        &first,
    )
    .await;
    assert_eq!(reply.error, 0);

    // A membership change fences every replica at a new epoch. The cached
    // route still says epoch 1, so the next write is rejected until the
    // backend refreshes the route.
    for node in &nodes {
        node.service
            .engine()
            .set_epoch("vol-nbd-4", 2)
            .expect("replica exists on every node");
    }
    let mut refreshed = route;
    refreshed.epoch = 2;
    source.set_route(refreshed).await;

    let second = pattern(0x22, BLOCK as usize);
    let started = std::time::Instant::now();
    let reply = exchange(
        &mut server.client,
        &Request::new(NBD_CMD_WRITE, 0, [7; 8], 0, BLOCK),
        &second,
    )
    .await;
    assert_eq!(reply.error, 0, "write should retry at the new epoch");
    assert!(started.elapsed() < Duration::from_secs(1));

    for node in &nodes {
        assert_eq!(
            node.service
                .engine()
                .read("vol-nbd-4", 0, BLOCK as usize)
                .unwrap(),
            second
        );
    }
    assert!(source.calls() >= 2, "route should have been refreshed");
    assert!(
        metrics
            .render()
            .contains("ksp_nbd_quorum_failures_total{reason=\"write_below_quorum\"}")
    );

    drop(server.client);
    server.task.await.unwrap().unwrap();
}

#[tokio::test]
async fn nbd_abrupt_disconnect_cleans_up_the_session() {
    let (_nodes, _targets, route) = setup(1, 1, "vol-nbd-5", 1).await;
    let source = MutableRouteSource::new(route.clone());
    let metrics = Arc::new(Metrics::new());
    let backend = backend(source, route, metrics, Duration::from_secs(1));
    let mut server = start_server(backend, Arc::new(Metrics::new()));

    // Only the first four bytes of a request header, then disconnect.
    server
        .client
        .write_all(&NBD_REQUEST_MAGIC.to_be_bytes())
        .await
        .unwrap();
    server.client.write_all(&[0u8; 4]).await.unwrap();
    let RunningServer { client, task } = server;
    drop(client);

    let summary = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(summary.end, Some(SessionEnd::ClientDisconnect));
    assert_eq!(summary.requests, 0);
}

#[tokio::test]
async fn nbd_uses_control_plane_route_and_replicates() {
    let nodes = (0..3)
        .map(|index| make_node(&format!("node-{index}")))
        .collect::<Vec<_>>();
    let metrics = Arc::new(Metrics::new());
    let control = Arc::new(
        ControlPlane::new(None, ControlPlaneConfig::default(), Arc::clone(&metrics)).unwrap(),
    );

    let mut agents = Vec::new();
    for (index, node) in nodes.iter().enumerate() {
        let node_id = NodeId::new(format!("node-{index}")).unwrap();
        control
            .register_node(RegisterNodeRequest {
                node_name: node_id.to_string(),
                address: "inproc://test".into(),
                inventory: None,
                storage_capacity_bytes: 16 * 1024 * 1024,
                pool_dir: String::new(),
                host: String::new(),
                rack: String::new(),
                availability_zone: String::new(),
            })
            .await
            .unwrap();
        let agent: Arc<dyn AgentApi> = Arc::clone(&node.agent);
        control.register_agent(node_id.clone(), Arc::clone(&agent));
        agents.push((node_id, agent));
    }

    let volume = control
        .create_volume(
            "nbd-cp",
            VolumeSpec {
                size_bytes: 2 * 1024 * 1024,
                replication_factor: 3,
                storage_class: "standard".into(),
                access_mode: AccessMode::SingleNodeWriter,
                filesystem_type: "ext4".into(),
                allowed_nodes: Vec::new(),
            },
        )
        .await
        .unwrap();

    // Resolve the route through the real control-plane method and the
    // in-process source, then run block I/O over the real NBD protocol.
    let source = Arc::new(InProcessRouteSource::new(Arc::clone(&control), agents));
    let route = source.fetch_route(volume.id.as_str()).await.unwrap();
    assert_eq!(route.targets.len(), 3);
    assert_eq!(route.epoch, volume.epoch);
    assert_eq!(route.size_bytes, 2 * 1024 * 1024);

    let backend = backend_from(source, route, Arc::clone(&metrics), Duration::from_secs(1));
    let mut server = start_server(backend, Arc::clone(&metrics));
    let payload = pattern(0x44, BLOCK as usize);
    let reply = exchange(
        &mut server.client,
        &Request::new(NBD_CMD_WRITE, 0, [8; 8], 0, BLOCK),
        &payload,
    )
    .await;
    assert_eq!(reply.error, 0);

    let (reply, data) = read_blocks(&mut server.client, 0, BLOCK).await;
    assert_eq!(reply.error, 0);
    assert_eq!(data, payload);
    for node in &nodes {
        assert_eq!(
            node.service
                .engine()
                .read(volume.id.as_str(), 0, BLOCK as usize)
                .unwrap(),
            payload
        );
    }

    drop(server.client);
    server.task.await.unwrap().unwrap();
}
