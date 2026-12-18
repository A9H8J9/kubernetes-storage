//! Step 2.5 end-to-end failure recovery tests.
//!
//! These tests combine the control plane, in-process node agents, the
//! lease-aware replicated NBD backend and the real NBD wire protocol. Node
//! failures are simulated by switching an in-process agent transport to fail
//! and stopping its heartbeats. No host disks or kernel NBD devices are used.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_util::sync::CancellationToken;

use kubernetes_storage::agent::AgentApi;
use kubernetes_storage::agent::api::InProcessAgent;
use kubernetes_storage::agent::service::AgentService;
use kubernetes_storage::controlplane::{ControlPlane, ControlPlaneConfig};
use kubernetes_storage::core::config::AppConfig;
use kubernetes_storage::core::domain::{AccessMode, MIB, VolumeSpec};
use kubernetes_storage::core::error::AppError;
use kubernetes_storage::core::ids::{NodeId, VolumeId};
use kubernetes_storage::engine::{PoolEngine, PoolOptions};
use kubernetes_storage::nbd::backend::{BlockBackend, ReplicatedBlockBackend, errno_for};
use kubernetes_storage::nbd::protocol::{
    NBD_CMD_FLAG_FUA, NBD_CMD_FLUSH, NBD_CMD_READ, NBD_CMD_WRITE, NBD_ERR_EIO, Request,
};
use kubernetes_storage::nbd::route::{InProcessRouteSource, RouteCache, VolumeRouteSource};
use kubernetes_storage::nbd::{NbdServerConfig, Reply, SessionSummary, serve_connection};
use kubernetes_storage::observability::Metrics;
use kubernetes_storage::proto::ksp::{
    AgentHealthResponse, CreateReplicaRequest, DeleteReplicaRequest, DeleteReplicaResponse,
    ExpandReplicaRequest, HeartbeatRequest, ListReplicasRequest, ListReplicasResponse,
    NodeInventory, ReadBlocksRequest, ReadBlocksResponse, RegisterNodeRequest, ReplicaDescriptor,
    ReplicaStatusRequest, ReplicaStatusResponse, SetLeaseRequest, SetLeaseResponse,
    WriteBlocksRequest, WriteBlocksResponse,
};
use kubernetes_storage::replication::{
    InProcessLeaseProvider, LeaseProvider, ReplicationCoordinator,
};

const BLOCK: u32 = 4096;

/// Agent transport wrapper that can simulate a stopped node process.
struct SwitchableAgent {
    inner: Arc<dyn AgentApi>,
    down: AtomicBool,
}

impl SwitchableAgent {
    fn new(inner: Arc<dyn AgentApi>) -> Self {
        Self {
            inner,
            down: AtomicBool::new(false),
        }
    }

    fn set_down(&self, down: bool) {
        self.down.store(down, Ordering::SeqCst);
    }

    fn is_down(&self) -> bool {
        self.down.load(Ordering::SeqCst)
    }
}

macro_rules! delegate_or_down {
    ($self:ident, $method:ident, $request:expr) => {{
        if $self.is_down() {
            Err(AppError::Unavailable("simulated node failure".into()))
        } else {
            $self.inner.$method($request).await
        }
    }};
}

#[async_trait]
impl AgentApi for SwitchableAgent {
    async fn health(&self) -> Result<AgentHealthResponse, AppError> {
        if self.is_down() {
            return Err(AppError::Unavailable("simulated node failure".into()));
        }
        self.inner.health().await
    }
    async fn get_inventory(&self) -> Result<NodeInventory, AppError> {
        if self.is_down() {
            return Err(AppError::Unavailable("simulated node failure".into()));
        }
        self.inner.get_inventory().await
    }
    async fn create_replica(
        &self,
        request: CreateReplicaRequest,
    ) -> Result<ReplicaDescriptor, AppError> {
        delegate_or_down!(self, create_replica, request)
    }
    async fn delete_replica(
        &self,
        request: DeleteReplicaRequest,
    ) -> Result<DeleteReplicaResponse, AppError> {
        delegate_or_down!(self, delete_replica, request)
    }
    async fn expand_replica(
        &self,
        request: ExpandReplicaRequest,
    ) -> Result<ReplicaDescriptor, AppError> {
        delegate_or_down!(self, expand_replica, request)
    }
    async fn write_blocks(
        &self,
        request: WriteBlocksRequest,
    ) -> Result<WriteBlocksResponse, AppError> {
        delegate_or_down!(self, write_blocks, request)
    }
    async fn read_blocks(
        &self,
        request: ReadBlocksRequest,
    ) -> Result<ReadBlocksResponse, AppError> {
        delegate_or_down!(self, read_blocks, request)
    }
    async fn replica_status(
        &self,
        request: ReplicaStatusRequest,
    ) -> Result<ReplicaStatusResponse, AppError> {
        delegate_or_down!(self, replica_status, request)
    }
    async fn list_replicas(
        &self,
        request: ListReplicasRequest,
    ) -> Result<ListReplicasResponse, AppError> {
        delegate_or_down!(self, list_replicas, request)
    }
    async fn set_lease(&self, request: SetLeaseRequest) -> Result<SetLeaseResponse, AppError> {
        delegate_or_down!(self, set_lease, request)
    }
}

struct TestNode {
    name: String,
    zone: String,
    _dir: tempfile::TempDir,
    service: Arc<AgentService>,
    switch: Arc<SwitchableAgent>,
}

fn make_node(name: &str, zone: &str) -> TestNode {
    let dir = tempfile::tempdir().unwrap();
    let pool_dir = dir.path().join("pool");
    let engine = Arc::new(
        PoolEngine::create(
            &pool_dir,
            PoolOptions {
                pool_id: format!("pool-{name}"),
                node_name: name.to_string(),
                capacity_bytes: 16 * MIB,
                extent_size_bytes: 4 * MIB,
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
    let inner: Arc<dyn AgentApi> = Arc::new(InProcessAgent::new(Arc::clone(&service)));
    TestNode {
        name: name.to_string(),
        zone: zone.to_string(),
        _dir: dir,
        service,
        switch: Arc::new(SwitchableAgent::new(inner)),
    }
}

fn spec(rf: u32) -> VolumeSpec {
    VolumeSpec {
        size_bytes: 2 * MIB,
        replication_factor: rf,
        storage_class: "standard".into(),
        access_mode: AccessMode::SingleNodeWriter,
        filesystem_type: "ext4".into(),
        allowed_nodes: Vec::new(),
    }
}

async fn register(control: &ControlPlane, node: &TestNode) {
    control
        .register_node(RegisterNodeRequest {
            node_name: node.name.clone(),
            address: "inproc://test".into(),
            inventory: None,
            storage_capacity_bytes: 16 * MIB,
            pool_dir: String::new(),
            host: format!("host-{}", node.name),
            rack: format!("rack-{}", node.zone),
            availability_zone: node.zone.clone(),
        })
        .await
        .unwrap();
    control.register_agent(
        NodeId::new(node.name.clone()).unwrap(),
        Arc::clone(&node.switch) as Arc<dyn AgentApi>,
    );
}

struct Cluster {
    nodes: Vec<TestNode>,
    control: Arc<ControlPlane>,
}

async fn cluster(zones: &[&str], node_timeout_ms: i64, lease_ttl_ms: u64) -> Cluster {
    let nodes: Vec<TestNode> = zones
        .iter()
        .enumerate()
        .map(|(index, zone)| make_node(&format!("node-{index}"), zone))
        .collect();
    let control = Arc::new(
        ControlPlane::new(
            None,
            ControlPlaneConfig {
                node_timeout_ms,
                lease_ttl_ms,
                ..Default::default()
            },
            Arc::new(Metrics::new()),
        )
        .unwrap(),
    );
    for node in &nodes {
        register(&control, node).await;
    }
    Cluster { nodes, control }
}

impl Cluster {
    fn node(&self, name: &str) -> &TestNode {
        self.nodes
            .iter()
            .find(|node| node.name == name)
            .expect("node exists")
    }

    fn agents(&self) -> Vec<(NodeId, Arc<dyn AgentApi>)> {
        self.nodes
            .iter()
            .map(|node| {
                (
                    NodeId::new(node.name.clone()).unwrap(),
                    Arc::clone(&node.switch) as Arc<dyn AgentApi>,
                )
            })
            .collect()
    }

    async fn heartbeat(&self, name: &str) {
        self.control
            .heartbeat(HeartbeatRequest {
                node_name: name.to_string(),
                observed_epoch: 0,
                replicas: Vec::new(),
            })
            .await
            .unwrap();
    }

    async fn heartbeat_others(&self, dead: &str) {
        for node in &self.nodes {
            if node.name != dead {
                self.heartbeat(&node.name).await;
            }
        }
    }

    async fn leased_backend(
        &self,
        volume_id: &str,
        node_name: &str,
        renew_interval: Duration,
    ) -> Arc<dyn BlockBackend> {
        let source = Arc::new(InProcessRouteSource::new(
            Arc::clone(&self.control),
            self.agents(),
        ));
        let route = source.fetch_route(volume_id).await.unwrap();
        let metrics = Arc::new(Metrics::new());
        let cache = Arc::new(RouteCache::new(
            source,
            Duration::from_secs(60),
            Duration::from_secs(2),
            Arc::clone(&metrics),
        ));
        let provider: Arc<dyn LeaseProvider> =
            Arc::new(InProcessLeaseProvider::new(Arc::clone(&self.control)));
        let backend = ReplicatedBlockBackend::new(
            VolumeId::new(volume_id).unwrap(),
            route,
            cache,
            ReplicationCoordinator::new(Arc::clone(&metrics)),
            Duration::from_secs(1),
            Arc::clone(&metrics),
        )
        .with_lease_provider(provider, node_name, renew_interval);
        Arc::new(backend)
    }
}

struct RunningServer {
    client: tokio::net::UnixStream,
    task: tokio::task::JoinHandle<Result<SessionSummary, AppError>>,
}

fn start_server(backend: Arc<dyn BlockBackend>) -> RunningServer {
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
        Arc::new(Metrics::new()),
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

async fn nbd_write(
    client: &mut tokio::net::UnixStream,
    handle: u8,
    offset: u64,
    data: &[u8],
) -> Reply {
    exchange(
        client,
        &Request::new(
            NBD_CMD_WRITE,
            NBD_CMD_FLAG_FUA,
            [handle; 8],
            offset,
            data.len() as u32,
        ),
        data,
    )
    .await
}

async fn nbd_read(
    client: &mut tokio::net::UnixStream,
    handle: u8,
    offset: u64,
    length: u32,
) -> (Reply, Vec<u8>) {
    let reply = exchange(
        client,
        &Request::new(NBD_CMD_READ, 0, [handle; 8], offset, length),
        &[],
    )
    .await;
    let mut data = vec![0u8; length as usize];
    if reply.is_ok() {
        client.read_exact(&mut data).await.unwrap();
    }
    (reply, data)
}

async fn nbd_flush(client: &mut tokio::net::UnixStream, handle: u8) -> Reply {
    exchange(
        client,
        &Request::new(NBD_CMD_FLUSH, 0, [handle; 8], 0, 0),
        &[],
    )
    .await
}

fn pattern(seed: u8, length: usize) -> Vec<u8> {
    (0..length)
        .map(|index| seed.wrapping_add((index % 251) as u8))
        .collect()
}

fn replica_node_ids(volume: &kubernetes_storage::core::domain::Volume) -> Vec<String> {
    volume
        .replicas
        .iter()
        .map(|replica| replica.node_id.to_string())
        .collect()
}

// ---------------------------------------------------------------------------
// 1. Volume creation with replication and failure-domain placement
// ---------------------------------------------------------------------------

#[tokio::test]
async fn volume_creation_places_replicas_across_domains_and_nbd_replicates() {
    let cluster = cluster(&["az-a", "az-b", "az-c", "az-a"], 1_000, 5_000).await;
    let volume = cluster
        .control
        .create_volume("e2e-data", spec(3))
        .await
        .unwrap();
    assert_eq!(volume.replicas.len(), 3);
    let zones: std::collections::HashSet<String> = volume
        .replicas
        .iter()
        .map(|replica| cluster.node(replica.node_id.as_str()).zone.clone())
        .collect();
    assert_eq!(zones.len(), 3, "replicas must be in distinct zones");

    let backend = cluster
        .leased_backend(volume.id.as_str(), "node-0", Duration::from_millis(50))
        .await;
    let mut server = start_server(backend);
    let data = pattern(0x21, BLOCK as usize);
    let reply = nbd_write(&mut server.client, 1, 0, &data).await;
    assert_eq!(reply.error, 0);
    let (reply, read) = nbd_read(&mut server.client, 2, 0, BLOCK).await;
    assert_eq!(reply.error, 0);
    assert_eq!(read, data);
    let reply = nbd_flush(&mut server.client, 3).await;
    assert_eq!(reply.error, 0);

    for replica in &volume.replicas {
        let node = cluster.node(replica.node_id.as_str());
        assert_eq!(
            node.service
                .engine()
                .read(volume.id.as_str(), 0, BLOCK as usize)
                .unwrap(),
            data
        );
    }
    drop(server.client);
    server.task.await.unwrap().unwrap();
}

// ---------------------------------------------------------------------------
// 2. Node failure detection and availability on surviving nodes
// ---------------------------------------------------------------------------

#[tokio::test]
async fn node_failure_is_detected_and_volume_stays_available() {
    let cluster = cluster(&["az-a", "az-b", "az-c"], 20, 5_000).await;
    let volume = cluster
        .control
        .create_volume("e2e-failure", spec(3))
        .await
        .unwrap();
    let backend = cluster
        .leased_backend(volume.id.as_str(), "node-0", Duration::from_millis(50))
        .await;
    let mut server = start_server(backend);
    let first = pattern(0x31, BLOCK as usize);
    assert_eq!(nbd_write(&mut server.client, 1, 0, &first).await.error, 0);

    // Kill one replica node: stop its agent and its heartbeats.
    let dead = replica_node_ids(&volume)[0].clone();
    cluster.node(&dead).switch.set_down(true);
    tokio::time::sleep(Duration::from_millis(40)).await;
    cluster.heartbeat_others(&dead).await;
    let report = cluster.control.reconcile().await.unwrap();
    assert!(report.nodes_marked_offline >= 1);
    assert!(report.replicas_marked_offline >= 1);
    let degraded = cluster
        .control
        .get_volume(volume.id.as_str())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(degraded.healthy_replicas(), 2);
    assert_eq!(
        degraded.status,
        kubernetes_storage::core::domain::VolumeStatus::Degraded
    );

    // Reads and writes still work on the surviving quorum.
    let (reply, read) = nbd_read(&mut server.client, 2, 0, BLOCK).await;
    assert_eq!(reply.error, 0);
    assert_eq!(read, first);
    let second = pattern(0x32, BLOCK as usize);
    assert_eq!(nbd_write(&mut server.client, 3, 0, &second).await.error, 0);
    let (reply, read) = nbd_read(&mut server.client, 4, 0, BLOCK).await;
    assert_eq!(reply.error, 0);
    assert_eq!(read, second);
    for node in &cluster.nodes {
        if node.name != dead {
            assert_eq!(
                node.service
                    .engine()
                    .read(volume.id.as_str(), 0, BLOCK as usize)
                    .unwrap(),
                second
            );
        }
    }
    drop(server.client);
    server.task.await.unwrap().unwrap();
}

// ---------------------------------------------------------------------------
// 3. Data integrity: quorum read never returns stale data
// ---------------------------------------------------------------------------

#[tokio::test]
async fn quorum_read_after_failure_returns_committed_data_without_stale() {
    let cluster = cluster(&["az-a", "az-b", "az-c"], 1_000, 5_000).await;
    let volume = cluster
        .control
        .create_volume("e2e-integrity", spec(3))
        .await
        .unwrap();
    let backend = cluster
        .leased_backend(volume.id.as_str(), "node-0", Duration::from_millis(50))
        .await;
    let mut server = start_server(backend);
    let committed = pattern(0x41, BLOCK as usize);
    assert_eq!(
        nbd_write(&mut server.client, 1, 0, &committed).await.error,
        0
    );

    // Make one replica stale by overwriting its data directly, leaving the
    // committed sequence unchanged.
    let stale_node = cluster.node(&replica_node_ids(&volume)[0]);
    stale_node
        .service
        .engine()
        .write(volume.id.as_str(), 0, &pattern(0x99, BLOCK as usize))
        .unwrap();

    let (reply, read) = nbd_read(&mut server.client, 2, 0, BLOCK).await;
    assert_eq!(reply.error, 0);
    assert_eq!(read, committed, "quorum read must return committed data");

    // Kill the stale replica entirely; the two healthy replicas still agree.
    stale_node.switch.set_down(true);
    let (reply, read) = nbd_read(&mut server.client, 3, 0, BLOCK).await;
    assert_eq!(reply.error, 0);
    assert_eq!(read, committed);
    drop(server.client);
    server.task.await.unwrap().unwrap();
}

// ---------------------------------------------------------------------------
// 4. Recovery and rebuild after node return
// ---------------------------------------------------------------------------

#[tokio::test]
async fn failed_node_returns_and_replica_rebuilds_with_fence_and_sequence() {
    let cluster = cluster(&["az-a", "az-b", "az-c"], 20, 5_000).await;
    let volume = cluster
        .control
        .create_volume("e2e-rebuild", spec(3))
        .await
        .unwrap();
    let backend = cluster
        .leased_backend(volume.id.as_str(), "node-0", Duration::from_millis(50))
        .await;
    let mut server = start_server(backend);
    let data = pattern(0x51, BLOCK as usize);
    assert_eq!(nbd_write(&mut server.client, 1, 0, &data).await.error, 0);
    drop(server.client);
    server.task.await.unwrap().unwrap();

    // Release the lease so the rebuild is allowed and the old writer is
    // fenced at a new epoch.
    let lease = cluster
        .control
        .get_lease(volume.id.as_str())
        .await
        .unwrap()
        .unwrap();
    cluster
        .control
        .release_lease(volume.id.as_str(), &lease.owner_node, &lease.lease_id)
        .await
        .unwrap();
    let fenced_epoch = cluster
        .control
        .get_volume(volume.id.as_str())
        .await
        .unwrap()
        .unwrap()
        .epoch;

    // Kill one replica node and let the heartbeat timeout mark it offline.
    let dead = replica_node_ids(&volume)[0].clone();
    cluster.node(&dead).switch.set_down(true);
    tokio::time::sleep(Duration::from_millis(40)).await;
    cluster.heartbeat_others(&dead).await;
    let report = cluster.control.reconcile().await.unwrap();
    assert!(report.nodes_marked_offline >= 1);
    assert_eq!(
        report.replicas_rebuilt, 0,
        "no spare node while dead node is offline"
    );
    let degraded = cluster
        .control
        .get_volume(volume.id.as_str())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(degraded.healthy_replicas(), 2);

    // Restart the failed node: its agent answers and it sends a heartbeat.
    cluster.node(&dead).switch.set_down(false);
    for node in &cluster.nodes {
        cluster.heartbeat(&node.name).await;
    }
    let nodes = cluster.control.list_nodes().await.unwrap();
    let returned = nodes.iter().find(|node| node.id.as_str() == dead).unwrap();
    assert_eq!(
        returned.status,
        kubernetes_storage::core::domain::NodeStatus::Ready
    );

    // Reconcile rebuilds the replica on the returned node from a healthy
    // source, at a new epoch with the sequence space reset.
    let report = cluster.control.reconcile().await.unwrap();
    assert_eq!(report.replicas_rebuilt, 1, "errors: {:?}", report.errors);
    assert_eq!(report.volumes_recovered, 1);
    let recovered = cluster
        .control
        .get_volume(volume.id.as_str())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(recovered.healthy_replicas(), 3);
    assert!(recovered.epoch > fenced_epoch);
    for replica in &recovered.replicas {
        assert_eq!(replica.epoch, recovered.epoch);
        let node = cluster.node(replica.node_id.as_str());
        assert_eq!(
            node.service
                .engine()
                .read(volume.id.as_str(), 0, BLOCK as usize)
                .unwrap(),
            data
        );
        assert_eq!(
            node.service
                .engine()
                .commit_state(volume.id.as_str())
                .unwrap(),
            (recovered.epoch, 0)
        );
    }

    // The old lease token is fenced at the replicas.
    let response = cluster
        .node(&dead)
        .switch
        .write_blocks(WriteBlocksRequest {
            volume_id: volume.id.to_string(),
            replica_id: recovered.replicas[0].id.to_string(),
            epoch: lease.epoch,
            offset: 0,
            data: vec![0u8; BLOCK as usize],
            seq: 1,
            request_id: "old-lease".into(),
            owner_node: lease.owner_node.clone(),
            lease_id: lease.lease_id.clone(),
            fencing_token: lease.fencing_token.clone(),
        })
        .await
        .unwrap();
    assert!(!response.ok);
    assert!(response.stale_epoch);
}

// ---------------------------------------------------------------------------
// 5. Lease transfer after owner failure
// ---------------------------------------------------------------------------

#[tokio::test]
async fn lease_transfer_after_owner_failure_fences_old_owner() {
    let cluster = cluster(&["az-a", "az-b", "az-c"], 1_000, 80).await;
    let volume = cluster
        .control
        .create_volume("e2e-lease", spec(3))
        .await
        .unwrap();
    // The old owner uses a long renewal interval, so its lease expires after
    // the simulated owner failure.
    let old_backend = cluster
        .leased_backend(volume.id.as_str(), "node-0", Duration::from_secs(10))
        .await;
    let old_data = pattern(0x61, BLOCK as usize);
    old_backend.write(0, &old_data, true).await.unwrap();
    let old_lease = cluster
        .control
        .get_lease(volume.id.as_str())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(old_lease.owner_node, "node-0");

    // Owner failure: no renewals. The lease expires.
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(
        cluster
            .control
            .get_lease(volume.id.as_str())
            .await
            .unwrap()
            .is_none()
    );

    // A new owner acquires the lease at a higher epoch and writes through NBD.
    let new_backend = cluster
        .leased_backend(volume.id.as_str(), "node-1", Duration::from_millis(20))
        .await;
    let mut server = start_server(Arc::clone(&new_backend));
    let new_data = pattern(0x62, BLOCK as usize);
    assert_eq!(
        nbd_write(&mut server.client, 1, 0, &new_data).await.error,
        0
    );
    let (reply, read) = nbd_read(&mut server.client, 2, 0, BLOCK).await;
    assert_eq!(reply.error, 0);
    assert_eq!(read, new_data);
    let new_lease = cluster
        .control
        .get_lease(volume.id.as_str())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(new_lease.owner_node, "node-1");
    assert!(new_lease.epoch > old_lease.epoch);

    // The old owner cannot write after lease loss.
    let error = old_backend
        .write(0, &vec![0u8; BLOCK as usize], false)
        .await
        .unwrap_err();
    assert_eq!(errno_for(&error), NBD_ERR_EIO);
    assert_eq!(new_backend.read(0, BLOCK as usize).await.unwrap(), new_data);
    drop(server.client);
    server.task.await.unwrap().unwrap();
}

// ---------------------------------------------------------------------------
// 6. Lease renewal keeps the owner writable
// ---------------------------------------------------------------------------

#[tokio::test]
async fn lease_renewal_keeps_owner_writable_past_ttl() {
    let cluster = cluster(&["az-a", "az-b", "az-c"], 1_000, 80).await;
    let volume = cluster
        .control
        .create_volume("e2e-renew", spec(3))
        .await
        .unwrap();
    let backend = cluster
        .leased_backend(volume.id.as_str(), "node-0", Duration::from_millis(20))
        .await;
    backend
        .write(0, &pattern(0x71, BLOCK as usize), false)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(140)).await;
    let second = pattern(0x72, BLOCK as usize);
    backend.write(0, &second, true).await.unwrap();
    assert_eq!(backend.read(0, BLOCK as usize).await.unwrap(), second);
    let lease = cluster
        .control
        .get_lease(volume.id.as_str())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lease.owner_node, "node-0");
}

// ---------------------------------------------------------------------------
// 7. Quorum loss returns EIO
// ---------------------------------------------------------------------------

#[tokio::test]
async fn quorum_loss_returns_eio_for_writes_and_reads() {
    let cluster = cluster(&["az-a", "az-b", "az-c"], 1_000, 5_000).await;
    let volume = cluster
        .control
        .create_volume("e2e-quorum", spec(3))
        .await
        .unwrap();
    let backend = cluster
        .leased_backend(volume.id.as_str(), "node-0", Duration::from_millis(50))
        .await;
    let mut server = start_server(backend);
    assert_eq!(
        nbd_write(&mut server.client, 1, 0, &pattern(0x81, BLOCK as usize))
            .await
            .error,
        0
    );

    // Kill two of the three replicas: no quorum remains.
    let replicas = replica_node_ids(&volume);
    cluster.node(&replicas[1]).switch.set_down(true);
    cluster.node(&replicas[2]).switch.set_down(true);

    let reply = nbd_write(&mut server.client, 2, 0, &pattern(0x82, BLOCK as usize)).await;
    assert_eq!(reply.error, NBD_ERR_EIO);
    let (reply, _) = nbd_read(&mut server.client, 3, 0, BLOCK).await;
    assert_eq!(reply.error, NBD_ERR_EIO);
    let reply = nbd_flush(&mut server.client, 4).await;
    assert_eq!(reply.error, NBD_ERR_EIO);
    drop(server.client);
    server.task.await.unwrap().unwrap();
}

// ---------------------------------------------------------------------------
// 8. Node return detection
// ---------------------------------------------------------------------------

#[tokio::test]
async fn node_return_is_detected_by_heartbeat() {
    let cluster = cluster(&["az-a", "az-b", "az-c"], 20, 5_000).await;
    let _volume = cluster
        .control
        .create_volume("e2e-return", spec(3))
        .await
        .unwrap();
    let dead = "node-0";
    cluster.node(dead).switch.set_down(true);
    tokio::time::sleep(Duration::from_millis(40)).await;
    cluster.heartbeat_others(dead).await;
    cluster.control.reconcile().await.unwrap();
    let offline = cluster
        .control
        .list_nodes()
        .await
        .unwrap()
        .into_iter()
        .find(|node| node.id.as_str() == dead)
        .unwrap();
    assert_eq!(
        offline.status,
        kubernetes_storage::core::domain::NodeStatus::Offline
    );

    cluster.node(dead).switch.set_down(false);
    cluster.heartbeat(dead).await;
    let online = cluster
        .control
        .list_nodes()
        .await
        .unwrap()
        .into_iter()
        .find(|node| node.id.as_str() == dead)
        .unwrap();
    assert_eq!(
        online.status,
        kubernetes_storage::core::domain::NodeStatus::Ready
    );
}
