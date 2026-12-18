//! Control plane core: node registry, volume lifecycle, health monitoring and
//! replica recovery.

use std::collections::{BTreeMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::agent::AgentApi;
use crate::autopilot::actions::AutopilotActionExecutor;
use crate::autopilot::engine::{AutopilotEngine, AutopilotEngineSettings, EvaluationReport};
use crate::autopilot::metrics::{
    ResourceSnapshot, pool_snapshot, snapshots_from_state, volume_snapshot,
};
use crate::autopilot::rule::AutopilotRule;
use crate::autopilot::safety::SafetyPolicy;
use crate::controlplane::convert::{node_to_summary, volume_to_proto};
use crate::controlplane::metrics::{
    MetricStore, collect_metrics, node_response_samples, sync_state_metrics,
};
use crate::controlplane::scheduler::PlacementEngine;
use crate::controlplane::state::{
    ClusterState, SnapshotGroup, SnapshotGroupEntry, SnapshotInfo, StateStore,
};
use crate::core::domain::{
    MIB, NodeStatus, Replica, ReplicaStatus, StorageNode, Volume, VolumeRouteInfo,
    VolumeRouteReplicaInfo, VolumeSpec, VolumeStatus, validate_volume_spec,
};
use crate::core::error::AppError;
use crate::core::health::{Condition, now_ms};
use crate::core::ids::{NodeId, ReplicaId, VolumeId};
use crate::observability::Metrics;
use crate::observability::http::{HttpProvider, names};
use crate::proto::ksp::{
    AutopilotRule as ProtoAutopilotRule, CloneReplicaRequest, ClusterStatusResponse,
    CreateReplicaRequest, DeleteReplicaRequest, ExecuteAutopilotActionRequest,
    ExecuteAutopilotActionResponse, ExpandReplicaRequest, GetAutopilotHistoryRequest,
    GetAutopilotHistoryResponse, GetAutopilotRulesResponse, GetMetricsResponse,
    GetNodeMetricsRequest, GetNodeMetricsResponse, HeartbeatRequest, HeartbeatResponse, MetricData,
    MetricQuery, RegisterNodeRequest, RegisterNodeResponse, RollbackExpandReplicaRequest,
};
use crate::replication::lease::VolumeLease;
use crate::replication::{ReplicaTarget, ReplicationCoordinator, WriteOutcome};

#[derive(Debug, Clone)]
pub struct ControlPlaneConfig {
    pub node_timeout_ms: i64,
    pub default_replication_factor: u32,
    pub default_storage_class: String,
    pub heartbeat_interval_ms: u64,
    /// Shared token used by gRPC agent transports created for new nodes.
    pub auth_token: Option<String>,
    /// Lifetime of a volume lease granted to a writer node.
    pub lease_ttl_ms: u64,
    /// Opt-in snapshots, clones and group snapshots.
    pub enable_snapshots: bool,
    /// Opt-in Phase 4 intelligent automation. Disabled by default.
    pub enable_autopilot: bool,
    /// Record actions without mutating storage when true.
    pub autopilot_dry_run: bool,
    /// Require explicit approval before executing actions.
    pub autopilot_approval_required: bool,
    /// Background rule evaluation interval.
    pub autopilot_evaluation_interval_ms: u64,
    /// Global safety ceiling for volume expansion.
    pub autopilot_max_expand_bytes: u64,
    /// Global safety ceiling for pool expansion.
    pub autopilot_max_pool_bytes: u64,
    /// Global safety ceiling for replication factor changes.
    pub autopilot_max_replication_factor: u32,
    /// Number of attempts per failed action.
    pub autopilot_retry_attempts: u32,
    /// Base exponential backoff between retries.
    pub autopilot_retry_backoff_ms: u64,
    /// Consecutive failures before emitting a failure alert metric.
    pub autopilot_failure_alert_threshold: u32,
}

impl Default for ControlPlaneConfig {
    fn default() -> Self {
        let safety = SafetyPolicy::default();
        Self {
            node_timeout_ms: 10_000,
            default_replication_factor: 1,
            default_storage_class: "standard".to_string(),
            heartbeat_interval_ms: 2_000,
            auth_token: None,
            lease_ttl_ms: crate::replication::lease::DEFAULT_LEASE_TTL_MS,
            enable_snapshots: false,
            enable_autopilot: false,
            autopilot_dry_run: false,
            autopilot_approval_required: false,
            autopilot_evaluation_interval_ms: 30_000,
            autopilot_max_expand_bytes: safety.max_expand_bytes,
            autopilot_max_pool_bytes: safety.max_pool_bytes,
            autopilot_max_replication_factor: safety.max_replication_factor,
            autopilot_retry_attempts: safety.retry_attempts,
            autopilot_retry_backoff_ms: safety.retry_backoff_ms,
            autopilot_failure_alert_threshold: safety.failure_alert_threshold,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ReconcileReport {
    pub nodes_marked_offline: usize,
    pub replicas_marked_offline: usize,
    pub volumes_recovered: usize,
    pub replicas_rebuilt: usize,
    pub volumes_unrecoverable: Vec<String>,
    pub errors: Vec<String>,
}

impl ReconcileReport {
    pub fn changed(&self) -> bool {
        self.nodes_marked_offline > 0
            || self.replicas_marked_offline > 0
            || self.replicas_rebuilt > 0
            || self.volumes_recovered > 0
    }
}

pub struct ControlPlane {
    config: ControlPlaneConfig,
    state: Mutex<ClusterState>,
    store: Option<StateStore>,
    agents: RwLock<BTreeMap<String, Arc<dyn AgentApi>>>,
    coordinator: ReplicationCoordinator,
    metrics: Arc<Metrics>,
    metric_store: MetricStore,
    autopilot: AutopilotEngine,
}

impl ControlPlane {
    /// Creates a control plane. When `store_path` is set, existing state is
    /// loaded and every mutation is persisted before the call returns.
    pub fn new(
        store_path: Option<PathBuf>,
        config: ControlPlaneConfig,
        metrics: Arc<Metrics>,
    ) -> Result<Self, AppError> {
        let safety = SafetyPolicy {
            max_expand_bytes: config.autopilot_max_expand_bytes,
            max_pool_bytes: config.autopilot_max_pool_bytes,
            max_replication_factor: config.autopilot_max_replication_factor,
            max_actions_per_cycle: SafetyPolicy::default().max_actions_per_cycle,
            retry_attempts: config.autopilot_retry_attempts,
            retry_backoff_ms: config.autopilot_retry_backoff_ms,
            failure_alert_threshold: config.autopilot_failure_alert_threshold,
        };
        safety.validate_policy()?;
        if config.autopilot_evaluation_interval_ms == 0 {
            return Err(AppError::Configuration(
                "autopilot evaluation interval must be positive".into(),
            ));
        }
        let store = store_path.map(StateStore::new);
        let state = match &store {
            Some(store) => store.load()?.unwrap_or_else(ClusterState::new),
            None => ClusterState::new(),
        };
        let coordinator = ReplicationCoordinator::new(Arc::clone(&metrics));
        let autopilot = AutopilotEngine::new(AutopilotEngineSettings {
            dry_run: config.autopilot_dry_run,
            approval_required: config.autopilot_approval_required,
            safety,
        });
        Ok(Self {
            config,
            state: Mutex::new(state),
            store,
            agents: RwLock::new(BTreeMap::new()),
            coordinator,
            metrics,
            metric_store: MetricStore::new(),
            autopilot,
        })
    }

    pub fn config(&self) -> &ControlPlaneConfig {
        &self.config
    }

    pub fn coordinator(&self) -> &ReplicationCoordinator {
        &self.coordinator
    }

    pub fn metrics(&self) -> &Arc<Metrics> {
        &self.metrics
    }

    pub fn metric_store(&self) -> &MetricStore {
        &self.metric_store
    }

    pub fn autopilot(&self) -> &AutopilotEngine {
        &self.autopilot
    }

    /// Registers the transport used to reach a node's agent.
    pub fn register_agent(&self, node_id: NodeId, agent: Arc<dyn AgentApi>) {
        if let Ok(mut agents) = self.agents.write() {
            agents.insert(node_id.to_string(), agent);
        }
    }

    fn agent_for(&self, node_id: &NodeId) -> Result<Arc<dyn AgentApi>, AppError> {
        self.agents
            .read()
            .ok()
            .and_then(|agents| agents.get(node_id.as_str()).cloned())
            .ok_or_else(|| {
                AppError::Unavailable(format!("no agent transport registered for node {node_id}"))
            })
    }

    async fn persist_locked(&self, state: &mut ClusterState) -> Result<(), AppError> {
        state.updated_at_ms = now_ms();
        if let Some(store) = &self.store {
            let snapshot = state.clone();
            store.save(&snapshot)?;
        }
        sync_state_metrics(&self.metrics, state);
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Node registry
    // -----------------------------------------------------------------------

    pub async fn register_node(
        &self,
        request: RegisterNodeRequest,
    ) -> Result<RegisterNodeResponse, AppError> {
        let node_id = NodeId::new(request.node_name.clone())?;
        if request.address.is_empty() {
            return Err(AppError::InvalidArgument("node address is required".into()));
        }
        let device_count = request
            .inventory
            .as_ref()
            .map(|inventory| inventory.devices.len() as u32)
            .unwrap_or(0);
        let agent_version = request
            .inventory
            .as_ref()
            .map(|inventory| inventory.agent_version.clone())
            .unwrap_or_default();
        let now = now_ms();

        // Create a gRPC transport for newly registered nodes so volume
        // operations can reach the agent without a controller restart.
        let endpoint =
            if request.address.starts_with("http://") || request.address.starts_with("https://") {
                request.address.clone()
            } else {
                format!("http://{}", request.address)
            };
        if let Ok(agents) = self.agents.read()
            && !agents.contains_key(node_id.as_str())
        {
            drop(agents);
            self.register_agent(
                node_id.clone(),
                Arc::new(crate::agent::api::GrpcAgentClient::new(
                    endpoint,
                    self.config.auth_token.clone(),
                )),
            );
        }

        let mut state = self.state.lock().await;
        let (registered_at_ms, used_bytes) = match state.nodes.get(node_id.as_str()) {
            Some(existing) => (existing.registered_at_ms, existing.used_bytes),
            None => (now, 0),
        };
        state.nodes.insert(
            node_id.to_string(),
            StorageNode {
                id: node_id,
                address: request.address,
                status: NodeStatus::Ready,
                capacity_bytes: request.storage_capacity_bytes,
                used_bytes,
                device_count,
                last_heartbeat_ms: now,
                registered_at_ms,
                agent_version,
                host: request.host,
                rack: request.rack,
                availability_zone: request.availability_zone,
            },
        );
        self.persist_locked(&mut state).await?;
        self.metrics.gauge_set(
            names::POOL_CAPACITY_BYTES,
            &[("node", request.node_name.as_str())],
            request.storage_capacity_bytes as f64,
        );
        Ok(RegisterNodeResponse {
            accepted: true,
            message: "node registered".to_string(),
            heartbeat_interval_ms: self.config.heartbeat_interval_ms,
            assigned_epoch: state.next_epoch,
        })
    }

    pub async fn heartbeat(
        &self,
        request: HeartbeatRequest,
    ) -> Result<HeartbeatResponse, AppError> {
        let mut state = self.state.lock().await;
        let now = now_ms();
        let Some(node) = state.nodes.get_mut(&request.node_name) else {
            return Ok(HeartbeatResponse {
                accepted: false,
                message: "node is not registered".to_string(),
            });
        };
        node.last_heartbeat_ms = now;
        if node.status != NodeStatus::Ready {
            node.status = NodeStatus::Ready;
        }
        for reported in &request.replicas {
            let Some(volume) = state.volumes.get_mut(&reported.volume_id) else {
                continue;
            };
            if let Some(replica) = volume.replicas.iter_mut().find(|r| {
                r.replica_id_matches(&reported.replica_id)
                    && r.node_id.as_str() == request.node_name
            }) {
                // Heartbeats can arrive out of order or from a node that has
                // not yet learned a newer fencing epoch. Never let a stale
                // report regress the replica epoch or overwrite newer state.
                if reported.epoch < replica.epoch {
                    continue;
                }
                let status = ReplicaStatus::parse(&reported.status);
                let changed_replica = replica.status != status
                    || replica.epoch != reported.epoch
                    || replica.used_bytes != reported.used_bytes
                    || replica.error != reported.error;
                if changed_replica {
                    replica.status = status;
                    replica.epoch = reported.epoch;
                    replica.used_bytes = reported.used_bytes;
                    replica.error = reported.error.clone();
                }
            }
            volume.refresh_status();
        }
        self.persist_locked(&mut state).await?;
        Ok(HeartbeatResponse {
            accepted: true,
            message: String::new(),
        })
    }

    /// Marks a registered node offline immediately and marks its available
    /// replicas offline. Returns true when the node changed state.
    pub async fn mark_node_offline(&self, node_name: &str) -> Result<bool, AppError> {
        let node_id = NodeId::new(node_name.to_string())?;
        let mut state = self.state.lock().await;
        let Some(node) = state.nodes.get_mut(node_id.as_str()) else {
            return Err(AppError::NotFound(format!("node {node_name} not found")));
        };
        if node.status == NodeStatus::Offline {
            return Ok(false);
        }
        node.status = NodeStatus::Offline;
        for volume in state.volumes.values_mut() {
            if volume.status == VolumeStatus::Deleting {
                continue;
            }
            for replica in &mut volume.replicas {
                if replica.node_id == node_id && replica.status.is_available() {
                    replica.status = ReplicaStatus::Offline;
                    replica.error = "node offline".to_string();
                }
            }
            volume.refresh_status();
        }
        self.persist_locked(&mut state).await?;
        Ok(true)
    }

    // -----------------------------------------------------------------------
    // Volume lifecycle
    // -----------------------------------------------------------------------

    pub async fn create_volume(&self, name: &str, spec: VolumeSpec) -> Result<Volume, AppError> {
        if name.is_empty() || name.len() > 200 {
            return Err(AppError::InvalidArgument(
                "volume name must be 1..200 characters".into(),
            ));
        }
        validate_volume_spec(&spec)?;

        let mut state = self.state.lock().await;
        if let Some(existing) = state.find_volume_by_name(name) {
            if existing.spec.size_bytes == spec.size_bytes
                && existing.spec.replication_factor == spec.replication_factor
                && existing.spec.access_mode == spec.access_mode
            {
                return Ok(existing.clone());
            }
            return Err(AppError::AlreadyExists(format!(
                "volume with name {name} already exists with different parameters"
            )));
        }

        let selected = PlacementEngine::select_for_spec(
            &state,
            &spec,
            spec.replication_factor as usize,
            Vec::new(),
        )?;

        // Ensure every selected node has a reachable agent before creating.
        let mut planned = Vec::with_capacity(selected.len());
        for node_id in selected {
            let agent = self.agent_for(&node_id)?;
            planned.push((node_id, agent));
        }

        let volume_id = VolumeId::generate();
        let epoch = state.allocate_epoch();
        let mut created: Vec<(NodeId, Arc<dyn AgentApi>, ReplicaId)> = Vec::new();
        let mut replicas = Vec::new();

        for (node_id, agent) in &planned {
            let replica_id = ReplicaId::generate();
            let request = CreateReplicaRequest {
                volume_id: volume_id.to_string(),
                replica_id: replica_id.to_string(),
                size_bytes: spec.size_bytes,
                epoch,
            };
            match agent.create_replica(request).await {
                Ok(descriptor) => {
                    created.push((node_id.clone(), Arc::clone(agent), replica_id.clone()));
                    replicas.push(Replica {
                        id: replica_id,
                        node_id: node_id.clone(),
                        status: ReplicaStatus::Healthy,
                        size_bytes: descriptor.size_bytes,
                        used_bytes: 0,
                        epoch: descriptor.epoch,
                        error: String::new(),
                    });
                }
                Err(error) => {
                    // Roll back already created replicas so create is atomic.
                    for (created_node, created_agent, created_id) in &created {
                        let _ = created_agent
                            .delete_replica(DeleteReplicaRequest {
                                volume_id: volume_id.to_string(),
                                replica_id: created_id.to_string(),
                                epoch,
                            })
                            .await;
                        let _ = created_node;
                    }
                    self.metrics
                        .counter_inc(names::VOLUME_OP_ERRORS_TOTAL, &[("op", "create")]);
                    return Err(AppError::Unavailable(format!(
                        "failed to create replica on {node_id}: {error}"
                    )));
                }
            }
        }

        for replica in &replicas {
            if let Some(node) = state.nodes.get_mut(replica.node_id.as_str()) {
                node.used_bytes = node.used_bytes.saturating_add(spec.size_bytes);
            }
        }

        let mut volume = Volume {
            id: volume_id.clone(),
            name: name.to_string(),
            spec,
            status: VolumeStatus::Pending,
            replicas,
            epoch,
            created_at_ms: now_ms(),
            attached_node: None,
            condition: Condition::healthy("Created"),
            error: String::new(),
        };
        volume.refresh_status();
        state.volumes.insert(volume_id.to_string(), volume.clone());
        self.persist_locked(&mut state).await?;
        self.metrics
            .counter_inc(names::VOLUME_OPS_TOTAL, &[("op", "create")]);
        self.metrics
            .gauge_set(names::VOLUMES_TOTAL, &[], state.volumes.len() as f64);
        Ok(volume)
    }

    pub async fn delete_volume(&self, volume_id: &str) -> Result<bool, AppError> {
        let volume_id_typed = VolumeId::new(volume_id)?;
        let mut state = self.state.lock().await;
        let Some(existing) = state.volumes.get(volume_id).cloned() else {
            return Ok(false);
        };
        let epoch = state.allocate_epoch();
        let mut failures = Vec::new();
        for replica in &existing.replicas {
            let agent = match self.agent_for(&replica.node_id) {
                Ok(agent) => agent,
                Err(error) => {
                    failures.push(format!("{}: {}", replica.node_id, error));
                    continue;
                }
            };
            let request = DeleteReplicaRequest {
                volume_id: volume_id_typed.to_string(),
                replica_id: replica.id.to_string(),
                epoch,
            };
            match agent.delete_replica(request).await {
                Ok(_) => {}
                Err(error) => failures.push(format!("{}: {}", replica.node_id, error)),
            }
        }
        if !failures.is_empty() {
            if let Some(volume) = state.volumes.get_mut(volume_id) {
                volume.status = VolumeStatus::Deleting;
                volume.error = failures.join("; ");
                volume.epoch = epoch;
            }
            self.persist_locked(&mut state).await?;
            self.metrics
                .counter_inc(names::VOLUME_OP_ERRORS_TOTAL, &[("op", "delete")]);
            return Err(AppError::Unavailable(format!(
                "delete incomplete for {volume_id}: {}",
                failures.join("; ")
            )));
        }
        state.volumes.remove(volume_id);
        state.clone_sources.remove(volume_id);
        for replica in &existing.replicas {
            if let Some(node) = state.nodes.get_mut(replica.node_id.as_str()) {
                node.used_bytes = node.used_bytes.saturating_sub(existing.spec.size_bytes);
            }
        }
        self.persist_locked(&mut state).await?;
        self.metrics
            .counter_inc(names::VOLUME_OPS_TOTAL, &[("op", "delete")]);
        self.metrics
            .gauge_set(names::VOLUMES_TOTAL, &[], state.volumes.len() as f64);
        Ok(true)
    }

    /// Online resize: grows every healthy replica atomically and rolls back
    /// already-grown replicas if any replica fails. Resize uses the engine
    /// resize lock and does not require a lease release.
    pub async fn expand_volume(&self, volume_id: &str, new_size: u64) -> Result<Volume, AppError> {
        if new_size == 0 || !new_size.is_multiple_of(MIB) {
            return Err(AppError::InvalidArgument(
                "new volume size must be a positive multiple of 1 MiB".into(),
            ));
        }
        let (mut volume, epoch, original_size) = {
            let mut state = self.state.lock().await;
            let Some(volume) = state.volumes.get(volume_id).cloned() else {
                return Err(AppError::NotFound(format!("volume {volume_id} not found")));
            };
            if new_size < volume.spec.size_bytes {
                return Err(AppError::InvalidArgument(
                    "volume shrink is not supported".into(),
                ));
            }
            if new_size == volume.spec.size_bytes {
                return Ok(volume);
            }
            let delta = new_size - volume.spec.size_bytes;
            for replica in &volume.replicas {
                if let Some(node) = state.nodes.get(replica.node_id.as_str())
                    && node.available_bytes() < delta
                {
                    return Err(AppError::FailedPrecondition(format!(
                        "node {} has insufficient capacity for expansion",
                        node.id
                    )));
                }
            }
            let mut epoch = state.allocate_epoch();
            while epoch <= volume.epoch {
                epoch = state.allocate_epoch();
            }
            let original_size = volume.spec.size_bytes;
            (volume, epoch, original_size)
        };

        let mut grown: Vec<(Replica, Arc<dyn AgentApi>)> = Vec::new();
        let mut failures = Vec::new();
        for replica in &volume.replicas {
            if !replica.status.is_available() {
                continue;
            }
            let Ok(agent) = self.agent_for(&replica.node_id) else {
                failures.push(format!("{}: agent unavailable", replica.node_id));
                continue;
            };
            let request = ExpandReplicaRequest {
                volume_id: volume.id.to_string(),
                replica_id: replica.id.to_string(),
                size_bytes: new_size,
                epoch,
            };
            match agent.expand_replica(request).await {
                Ok(descriptor) => {
                    let mut updated = replica.clone();
                    updated.size_bytes = descriptor.size_bytes;
                    updated.epoch = descriptor.epoch;
                    grown.push((updated, Arc::clone(&agent)));
                }
                Err(error) => {
                    failures.push(format!("{}: {error}", replica.node_id));
                }
            }
        }

        if !failures.is_empty() || grown.is_empty() {
            let mut failures = failures;
            let mut rollback_failures: Vec<(String, String)> = Vec::new();
            // Roll back replicas that already expanded so the resize is
            // all-or-nothing. A failed rollback must be reported: the replica
            // is still at the larger size even though the volume spec did not
            // advance.
            for (replica, agent) in &grown {
                if let Err(error) = agent
                    .rollback_expand_replica(RollbackExpandReplicaRequest {
                        volume_id: volume.id.to_string(),
                        replica_id: replica.id.to_string(),
                        size_bytes: original_size,
                        epoch,
                    })
                    .await
                {
                    rollback_failures.push((
                        replica.id.to_string(),
                        format!("replica {} rollback failed: {error}", replica.id),
                    ));
                }
            }
            let mut state = self.state.lock().await;
            if let Some(current) = state.volumes.get_mut(volume_id) {
                current.epoch = epoch;
                for replica in &mut current.replicas {
                    if replica.status.is_available() {
                        replica.epoch = epoch;
                    }
                    if let Some((_, message)) = rollback_failures
                        .iter()
                        .find(|(replica_id, _)| replica_id.as_str() == replica.id.as_str())
                    {
                        replica.error = message.clone();
                    }
                }
                failures.extend(rollback_failures.into_iter().map(|(_, message)| message));
                current.error = failures.join("; ");
                if current.error.is_empty() {
                    current.error = "no healthy replicas to expand".into();
                }
            }
            self.persist_locked(&mut state).await?;
            self.metrics
                .counter_inc(names::VOLUME_OP_ERRORS_TOTAL, &[("op", "expand")]);
            let message = if failures.is_empty() {
                "no healthy replicas to expand".to_string()
            } else {
                failures.join("; ")
            };
            return Err(AppError::Unavailable(format!(
                "expand failed and was rolled back: {message}"
            )));
        }

        let mut state = self.state.lock().await;
        if !state.volumes.contains_key(volume_id) {
            return Err(AppError::NotFound(format!("volume {volume_id} not found")));
        }
        let delta = new_size - original_size;
        let grown_map: BTreeMap<String, crate::proto::ksp::ReplicaDescriptor> = grown
            .into_iter()
            .map(|(replica, _)| {
                (
                    replica.id.to_string(),
                    crate::proto::ksp::ReplicaDescriptor {
                        volume_id: volume_id.to_string(),
                        replica_id: replica.id.to_string(),
                        node_name: replica.node_id.to_string(),
                        size_bytes: replica.size_bytes,
                        epoch: replica.epoch,
                        status: "Healthy".into(),
                        error: String::new(),
                        pool_path: String::new(),
                    },
                )
            })
            .collect();
        let mut node_updates: Vec<(NodeId, u64)> = Vec::new();
        {
            let current = state
                .volumes
                .get_mut(volume_id)
                .ok_or_else(|| AppError::NotFound(format!("volume {volume_id} not found")))?;
            for replica in &mut current.replicas {
                if let Some(descriptor) = grown_map.get(replica.id.as_str()) {
                    replica.size_bytes = descriptor.size_bytes;
                    replica.epoch = descriptor.epoch;
                    replica.error.clear();
                }
            }
            current.spec.size_bytes = new_size;
            current.epoch = epoch;
            for replica in &mut current.replicas {
                if replica.status.is_available() {
                    replica.epoch = epoch;
                    node_updates.push((replica.node_id.clone(), delta));
                }
            }
            current.error.clear();
            current.refresh_status();
            volume = current.clone();
        }
        for (node_id, delta) in node_updates {
            if let Some(node) = state.nodes.get_mut(node_id.as_str()) {
                node.used_bytes = node.used_bytes.saturating_add(delta);
            }
        }
        self.persist_locked(&mut state).await?;
        self.metrics
            .counter_inc(names::VOLUME_OPS_TOTAL, &[("op", "expand")]);
        Ok(volume)
    }

    // -----------------------------------------------------------------------
    // Snapshots, clones and group snapshots
    // -----------------------------------------------------------------------

    fn ensure_snapshots_enabled(&self) -> Result<(), AppError> {
        if !self.config.enable_snapshots {
            return Err(AppError::FailedPrecondition(
                "snapshots are disabled; set enable_snapshots=true".into(),
            ));
        }
        Ok(())
    }

    /// Creates a snapshot on all healthy replicas using two-phase prepare and
    /// commit at one committed sequence.
    pub async fn create_snapshot(
        &self,
        volume_id: &str,
        name: &str,
    ) -> Result<SnapshotInfo, AppError> {
        self.ensure_snapshots_enabled()?;
        VolumeId::new(volume_id)?;
        let volume = {
            let state = self.state.lock().await;
            if !name.is_empty()
                && let Some(existing) = state
                    .snapshots
                    .values()
                    .find(|snapshot| snapshot.volume_id == volume_id && snapshot.name == name)
            {
                return Ok(existing.clone());
            }
            state
                .volumes
                .get(volume_id)
                .cloned()
                .ok_or_else(|| AppError::NotFound(format!("volume {volume_id} not found")))?
        };
        if volume.status == VolumeStatus::Deleting {
            return Err(AppError::FailedPrecondition(format!(
                "volume {volume_id} is deleting"
            )));
        }
        let targets = self.targets_for_volume(&volume).await?;
        let required = volume.quorum();
        let committed_seq = self
            .coordinator
            .committed_sequence(&volume.id, volume.epoch, required, &targets)
            .await?;
        let snapshot_id = format!("snap-{}", uuid::Uuid::new_v4());
        let (acked, failures) = self
            .coordinator
            .prepare_snapshot(&snapshot_id, &volume.id, committed_seq, &targets)
            .await;
        if acked < required {
            let _ = self
                .coordinator
                .delete_snapshot(&snapshot_id, &targets)
                .await;
            return Err(AppError::Unavailable(format!(
                "snapshot prepare reached {acked}/{required} replicas: {failures:?}"
            )));
        }
        let (acked, failures) = self
            .coordinator
            .commit_snapshot(&snapshot_id, &targets)
            .await;
        if acked < required {
            let _ = self
                .coordinator
                .delete_snapshot(&snapshot_id, &targets)
                .await;
            return Err(AppError::Unavailable(format!(
                "snapshot commit reached {acked}/{required} replicas: {failures:?}"
            )));
        }
        let info = SnapshotInfo {
            snapshot_id: snapshot_id.clone(),
            volume_id: volume_id.to_string(),
            name: name.to_string(),
            created_at_ms: now_ms(),
            size_bytes: volume.spec.size_bytes,
            committed_seq,
            epoch: volume.epoch,
            group_id: None,
        };
        let mut state = self.state.lock().await;
        state.snapshots.insert(snapshot_id.clone(), info.clone());
        if let Err(error) = self.persist_locked(&mut state).await {
            state.snapshots.remove(&snapshot_id);
            drop(state);
            let _ = self
                .coordinator
                .delete_snapshot(&snapshot_id, &targets)
                .await;
            return Err(error);
        }
        Ok(info)
    }

    pub async fn delete_snapshot(&self, snapshot_id: &str) -> Result<(), AppError> {
        self.ensure_snapshots_enabled()?;
        let (snapshot, volume) = {
            let state = self.state.lock().await;
            let snapshot =
                state.snapshots.get(snapshot_id).cloned().ok_or_else(|| {
                    AppError::NotFound(format!("snapshot {snapshot_id} not found"))
                })?;
            let volume = state.volumes.get(&snapshot.volume_id).cloned();
            (snapshot, volume)
        };
        if let Some(volume) = volume
            && let Ok(targets) = self.targets_for_volume(&volume).await
        {
            let (acked, failures) = self
                .coordinator
                .delete_snapshot(snapshot_id, &targets)
                .await;
            if acked < volume.quorum() {
                return Err(AppError::Unavailable(format!(
                    "snapshot delete below quorum: {failures:?}"
                )));
            }
        }
        let mut state = self.state.lock().await;
        state.snapshots.remove(snapshot_id);
        if let Some(group_id) = &snapshot.group_id
            && let Some(group) = state.snapshot_groups.get_mut(group_id)
        {
            group
                .snapshots
                .retain(|entry| entry.snapshot_id != snapshot_id);
        }
        self.persist_locked(&mut state).await?;
        Ok(())
    }

    pub async fn list_snapshots(&self, volume_id: &str) -> Result<Vec<SnapshotInfo>, AppError> {
        self.ensure_snapshots_enabled()?;
        let state = self.state.lock().await;
        Ok(state
            .snapshots
            .values()
            .filter(|snapshot| volume_id.is_empty() || snapshot.volume_id == volume_id)
            .cloned()
            .collect())
    }

    /// Creates a writable clone of a snapshot on the source volume's replica
    /// nodes. The clone is independent after its first write to each extent.
    pub async fn create_clone(&self, name: &str, snapshot_id: &str) -> Result<Volume, AppError> {
        self.ensure_snapshots_enabled()?;
        if name.is_empty() || name.len() > 200 {
            return Err(AppError::InvalidArgument(
                "clone volume name must be 1..200 characters".into(),
            ));
        }
        let mut state = self.state.lock().await;
        if let Some(existing) = state.find_volume_by_name(name) {
            if state
                .clone_sources
                .get(existing.id.as_str())
                .map(String::as_str)
                == Some(snapshot_id)
                && let Some(snapshot) = state.snapshots.get(snapshot_id)
                && existing.spec.size_bytes == snapshot.size_bytes
            {
                return Ok(existing.clone());
            }
            return Err(AppError::AlreadyExists(format!(
                "volume with name {name} already exists"
            )));
        }
        let snapshot = state
            .snapshots
            .get(snapshot_id)
            .cloned()
            .ok_or_else(|| AppError::NotFound(format!("snapshot {snapshot_id} not found")))?;
        let source = state
            .volumes
            .get(&snapshot.volume_id)
            .cloned()
            .ok_or_else(|| {
                AppError::FailedPrecondition(format!(
                    "source volume {} no longer exists",
                    snapshot.volume_id
                ))
            })?;
        let mut planned = Vec::new();
        for replica in &source.replicas {
            if !replica.status.is_available() {
                continue;
            }
            let Some(node) = state.nodes.get(replica.node_id.as_str()) else {
                continue;
            };
            if node.status != NodeStatus::Ready {
                continue;
            }
            if node.available_bytes() < snapshot.size_bytes {
                return Err(AppError::FailedPrecondition(format!(
                    "node {} has insufficient capacity for clone",
                    node.id
                )));
            }
            planned.push((replica.node_id.clone(), self.agent_for(&replica.node_id)?));
        }
        if planned.is_empty() {
            return Err(AppError::Unavailable(
                "no available nodes hold the source snapshot".into(),
            ));
        }
        let clone_id = VolumeId::generate();
        let mut epoch = state.allocate_epoch();
        while epoch <= source.epoch {
            epoch = state.allocate_epoch();
        }
        let mut replicas = Vec::new();
        let mut created: Vec<(NodeId, Arc<dyn AgentApi>, ReplicaId)> = Vec::new();
        for (node_id, agent) in &planned {
            let replica_id = ReplicaId::generate();
            match agent
                .clone_replica(CloneReplicaRequest {
                    volume_id: clone_id.to_string(),
                    snapshot_id: snapshot_id.to_string(),
                    size_bytes: snapshot.size_bytes,
                    epoch,
                })
                .await
            {
                Ok(descriptor) => {
                    created.push((node_id.clone(), Arc::clone(agent), replica_id.clone()));
                    replicas.push(Replica {
                        id: replica_id,
                        node_id: node_id.clone(),
                        status: ReplicaStatus::Healthy,
                        size_bytes: descriptor.size_bytes,
                        used_bytes: 0,
                        epoch: descriptor.epoch,
                        error: String::new(),
                    });
                }
                Err(error) => {
                    for (created_node, created_agent, created_replica) in &created {
                        let _ = created_agent
                            .delete_replica(DeleteReplicaRequest {
                                volume_id: clone_id.to_string(),
                                replica_id: created_replica.to_string(),
                                epoch,
                            })
                            .await;
                        let _ = created_node;
                    }
                    return Err(AppError::Unavailable(format!(
                        "failed to create clone replica on {node_id}: {error}"
                    )));
                }
            }
        }
        let mut spec = source.spec.clone();
        spec.size_bytes = snapshot.size_bytes;
        spec.replication_factor = planned.len() as u32;
        let mut volume = Volume {
            id: clone_id.clone(),
            name: name.to_string(),
            spec,
            status: VolumeStatus::Pending,
            replicas,
            epoch,
            created_at_ms: now_ms(),
            attached_node: None,
            condition: Condition::healthy("Cloned"),
            error: String::new(),
        };
        volume.refresh_status();
        for replica in &volume.replicas {
            if let Some(node) = state.nodes.get_mut(replica.node_id.as_str()) {
                node.used_bytes = node.used_bytes.saturating_add(snapshot.size_bytes);
            }
        }
        state.volumes.insert(clone_id.to_string(), volume.clone());
        state
            .clone_sources
            .insert(clone_id.to_string(), snapshot_id.to_string());
        self.persist_locked(&mut state).await?;
        self.metrics
            .counter_inc(names::VOLUME_OPS_TOTAL, &[("op", "clone")]);
        Ok(volume)
    }

    /// Creates one consistent snapshot per volume. All snapshots carry the
    /// same group committed sequence and use two-phase commit across all
    /// volumes: if any volume fails to prepare, the whole group is aborted.
    pub async fn create_group_snapshot(
        &self,
        name: &str,
        volume_ids: &[String],
    ) -> Result<SnapshotGroup, AppError> {
        self.ensure_snapshots_enabled()?;
        if volume_ids.is_empty() {
            return Err(AppError::InvalidArgument(
                "group snapshot needs at least one volume".into(),
            ));
        }
        let unique: std::collections::BTreeSet<&String> = volume_ids.iter().collect();
        if unique.len() != volume_ids.len() {
            return Err(AppError::InvalidArgument(
                "group snapshot volume list contains duplicates".into(),
            ));
        }
        let volumes = {
            let state = self.state.lock().await;
            if !name.is_empty()
                && let Some(existing) = state
                    .snapshot_groups
                    .values()
                    .find(|group| group.name == name)
            {
                return Ok(existing.clone());
            }
            let mut volumes = Vec::new();
            for volume_id in volume_ids {
                let volume =
                    state.volumes.get(volume_id).cloned().ok_or_else(|| {
                        AppError::NotFound(format!("volume {volume_id} not found"))
                    })?;
                if volume.status == VolumeStatus::Deleting {
                    return Err(AppError::FailedPrecondition(format!(
                        "volume {volume_id} is deleting"
                    )));
                }
                volumes.push(volume);
            }
            volumes
        };

        struct Prepared {
            volume: Volume,
            targets: Vec<ReplicaTarget>,
            required: usize,
            snapshot_id: String,
            group_seq: u64,
        }
        let mut prepared: Vec<Prepared> = Vec::new();
        let mut group_seq = 0u64;
        let mut seqs = Vec::new();
        for volume in &volumes {
            let targets = self.targets_for_volume(volume).await?;
            let required = volume.quorum();
            let seq = self
                .coordinator
                .committed_sequence(&volume.id, volume.epoch, required, &targets)
                .await?;
            seqs.push(seq);
            group_seq = group_seq.max(seq);
            prepared.push(Prepared {
                volume: volume.clone(),
                targets,
                required,
                snapshot_id: format!("snap-{}", uuid::Uuid::new_v4()),
                group_seq: 0,
            });
        }
        let _ = seqs;
        for item in &mut prepared {
            item.group_seq = group_seq;
        }

        // Phase 1: prepare every volume. Abort all on any failure.
        for index in 0..prepared.len() {
            let item = &prepared[index];
            let (acked, failures) = self
                .coordinator
                .prepare_snapshot(&item.snapshot_id, &item.volume.id, group_seq, &item.targets)
                .await;
            if acked < item.required {
                for prior in prepared.iter().take(index + 1) {
                    let _ = self
                        .coordinator
                        .delete_snapshot(&prior.snapshot_id, &prior.targets)
                        .await;
                }
                return Err(AppError::Unavailable(format!(
                    "group snapshot prepare failed on volume {}: {failures:?}",
                    item.volume.id
                )));
            }
        }
        // Phase 2: commit every volume. Abort all on any failure.
        for index in 0..prepared.len() {
            let item = &prepared[index];
            let (acked, failures) = self
                .coordinator
                .commit_snapshot(&item.snapshot_id, &item.targets)
                .await;
            if acked < item.required {
                for all in &prepared {
                    let _ = self
                        .coordinator
                        .delete_snapshot(&all.snapshot_id, &all.targets)
                        .await;
                }
                return Err(AppError::Unavailable(format!(
                    "group snapshot commit failed on volume {}: {failures:?}",
                    item.volume.id
                )));
            }
        }

        let group_id = format!("grp-{}", uuid::Uuid::new_v4());
        let created_at_ms = now_ms();
        let group = SnapshotGroup {
            group_id: group_id.clone(),
            name: name.to_string(),
            created_at_ms,
            committed_seq: group_seq,
            snapshots: prepared
                .iter()
                .map(|item| SnapshotGroupEntry {
                    volume_id: item.volume.id.to_string(),
                    snapshot_id: item.snapshot_id.clone(),
                })
                .collect(),
        };
        let mut state = self.state.lock().await;
        for item in &prepared {
            state.snapshots.insert(
                item.snapshot_id.clone(),
                SnapshotInfo {
                    snapshot_id: item.snapshot_id.clone(),
                    volume_id: item.volume.id.to_string(),
                    name: format!("{name}:{}", item.volume.id),
                    created_at_ms,
                    size_bytes: item.volume.spec.size_bytes,
                    committed_seq: group_seq,
                    epoch: item.volume.epoch,
                    group_id: Some(group_id.clone()),
                },
            );
        }
        state
            .snapshot_groups
            .insert(group_id.clone(), group.clone());
        if let Err(error) = self.persist_locked(&mut state).await {
            state.snapshot_groups.remove(&group_id);
            for item in &prepared {
                state.snapshots.remove(&item.snapshot_id);
            }
            drop(state);
            for item in &prepared {
                let _ = self
                    .coordinator
                    .delete_snapshot(&item.snapshot_id, &item.targets)
                    .await;
            }
            return Err(error);
        }
        Ok(group)
    }

    pub async fn delete_group_snapshot(&self, group_id: &str) -> Result<(), AppError> {
        self.ensure_snapshots_enabled()?;
        let group = {
            let state = self.state.lock().await;
            state
                .snapshot_groups
                .get(group_id)
                .cloned()
                .ok_or_else(|| AppError::NotFound(format!("snapshot group {group_id} not found")))?
        };
        for entry in &group.snapshots {
            if let Err(error) = self.delete_snapshot(&entry.snapshot_id).await
                && !matches!(error, AppError::NotFound(_))
            {
                return Err(error);
            }
        }
        let mut state = self.state.lock().await;
        state.snapshot_groups.remove(group_id);
        self.persist_locked(&mut state).await?;
        Ok(())
    }

    pub async fn get_volume(&self, volume_id: &str) -> Result<Option<Volume>, AppError> {
        VolumeId::new(volume_id)?;
        let state = self.state.lock().await;
        Ok(state.volumes.get(volume_id).cloned())
    }

    pub async fn find_volume_by_name(&self, name: &str) -> Result<Option<Volume>, AppError> {
        let state = self.state.lock().await;
        Ok(state.find_volume_by_name(name).cloned())
    }

    pub async fn list_volumes(&self) -> Result<Vec<Volume>, AppError> {
        let state = self.state.lock().await;
        Ok(state.volumes.values().cloned().collect())
    }

    pub async fn list_nodes(&self) -> Result<Vec<StorageNode>, AppError> {
        let state = self.state.lock().await;
        Ok(state.nodes.values().cloned().collect())
    }

    pub async fn attach_volume(
        &self,
        volume_id: &str,
        node_name: &str,
    ) -> Result<String, AppError> {
        let node_id = NodeId::new(node_name.to_string())?;
        let mut state = self.state.lock().await;
        let Some(node) = state.nodes.get(node_id.as_str()) else {
            return Err(AppError::FailedPrecondition(format!(
                "node {node_name} is not registered"
            )));
        };
        if node.status != NodeStatus::Ready {
            return Err(AppError::FailedPrecondition(format!(
                "node {node_name} is not Ready"
            )));
        }
        let Some(volume) = state.volumes.get_mut(volume_id) else {
            return Err(AppError::NotFound(format!("volume {volume_id} not found")));
        };
        let has_local_replica = volume
            .replicas
            .iter()
            .any(|replica| replica.node_id == node_id && replica.status.is_available());
        if !has_local_replica {
            return Err(AppError::FailedPrecondition(format!(
                "volume {volume_id} has no healthy replica on node {node_name}"
            )));
        }
        if let Some(current) = &volume.attached_node
            && current != &node_id
            && !volume.spec.access_mode.allows_multi_node_reader()
        {
            return Err(AppError::FailedPrecondition(format!(
                "volume {volume_id} is already attached to {current}"
            )));
        }
        volume.attached_node = Some(node_id.clone());
        volume.refresh_status();
        self.persist_locked(&mut state).await?;
        self.metrics
            .counter_inc(names::VOLUME_OPS_TOTAL, &[("op", "attach")]);
        Ok(node_name.to_string())
    }

    pub async fn detach_volume(&self, volume_id: &str, node_name: &str) -> Result<(), AppError> {
        let node_id = NodeId::new(node_name.to_string())?;
        let mut state = self.state.lock().await;
        let Some(volume) = state.volumes.get_mut(volume_id) else {
            return Ok(());
        };
        if volume.attached_node.as_ref() == Some(&node_id) {
            volume.attached_node = None;
            volume.refresh_status();
            self.persist_locked(&mut state).await?;
        }
        self.metrics
            .counter_inc(names::VOLUME_OPS_TOTAL, &[("op", "detach")]);
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Per-volume leases
    // -----------------------------------------------------------------------

    fn lease_metric(&self, op: &str, result: &str) {
        self.metrics.counter_inc(
            names::LEASE_OPERATIONS_TOTAL,
            &[("op", op), ("result", result)],
        );
    }

    /// Grants the volume lease to `node_name` for one TTL. Acquisition always
    /// advances the fencing epoch and installs the lease on a quorum of
    /// replicas. A second node cannot acquire while an unexpired lease exists.
    pub async fn acquire_lease(
        &self,
        volume_id: &str,
        node_name: &str,
        request_id: &str,
    ) -> Result<VolumeLease, AppError> {
        VolumeId::new(volume_id)?;
        NodeId::new(node_name.to_string())?;
        if request_id.is_empty() {
            return Err(AppError::InvalidArgument(
                "lease acquire requires a request_id".into(),
            ));
        }
        let now = now_ms();
        let (lease, volume) = {
            let mut state = self.state.lock().await;
            let volume = state
                .volumes
                .get(volume_id)
                .ok_or_else(|| AppError::NotFound(format!("volume {volume_id} not found")))?
                .clone();
            if volume.status == VolumeStatus::Deleting {
                return Err(AppError::FailedPrecondition(format!(
                    "volume {volume_id} is deleting"
                )));
            }
            let Some(node) = state.nodes.get(node_name) else {
                return Err(AppError::FailedPrecondition(format!(
                    "node {node_name} is not registered"
                )));
            };
            if node.status != NodeStatus::Ready {
                return Err(AppError::FailedPrecondition(format!(
                    "node {node_name} is not Ready"
                )));
            }
            if let Some(existing) = state.leases.get(volume_id).cloned() {
                if !existing.is_expired(now) {
                    if existing.owner_node == node_name && existing.request_id == request_id {
                        return Ok(existing);
                    }
                    return Err(AppError::FailedPrecondition(format!(
                        "volume {volume_id} lease is held by {} until {}",
                        existing.owner_node, existing.expires_at_ms
                    )));
                }
                state.leases.remove(volume_id);
            }
            let mut epoch = state.allocate_epoch();
            while epoch <= volume.epoch {
                epoch = state.allocate_epoch();
            }
            let lease_id = format!("lease-{volume_id}-{epoch}");
            let fencing_token = format!("{epoch}:{lease_id}");
            let lease = VolumeLease {
                volume_id: volume_id.to_string(),
                owner_node: node_name.to_string(),
                epoch,
                lease_id,
                fencing_token,
                expires_at_ms: now + self.config.lease_ttl_ms as i64,
                ttl_ms: self.config.lease_ttl_ms,
                request_id: request_id.to_string(),
            };
            state.leases.insert(volume_id.to_string(), lease.clone());
            if let Some(current) = state.volumes.get_mut(volume_id) {
                current.epoch = epoch;
                for replica in &mut current.replicas {
                    replica.epoch = epoch;
                }
            }
            let volume = state.volumes[volume_id].clone();
            self.persist_locked(&mut state).await?;
            (lease, volume)
        };

        let targets = self.targets_for_volume(&volume).await?;
        let required = volume.quorum();
        let (acked, failures) = self
            .coordinator
            .set_lease_replicas(
                &volume.id,
                lease.epoch,
                &lease.owner_node,
                &lease.lease_id,
                &lease.fencing_token,
                &targets,
            )
            .await;
        if acked < required {
            let mut state = self.state.lock().await;
            if state
                .leases
                .get(volume_id)
                .is_some_and(|active| active.lease_id == lease.lease_id)
            {
                state.leases.remove(volume_id);
            }
            let _ = self.persist_locked(&mut state).await;
            self.lease_metric("acquire", "error");
            return Err(AppError::Unavailable(format!(
                "lease install below quorum: {acked}/{required} acked: {failures:?}"
            )));
        }
        self.lease_metric("acquire", "ok");
        Ok(lease)
    }

    /// Extends an unexpired lease owned by the caller.
    pub async fn renew_lease(
        &self,
        volume_id: &str,
        node_name: &str,
        lease_id: &str,
        _committed_seq: u64,
    ) -> Result<VolumeLease, AppError> {
        VolumeId::new(volume_id)?;
        let now = now_ms();
        let mut state = self.state.lock().await;
        let Some(mut lease) = state.leases.get(volume_id).cloned() else {
            self.lease_metric("renew", "missing");
            return Err(AppError::FailedPrecondition(format!(
                "volume {volume_id} has no lease"
            )));
        };
        if lease.owner_node != node_name || lease.lease_id != lease_id {
            self.lease_metric("renew", "rejected");
            return Err(AppError::PermissionDenied(
                "lease identity does not match the current holder".into(),
            ));
        }
        if lease.is_expired(now) {
            state.leases.remove(volume_id);
            self.persist_locked(&mut state).await?;
            self.lease_metric("renew", "expired");
            return Err(AppError::FailedPrecondition(format!(
                "lease {lease_id} for volume {volume_id} has expired"
            )));
        }
        lease.expires_at_ms = now + self.config.lease_ttl_ms as i64;
        state.leases.insert(volume_id.to_string(), lease.clone());
        self.persist_locked(&mut state).await?;
        self.lease_metric("renew", "ok");
        Ok(lease)
    }

    /// Releases a lease and fences the volume at a new epoch so stale writers
    /// cannot continue after a graceful handover.
    pub async fn release_lease(
        &self,
        volume_id: &str,
        node_name: &str,
        lease_id: &str,
    ) -> Result<(), AppError> {
        VolumeId::new(volume_id)?;
        let (epoch, volume) = {
            let mut state = self.state.lock().await;
            let Some(existing) = state.leases.get(volume_id).cloned() else {
                return Ok(());
            };
            if existing.owner_node != node_name || existing.lease_id != lease_id {
                self.lease_metric("release", "rejected");
                return Err(AppError::PermissionDenied(
                    "only the lease holder can release it".into(),
                ));
            }
            state.leases.remove(volume_id);
            let Some(volume) = state.volumes.get(volume_id).cloned() else {
                self.persist_locked(&mut state).await?;
                return Ok(());
            };
            let mut epoch = state.allocate_epoch();
            while epoch <= volume.epoch {
                epoch = state.allocate_epoch();
            }
            if let Some(current) = state.volumes.get_mut(volume_id) {
                current.epoch = epoch;
            }
            self.persist_locked(&mut state).await?;
            (epoch, volume)
        };
        if let Ok(targets) = self.targets_for_volume(&volume).await {
            let _ = self
                .coordinator
                .fence_replicas(&volume.id, epoch, &targets)
                .await;
        }
        self.lease_metric("release", "ok");
        Ok(())
    }

    /// Returns the current unexpired lease, removing an expired entry.
    pub async fn get_lease(&self, volume_id: &str) -> Result<Option<VolumeLease>, AppError> {
        VolumeId::new(volume_id)?;
        let now = now_ms();
        let mut state = self.state.lock().await;
        let expired = state
            .leases
            .get(volume_id)
            .is_some_and(|lease| lease.is_expired(now));
        if expired {
            state.leases.remove(volume_id);
            self.persist_locked(&mut state).await?;
            return Ok(None);
        }
        Ok(state.leases.get(volume_id).cloned())
    }

    /// Validates that `node_name` may attach/stage the volume: it must hold
    /// an unexpired lease for it.
    pub async fn validate_attachment_lease(
        &self,
        volume_id: &str,
        node_name: &str,
    ) -> Result<VolumeLease, AppError> {
        VolumeId::new(volume_id)?;
        let now = now_ms();
        let mut state = self.state.lock().await;
        if !state.volumes.contains_key(volume_id) {
            return Err(AppError::NotFound(format!("volume {volume_id} not found")));
        }
        let Some(lease) = state.leases.get(volume_id).cloned() else {
            return Err(AppError::FailedPrecondition(format!(
                "volume {volume_id} has no attachment lease"
            )));
        };
        if lease.is_expired(now) {
            state.leases.remove(volume_id);
            self.persist_locked(&mut state).await?;
            return Err(AppError::FailedPrecondition(format!(
                "volume {volume_id} lease has expired"
            )));
        }
        if lease.owner_node != node_name {
            return Err(AppError::PermissionDenied(format!(
                "volume {volume_id} lease is held by {}",
                lease.owner_node
            )));
        }
        Ok(lease)
    }

    // -----------------------------------------------------------------------
    // Data path through the replication coordinator
    // -----------------------------------------------------------------------

    async fn targets_for_volume(&self, volume: &Volume) -> Result<Vec<ReplicaTarget>, AppError> {
        let mut targets = Vec::new();
        for replica in &volume.replicas {
            if !replica.status.is_available() {
                continue;
            }
            let agent = self.agent_for(&replica.node_id)?;
            targets.push(ReplicaTarget {
                node_id: replica.node_id.clone(),
                replica_id: replica.id.clone(),
                agent,
            });
        }
        if targets.is_empty() {
            return Err(AppError::Unavailable(format!(
                "volume {} has no reachable healthy replicas",
                volume.id
            )));
        }
        Ok(targets)
    }

    pub async fn write_data(
        &self,
        volume_id: &str,
        offset: u64,
        data: Vec<u8>,
    ) -> Result<WriteOutcome, AppError> {
        let volume = self
            .get_volume(volume_id)
            .await?
            .ok_or_else(|| AppError::NotFound(format!("volume {volume_id} not found")))?;
        if volume.status == VolumeStatus::Deleting {
            return Err(AppError::FailedPrecondition("volume is deleting".into()));
        }
        let targets = self.targets_for_volume(&volume).await?;
        self.coordinator
            .write(
                &volume.id,
                volume.epoch,
                volume.spec.replication_factor,
                &targets,
                offset,
                data,
            )
            .await
    }

    pub async fn read_data(
        &self,
        volume_id: &str,
        offset: u64,
        length: u32,
    ) -> Result<Vec<u8>, AppError> {
        let volume = self
            .get_volume(volume_id)
            .await?
            .ok_or_else(|| AppError::NotFound(format!("volume {volume_id} not found")))?;
        let targets = self.targets_for_volume(&volume).await?;
        self.coordinator
            .read(&volume.id, &targets, offset, length)
            .await
    }

    /// Returns the route a node-local data-path server needs to reach healthy
    /// replicas. This is metadata only: the caller talks to agents directly,
    /// so the control plane is not in the per-I/O path.
    ///
    /// Only replicas marked available on Ready nodes are included. Offline
    /// nodes are skipped because they cannot serve I/O, and an empty result is
    /// an error rather than a route that would fail on every request.
    pub async fn volume_route_info(&self, volume_id: &str) -> Result<VolumeRouteInfo, AppError> {
        let volume_id_typed = VolumeId::new(volume_id)?;
        let state = self.state.lock().await;
        let volume = state
            .volumes
            .get(volume_id)
            .ok_or_else(|| AppError::NotFound(format!("volume {volume_id} not found")))?;
        if volume.status == VolumeStatus::Deleting {
            return Err(AppError::FailedPrecondition(format!(
                "volume {volume_id} is deleting"
            )));
        }
        let mut replicas = Vec::new();
        for replica in &volume.replicas {
            if !replica.status.is_available() {
                continue;
            }
            let Some(node) = state.nodes.get(replica.node_id.as_str()) else {
                continue;
            };
            if node.status != NodeStatus::Ready {
                continue;
            }
            replicas.push(VolumeRouteReplicaInfo {
                node_id: replica.node_id.clone(),
                replica_id: replica.id.clone(),
                endpoint: node.address.clone(),
            });
        }
        if replicas.is_empty() {
            return Err(AppError::Unavailable(format!(
                "volume {volume_id} has no healthy replicas on ready nodes"
            )));
        }
        Ok(VolumeRouteInfo {
            volume_id: volume_id_typed,
            epoch: volume.epoch,
            size_bytes: volume.spec.size_bytes,
            replication_factor: volume.spec.replication_factor,
            replicas,
        })
    }

    // -----------------------------------------------------------------------
    // Health monitoring and recovery
    // -----------------------------------------------------------------------

    pub async fn reconcile(&self) -> Result<ReconcileReport, AppError> {
        let mut report = ReconcileReport::default();
        let mut state = self.state.lock().await;
        let now = now_ms();

        // 1. Mark nodes that stopped sending heartbeats as offline.
        for node in state.nodes.values_mut() {
            if node.status != NodeStatus::Offline
                && now.saturating_sub(node.last_heartbeat_ms) > self.config.node_timeout_ms
            {
                node.status = NodeStatus::Offline;
                report.nodes_marked_offline += 1;
            }
        }

        let offline_nodes: HashSet<String> = state
            .nodes
            .values()
            .filter(|node| node.status == NodeStatus::Offline)
            .map(|node| node.id.to_string())
            .collect();

        for volume in state.volumes.values_mut() {
            if volume.status == VolumeStatus::Deleting {
                continue;
            }
            for replica in &mut volume.replicas {
                if offline_nodes.contains(replica.node_id.as_str()) && replica.status.is_available()
                {
                    replica.status = ReplicaStatus::Offline;
                    replica.error = "node offline".to_string();
                    report.replicas_marked_offline += 1;
                }
            }
            volume.refresh_status();
        }

        // 2. Rebuild replicas for degraded or failed volumes.
        let volume_ids: Vec<String> = state
            .volumes
            .iter()
            .filter(|(_, volume)| {
                volume.status != VolumeStatus::Deleting
                    && volume.healthy_replicas() < volume.spec.replication_factor as usize
            })
            .map(|(id, _)| id.clone())
            .collect();

        let mut fence_changed = false;
        for volume_id in volume_ids {
            let now = now_ms();
            // Refuse rebuild while the volume has an active writer lease.
            if let Some(lease) = state.leases.get(&volume_id).cloned() {
                if !lease.is_expired(now) {
                    report.errors.push(format!(
                        "{volume_id}: rebuild refused while lease {} on {} is active",
                        lease.lease_id, lease.owner_node
                    ));
                    continue;
                }
                state.leases.remove(&volume_id);
            }
            let Some(volume) = state.volumes.get(&volume_id).cloned() else {
                continue;
            };
            let healthy_replicas: Vec<Replica> = volume
                .replicas
                .iter()
                .filter(|replica| replica.status.is_available())
                .cloned()
                .collect();
            if healthy_replicas.is_empty() {
                report.volumes_unrecoverable.push(volume_id.clone());
                continue;
            }
            let target_rf = volume.spec.replication_factor as usize;
            let missing = target_rf.saturating_sub(healthy_replicas.len());
            if missing == 0 {
                continue;
            }

            let mut healthy_targets = Vec::new();
            for replica in &healthy_replicas {
                if let Ok(agent) = self.agent_for(&replica.node_id) {
                    healthy_targets.push(ReplicaTarget {
                        node_id: replica.node_id.clone(),
                        replica_id: replica.id.clone(),
                        agent,
                    });
                }
            }
            if healthy_targets.is_empty() {
                report.volumes_unrecoverable.push(volume_id.clone());
                continue;
            }
            let required = volume.quorum();
            let strict = healthy_targets.len() >= required;

            // Compute the committed sequence by quorum and record which
            // healthy replicas actually hold it. A degraded singleton (fewer
            // healthy replicas than quorum) can still rebuild from its sole
            // source to keep data available.
            let committed_seq = if strict {
                match self
                    .coordinator
                    .committed_sequence(&volume.id, volume.epoch, required, &healthy_targets)
                    .await
                {
                    Ok(seq) => Some(seq),
                    Err(error) => {
                        report.errors.push(format!("{volume_id}: {error}"));
                        continue;
                    }
                }
            } else {
                None
            };
            let mut committed_sources: HashSet<String> = HashSet::new();
            if let Some(expected) = committed_seq {
                for target in &healthy_targets {
                    let status = target
                        .agent
                        .replica_status(crate::proto::ksp::ReplicaStatusRequest {
                            volume_id: volume.id.to_string(),
                            replica_id: target.replica_id.to_string(),
                        })
                        .await;
                    let matches = match status {
                        Ok(response) if response.ok => {
                            response
                                .replica
                                .as_ref()
                                .is_some_and(|descriptor| descriptor.epoch == volume.epoch)
                                && response.applied_seq == expected
                        }
                        _ => false,
                    };
                    if matches {
                        committed_sources.insert(target.node_id.to_string());
                    }
                }
            } else {
                for target in &healthy_targets {
                    committed_sources.insert(target.node_id.to_string());
                }
            }
            if committed_sources.is_empty() {
                report.errors.push(format!(
                    "{volume_id}: no healthy replica holds committed sequence {committed_seq:?}"
                ));
                continue;
            }

            let exclude: Vec<NodeId> = healthy_replicas
                .iter()
                .map(|replica| replica.node_id.clone())
                .collect();
            let candidates =
                match PlacementEngine::select_for_spec(&state, &volume.spec, missing, exclude) {
                    Ok(candidates) => candidates,
                    Err(error) => {
                        report.errors.push(format!("{volume_id}: {error}"));
                        continue;
                    }
                };

            // Fence all healthy replicas at the new epoch and abort when the
            // fence does not reach the required quorum.
            let mut epoch = state.allocate_epoch();
            while epoch <= volume.epoch {
                epoch = state.allocate_epoch();
            }
            let fence_failures = self
                .coordinator
                .fence_replicas(&volume.id, epoch, &healthy_targets)
                .await;
            let failed_nodes: HashSet<String> = fence_failures
                .iter()
                .map(|(node, _)| node.clone())
                .collect();
            let fence_acked: Vec<ReplicaTarget> = healthy_targets
                .iter()
                .filter(|target| !failed_nodes.contains(target.node_id.as_str()))
                .cloned()
                .collect();
            let fence_required = if strict {
                required
            } else {
                healthy_targets.len()
            };
            if fence_acked.len() < fence_required {
                report.errors.push(format!(
                    "{volume_id}: fence at epoch {epoch} reached {}/{} replicas; rebuild aborted: {fence_failures:?}",
                    fence_acked.len(),
                    fence_required
                ));
                continue;
            }

            // Source only from fence-acked replicas that held the committed
            // sequence before fencing.
            let Some(source) = fence_acked
                .iter()
                .find(|target| committed_sources.contains(target.node_id.as_str()))
                .cloned()
            else {
                report.errors.push(format!(
                    "{volume_id}: no fence-acked replica at committed sequence {committed_seq:?}"
                ));
                continue;
            };

            if let Some(current) = state.volumes.get_mut(&volume_id) {
                current.epoch = epoch;
                for replica in &mut current.replicas {
                    if replica.status.is_available() {
                        replica.epoch = epoch;
                    }
                }
            }
            fence_changed = true;

            let mut rebuilt = 0usize;
            let mut new_replicas: Vec<Replica> = Vec::new();
            for node_id in candidates {
                let agent = match self.agent_for(&node_id) {
                    Ok(agent) => agent,
                    Err(error) => {
                        report.errors.push(format!("{volume_id}: {error}"));
                        continue;
                    }
                };
                let replica_id = ReplicaId::generate();
                let created = agent
                    .create_replica(CreateReplicaRequest {
                        volume_id: volume.id.to_string(),
                        replica_id: replica_id.to_string(),
                        size_bytes: volume.spec.size_bytes,
                        epoch,
                    })
                    .await;
                if let Err(error) = created {
                    report
                        .errors
                        .push(format!("{volume_id}: create on {node_id} failed: {error}"));
                    continue;
                }
                let target = ReplicaTarget {
                    node_id: node_id.clone(),
                    replica_id: replica_id.clone(),
                    agent: Arc::clone(&agent),
                };
                match self
                    .coordinator
                    .sync_replica(&volume.id, epoch, volume.spec.size_bytes, &source, &target)
                    .await
                {
                    Ok(sync) => {
                        rebuilt += 1;
                        report.replicas_rebuilt += 1;
                        self.metrics.counter_inc(
                            names::REPLICA_REBUILDS_TOTAL,
                            &[("node", node_id.as_str())],
                        );
                        new_replicas.push(Replica {
                            id: replica_id,
                            node_id: node_id.clone(),
                            status: ReplicaStatus::Healthy,
                            size_bytes: volume.spec.size_bytes,
                            used_bytes: sync.bytes_synced,
                            epoch,
                            error: String::new(),
                        });
                        if let Some(node) = state.nodes.get_mut(node_id.as_str()) {
                            node.used_bytes =
                                node.used_bytes.saturating_add(volume.spec.size_bytes);
                        }
                    }
                    Err(error) => {
                        report
                            .errors
                            .push(format!("{volume_id}: sync to {node_id} failed: {error}"));
                        // Remove the half-built replica from the target node.
                        let _ = agent
                            .delete_replica(DeleteReplicaRequest {
                                volume_id: volume.id.to_string(),
                                replica_id: replica_id.to_string(),
                                epoch,
                            })
                            .await;
                    }
                }
            }

            if rebuilt > 0
                && let Some(current) = state.volumes.get_mut(&volume_id)
            {
                // Keep healthy replicas (at the new epoch), replace
                // unavailable replicas with the rebuilt ones.
                let mut kept: Vec<Replica> = current
                    .replicas
                    .iter()
                    .filter(|replica| replica.status.is_available())
                    .cloned()
                    .map(|mut replica| {
                        replica.epoch = epoch;
                        replica
                    })
                    .collect();
                kept.extend(new_replicas);
                kept.truncate(target_rf);
                current.replicas = kept;
                current.epoch = epoch;
                current.error.clear();
                current.refresh_status();
                report.volumes_recovered += 1;
            }
        }

        if report.changed() || fence_changed {
            self.persist_locked(&mut state).await?;
        }
        // Update health and capacity metrics.
        for node in state.nodes.values() {
            self.metrics.gauge_set(
                names::NODE_HEALTHY,
                &[("node", node.id.as_str())],
                if node.status == NodeStatus::Ready {
                    1.0
                } else {
                    0.0
                },
            );
            self.metrics.gauge_set(
                names::POOL_USED_BYTES,
                &[("node", node.id.as_str())],
                node.used_bytes as f64,
            );
            self.metrics.gauge_set(
                names::POOL_FREE_BYTES,
                &[("node", node.id.as_str())],
                node.available_bytes() as f64,
            );
        }
        for volume in state.volumes.values() {
            self.metrics.gauge_set(
                names::VOLUME_HEALTHY_REPLICAS,
                &[("volume", volume.id.as_str())],
                volume.healthy_replicas() as f64,
            );
            self.metrics.gauge_set(
                names::VOLUME_REPLICATION_FACTOR,
                &[("volume", volume.id.as_str())],
                volume.spec.replication_factor as f64,
            );
        }
        Ok(report)
    }

    pub async fn cluster_status(&self) -> Result<ClusterStatusResponse, AppError> {
        let state = self.state.lock().await;
        Ok(ClusterStatusResponse {
            nodes: state.nodes.values().map(node_to_summary).collect(),
            total_capacity_bytes: state.total_capacity_bytes(),
            used_capacity_bytes: state.total_used_bytes(),
            volume_count: state.volumes.len() as u32,
            next_epoch: state.next_epoch,
        })
    }

    pub async fn volume_proto(
        &self,
        volume_id: &str,
    ) -> Result<Option<crate::proto::ksp::VolumeDescriptor>, AppError> {
        Ok(self
            .get_volume(volume_id)
            .await?
            .as_ref()
            .map(volume_to_proto))
    }

    // -----------------------------------------------------------------------
    // Phase 4: autopilot, metrics and enhanced automation
    // -----------------------------------------------------------------------

    /// Adds healthy replicas until the target replication factor is met.
    /// New replicas are synchronized from an existing healthy replica and
    /// rolled back on any failure so the volume is not left partially grown.
    pub async fn add_replica(
        &self,
        volume_id: &str,
        target_replication_factor: u32,
    ) -> Result<Volume, AppError> {
        VolumeId::new(volume_id)?;
        if target_replication_factor == 0
            || target_replication_factor > crate::core::domain::MAX_REPLICATION_FACTOR
        {
            return Err(AppError::InvalidArgument(format!(
                "replication factor must be between 1 and {}",
                crate::core::domain::MAX_REPLICATION_FACTOR
            )));
        }
        let mut state = self.state.lock().await;
        let volume = state
            .volumes
            .get(volume_id)
            .cloned()
            .ok_or_else(|| AppError::NotFound(format!("volume {volume_id} not found")))?;
        if volume.status == VolumeStatus::Deleting {
            return Err(AppError::FailedPrecondition(format!(
                "volume {volume_id} is deleting"
            )));
        }
        if target_replication_factor <= volume.spec.replication_factor {
            if target_replication_factor == volume.spec.replication_factor {
                return Ok(volume);
            }
            return Err(AppError::InvalidArgument(
                "replication factor cannot be decreased".into(),
            ));
        }
        let missing =
            target_replication_factor.saturating_sub(volume.healthy_replicas() as u32) as usize;
        let mut spec = volume.spec.clone();
        spec.replication_factor = target_replication_factor;
        let mut epoch = volume.epoch;
        let mut new_replicas: Vec<Replica> = Vec::new();
        if missing > 0 {
            let source_replica = volume
                .replicas
                .iter()
                .find(|replica| replica.status.is_available())
                .cloned()
                .ok_or_else(|| {
                    AppError::FailedPrecondition(format!(
                        "volume {volume_id} has no healthy replica to synchronize from"
                    ))
                })?;
            let source_agent = self.agent_for(&source_replica.node_id)?;
            let source = ReplicaTarget {
                node_id: source_replica.node_id.clone(),
                replica_id: source_replica.id.clone(),
                agent: source_agent,
            };
            let exclude: Vec<NodeId> = volume
                .replicas
                .iter()
                .map(|replica| replica.node_id.clone())
                .collect();
            let candidates = PlacementEngine::select_for_spec(&state, &spec, missing, exclude)?;
            if candidates.len() < missing {
                return Err(AppError::Unavailable(format!(
                    "only {} candidate nodes available for {missing} additional replicas",
                    candidates.len()
                )));
            }
            epoch = state.allocate_epoch();
            while epoch <= volume.epoch {
                epoch = state.allocate_epoch();
            }
            let mut created: Vec<(Arc<dyn AgentApi>, ReplicaId)> = Vec::new();
            for node_id in candidates.into_iter().take(missing) {
                let agent = match self.agent_for(&node_id) {
                    Ok(agent) => agent,
                    Err(error) => {
                        rollback_added_replicas(&created, volume_id, epoch).await;
                        return Err(error);
                    }
                };
                let replica_id = ReplicaId::generate();
                if let Err(error) = agent
                    .create_replica(CreateReplicaRequest {
                        volume_id: volume_id.to_string(),
                        replica_id: replica_id.to_string(),
                        size_bytes: spec.size_bytes,
                        epoch,
                    })
                    .await
                {
                    rollback_added_replicas(&created, volume_id, epoch).await;
                    return Err(AppError::Unavailable(format!(
                        "failed to create additional replica on {node_id}: {error}"
                    )));
                }
                let target = ReplicaTarget {
                    node_id: node_id.clone(),
                    replica_id: replica_id.clone(),
                    agent: Arc::clone(&agent),
                };
                match self
                    .coordinator
                    .sync_replica(&volume.id, epoch, spec.size_bytes, &source, &target)
                    .await
                {
                    Ok(_) => {
                        created.push((Arc::clone(&agent), replica_id.clone()));
                        new_replicas.push(Replica {
                            id: replica_id,
                            node_id,
                            status: ReplicaStatus::Healthy,
                            size_bytes: spec.size_bytes,
                            used_bytes: 0,
                            epoch,
                            error: String::new(),
                        });
                    }
                    Err(error) => {
                        let _ = agent
                            .delete_replica(DeleteReplicaRequest {
                                volume_id: volume_id.to_string(),
                                replica_id: replica_id.to_string(),
                                epoch,
                            })
                            .await;
                        rollback_added_replicas(&created, volume_id, epoch).await;
                        return Err(AppError::Unavailable(format!(
                            "failed to synchronize additional replica on {node_id}: {error}"
                        )));
                    }
                }
            }
        }
        let result = {
            let Some(current) = state.volumes.get_mut(volume_id) else {
                return Err(AppError::NotFound(format!("volume {volume_id} not found")));
            };
            if missing > 0 {
                for replica in &mut current.replicas {
                    if replica.status.is_available() {
                        replica.epoch = epoch;
                    }
                }
                current.epoch = epoch;
            }
            for replica in &new_replicas {
                current.replicas.push(replica.clone());
            }
            current.spec.replication_factor = target_replication_factor;
            current.refresh_status();
            current.clone()
        };
        for replica in &new_replicas {
            if let Some(node) = state.nodes.get_mut(replica.node_id.as_str()) {
                node.used_bytes = node.used_bytes.saturating_add(spec.size_bytes);
            }
        }
        self.persist_locked(&mut state).await?;
        self.metrics
            .counter_inc(names::VOLUME_OPS_TOTAL, &[("op", "add_replica")]);
        Ok(result)
    }

    /// Expands logical pool capacity at the control plane. Local engine
    /// capacity is still provisioned by the node operator; this keeps the
    /// control-plane accounting and autopilot action meaningful and atomic.
    pub async fn expand_pool(
        &self,
        node_id: &str,
        new_capacity_bytes: u64,
    ) -> Result<StorageNode, AppError> {
        let node_id_typed = NodeId::new(node_id.to_string())?;
        if new_capacity_bytes == 0 {
            return Err(AppError::InvalidArgument(
                "pool capacity must be positive".into(),
            ));
        }
        let mut state = self.state.lock().await;
        let Some(node) = state.nodes.get_mut(node_id_typed.as_str()) else {
            return Err(AppError::NotFound(format!("node {node_id} not registered")));
        };
        if new_capacity_bytes < node.capacity_bytes {
            return Err(AppError::InvalidArgument(
                "pool shrink is not supported".into(),
            ));
        }
        if new_capacity_bytes == node.capacity_bytes {
            return Ok(node.clone());
        }
        if new_capacity_bytes < node.used_bytes {
            return Err(AppError::FailedPrecondition(format!(
                "pool capacity {new_capacity_bytes} is below used bytes {}",
                node.used_bytes
            )));
        }
        node.capacity_bytes = new_capacity_bytes;
        let updated = node.clone();
        self.persist_locked(&mut state).await?;
        Ok(updated)
    }

    /// Collects all supported cluster metrics into the in-memory store.
    pub async fn collect_metrics(&self) -> Result<Vec<MetricData>, AppError> {
        let state = self.state.lock().await;
        let (samples, timestamp_ms) = collect_metrics(&state);
        sync_state_metrics(&self.metrics, &state);
        drop(state);
        self.metric_store.replace(samples.clone(), timestamp_ms);
        Ok(samples)
    }

    /// Refreshes every gauge and the in-memory metric store. Used by HTTP
    /// `/metrics` scrapes and by background maintenance.
    pub async fn refresh_metrics(&self) -> Result<(), AppError> {
        let state = self.state.lock().await;
        sync_state_metrics(&self.metrics, &state);
        drop(state);
        self.refresh_autopilot_gauges();
        self.collect_metrics().await?;
        Ok(())
    }

    pub async fn query_metrics(&self, query: &MetricQuery) -> Result<GetMetricsResponse, AppError> {
        self.collect_metrics().await?;
        let metrics = self.metric_store.query(query);
        Ok(GetMetricsResponse {
            metrics,
            collected_at_ms: self.metric_store.collected_at_ms(),
        })
    }

    /// Queries a node agent for pool and volume metrics and caches them.
    pub async fn node_metrics(&self, node_name: &str) -> Result<GetNodeMetricsResponse, AppError> {
        let node_id = NodeId::new(node_name.to_string())?;
        {
            let state = self.state.lock().await;
            if !state.nodes.contains_key(node_name) {
                return Err(AppError::NotFound(format!(
                    "node {node_name} not registered"
                )));
            }
        }
        let agent = self.agent_for(&node_id)?;
        let mut response = agent
            .get_node_metrics(GetNodeMetricsRequest {
                node_name: node_name.to_string(),
            })
            .await?;
        if response.node_name.is_empty() {
            response.node_name = node_name.to_string();
        }
        let timestamp_ms = now_ms();
        let samples = node_response_samples(node_name, &response, timestamp_ms);
        self.metric_store.upsert(samples, timestamp_ms);
        Ok(response)
    }

    pub fn apply_autopilot_rule(
        &self,
        rule: ProtoAutopilotRule,
    ) -> Result<ProtoAutopilotRule, AppError> {
        let rule = AutopilotRule::from_proto(rule)?;
        let stored = self.autopilot.upsert_rule(rule)?;
        self.refresh_autopilot_gauges();
        Ok(stored.to_proto())
    }

    pub fn delete_autopilot_rule(&self, name: &str) -> bool {
        let removed = self.autopilot.remove_rule(name).is_some();
        self.refresh_autopilot_gauges();
        removed
    }

    pub fn list_autopilot_rules(&self) -> Vec<AutopilotRule> {
        self.autopilot.list_rules()
    }

    pub fn get_autopilot_rules(&self) -> GetAutopilotRulesResponse {
        GetAutopilotRulesResponse {
            rules: self
                .autopilot
                .list_rules()
                .iter()
                .map(AutopilotRule::to_proto)
                .collect(),
        }
    }

    pub fn get_autopilot_history(
        &self,
        request: &GetAutopilotHistoryRequest,
    ) -> GetAutopilotHistoryResponse {
        GetAutopilotHistoryResponse {
            actions: self
                .autopilot
                .audit_recent(request.limit as usize, &request.rule_name),
        }
    }

    fn refresh_autopilot_gauges(&self) {
        self.metrics.gauge_set(
            names::AUTOPILOT_RULES,
            &[],
            self.autopilot.rule_count() as f64,
        );
        let pending = self
            .autopilot
            .audit_recent(0, "")
            .iter()
            .filter(|action| action.status == "PendingApproval")
            .count();
        self.metrics
            .gauge_set(names::AUTOPILOT_PENDING_APPROVALS, &[], pending as f64);
    }

    /// Evaluates all enabled autopilot rules against current cluster state.
    /// Autopilot is opt-in and returns an error while disabled.
    pub async fn evaluate_autopilot(&self) -> Result<EvaluationReport, AppError> {
        if !self.config.enable_autopilot {
            return Err(AppError::FailedPrecondition(
                "autopilot is disabled; set enable_autopilot=true".into(),
            ));
        }
        let snapshots = {
            let state = self.state.lock().await;
            let snapshots = snapshots_from_state(
                state.volumes.values().cloned(),
                state.nodes.values().cloned(),
            );
            let (samples, timestamp_ms) = collect_metrics(&state);
            sync_state_metrics(&self.metrics, &state);
            drop(state);
            self.metric_store.replace(samples, timestamp_ms);
            snapshots
        };
        let report = self
            .autopilot
            .evaluate(&snapshots, self, &self.metrics)
            .await?;
        self.refresh_autopilot_gauges();
        let _ = self.collect_metrics().await;
        Ok(report)
    }

    pub async fn execute_autopilot_action(
        &self,
        request: ExecuteAutopilotActionRequest,
    ) -> Result<ExecuteAutopilotActionResponse, AppError> {
        if !self.config.enable_autopilot {
            return Err(AppError::FailedPrecondition(
                "autopilot is disabled; set enable_autopilot=true".into(),
            ));
        }
        let response = self
            .autopilot
            .execute_manual(&request, self, &self.metrics)
            .await?;
        self.refresh_autopilot_gauges();
        let _ = self.collect_metrics().await;
        Ok(response)
    }

    /// JSON summary used by the HTTP `/status` endpoint.
    pub async fn status_summary(&self) -> serde_json::Value {
        let state = self.state.lock().await;
        let total_nodes = state.nodes.len();
        let ready_nodes = state
            .nodes
            .values()
            .filter(|node| node.status == NodeStatus::Ready)
            .count();
        let offline_nodes = state
            .nodes
            .values()
            .filter(|node| node.status == NodeStatus::Offline)
            .count();
        let total_volumes = state.volumes.len();
        let healthy_volumes = state
            .volumes
            .values()
            .filter(|volume| {
                matches!(
                    volume.status,
                    VolumeStatus::Available | VolumeStatus::Attached
                )
            })
            .count();
        let degraded_volumes = state
            .volumes
            .values()
            .filter(|volume| volume.status == VolumeStatus::Degraded)
            .count();
        let failed_volumes = state
            .volumes
            .values()
            .filter(|volume| volume.status == VolumeStatus::Failed)
            .count();
        let total_capacity = state.total_capacity_bytes();
        let used_capacity = state.total_used_bytes();
        let available = total_capacity.saturating_sub(used_capacity);
        let used_percent = if total_capacity > 0 {
            used_capacity as f64 * 100.0 / total_capacity as f64
        } else {
            0.0
        };
        drop(state);

        let rules = self.autopilot.list_rules();
        let history = self.autopilot.audit_recent(0, "");
        let pending = history
            .iter()
            .filter(|action| action.status == "PendingApproval")
            .count();
        let last_action = history.first().map(crate::autopilot::audit::action_to_json);
        serde_json::json!({
            "status": if ready_nodes > 0 || total_nodes == 0 { "ok" } else { "degraded" },
            "version": crate::VERSION,
            "timestamp_ms": now_ms(),
            "nodes": {
                "total": total_nodes,
                "ready": ready_nodes,
                "offline": offline_nodes,
            },
            "volumes": {
                "total": total_volumes,
                "healthy": healthy_volumes,
                "degraded": degraded_volumes,
                "failed": failed_volumes,
            },
            "capacity": {
                "total_bytes": total_capacity,
                "used_bytes": used_capacity,
                "available_bytes": available,
                "used_percent": used_percent,
            },
            "autopilot": {
                "enabled": self.config.enable_autopilot,
                "dry_run": self.config.autopilot_dry_run,
                "approval_required": self.config.autopilot_approval_required,
                "evaluation_interval_ms": self.config.autopilot_evaluation_interval_ms,
                "rules": rules.len(),
                "history_count": history.len(),
                "pending_approvals": pending,
                "last_action": last_action,
            }
        })
    }
}

async fn rollback_added_replicas(
    created: &[(Arc<dyn AgentApi>, ReplicaId)],
    volume_id: &str,
    epoch: u64,
) {
    for (agent, replica_id) in created {
        let _ = agent
            .delete_replica(DeleteReplicaRequest {
                volume_id: volume_id.to_string(),
                replica_id: replica_id.to_string(),
                epoch,
            })
            .await;
    }
}

#[async_trait]
impl AutopilotActionExecutor for ControlPlane {
    async fn execute_expand_volume(
        &self,
        volume_id: &str,
        new_size_bytes: u64,
    ) -> Result<String, AppError> {
        let current = self
            .get_volume(volume_id)
            .await?
            .ok_or_else(|| AppError::NotFound(format!("volume {volume_id} not found")))?;
        if new_size_bytes == current.spec.size_bytes {
            return Ok(format!(
                "volume {volume_id} already at {} bytes",
                new_size_bytes
            ));
        }
        let volume = self.expand_volume(volume_id, new_size_bytes).await?;
        Ok(format!(
            "expanded volume {} to {} bytes at epoch {}",
            volume.id, volume.spec.size_bytes, volume.epoch
        ))
    }

    async fn execute_add_replica(
        &self,
        volume_id: &str,
        replication_factor: u32,
    ) -> Result<String, AppError> {
        let volume = self.add_replica(volume_id, replication_factor).await?;
        Ok(format!(
            "volume {} now has replication factor {} with {} healthy replicas",
            volume.id,
            volume.spec.replication_factor,
            volume.healthy_replicas()
        ))
    }

    async fn execute_expand_pool(
        &self,
        node_id: &str,
        new_capacity_bytes: u64,
    ) -> Result<String, AppError> {
        let node = self.expand_pool(node_id, new_capacity_bytes).await?;
        Ok(format!(
            "pool capacity on node {} is now {} bytes",
            node.id, node.capacity_bytes
        ))
    }

    async fn execute_alert(
        &self,
        rule_name: &str,
        target_type: &str,
        target_id: &str,
        message: &str,
    ) -> Result<String, AppError> {
        tracing::warn!(
            rule = rule_name,
            target = %format!("{target_type}:{target_id}"),
            message = message,
            "autopilot alert"
        );
        Ok(format!(
            "alert emitted for {target_type}:{target_id}: {message}"
        ))
    }

    async fn lookup_resource(
        &self,
        resource_type: &str,
        resource_id: &str,
    ) -> Result<Option<ResourceSnapshot>, AppError> {
        let state = self.state.lock().await;
        let snapshot = match resource_type {
            "volume" => state
                .volumes
                .get(resource_id)
                .or_else(|| state.find_volume_by_name(resource_id))
                .map(volume_snapshot),
            "pool" | "node" => state.nodes.get(resource_id).map(pool_snapshot),
            _ => None,
        };
        Ok(snapshot)
    }
}

trait ReplicaIdMatch {
    fn replica_id_matches(&self, value: &str) -> bool;
}

impl ReplicaIdMatch for Replica {
    fn replica_id_matches(&self, value: &str) -> bool {
        self.id.as_str() == value
    }
}

#[async_trait]
impl HttpProvider for ControlPlane {
    async fn status_json(&self) -> Result<serde_json::Value, AppError> {
        Ok(self.status_summary().await)
    }

    async fn audit_json(&self, limit: usize) -> Result<serde_json::Value, AppError> {
        let actions: Vec<serde_json::Value> = if limit == 0 {
            Vec::new()
        } else {
            self.autopilot
                .audit_recent(limit, "")
                .iter()
                .map(crate::autopilot::audit::action_to_json)
                .collect()
        };
        Ok(serde_json::json!({
            "actions": actions,
            "count": actions.len(),
            "limit": limit,
        }))
    }

    async fn refresh_metrics(&self) -> Result<(), AppError> {
        ControlPlane::refresh_metrics(self).await
    }
}
