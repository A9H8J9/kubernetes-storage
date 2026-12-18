//! Agent client abstraction used by the control plane.
//!
//! The control plane talks to nodes through `AgentApi`. Two implementations
//! exist: an in-process one for tests and local setups, and a gRPC client for
//! real deployments.

use std::sync::Arc;

use async_trait::async_trait;
use tonic::metadata::MetadataValue;
use tonic::transport::Channel;

use crate::agent::service::AgentService;
use crate::core::error::AppError;
use crate::observability::audit_event;
use crate::proto::ksp::node_agent_client::NodeAgentClient;
use crate::proto::ksp::{
    AgentDeleteSnapshotRequest, AgentDeleteSnapshotResponse, AgentHealthRequest,
    AgentHealthResponse, CloneReplicaRequest, CommitSnapshotRequest, CreateReplicaRequest,
    DeleteReplicaRequest, DeleteReplicaResponse, Empty, ExpandReplicaRequest,
    GetNodeMetricsRequest, GetNodeMetricsResponse, ListReplicasRequest, ListReplicasResponse,
    NodeInventory, PrepareSnapshotRequest, ReadBlocksRequest, ReadBlocksResponse,
    ReadSnapshotRequest, ReadSnapshotResponse, ReplicaDescriptor, ReplicaStatusRequest,
    ReplicaStatusResponse, RollbackExpandReplicaRequest, SetLeaseRequest, SetLeaseResponse,
    SnapshotResponse, WriteBlocksRequest, WriteBlocksResponse,
};

pub const TOKEN_HEADER: &str = "x-ksp-token";

#[async_trait]
pub trait AgentApi: Send + Sync {
    async fn health(&self) -> Result<AgentHealthResponse, AppError>;
    async fn get_inventory(&self) -> Result<NodeInventory, AppError>;
    async fn create_replica(
        &self,
        request: CreateReplicaRequest,
    ) -> Result<ReplicaDescriptor, AppError>;
    async fn delete_replica(
        &self,
        request: DeleteReplicaRequest,
    ) -> Result<DeleteReplicaResponse, AppError>;
    async fn expand_replica(
        &self,
        request: ExpandReplicaRequest,
    ) -> Result<ReplicaDescriptor, AppError>;
    async fn rollback_expand_replica(
        &self,
        _request: RollbackExpandReplicaRequest,
    ) -> Result<ReplicaDescriptor, AppError> {
        Err(AppError::Unavailable(
            "resize rollback is not supported by this agent transport".into(),
        ))
    }
    async fn write_blocks(
        &self,
        request: WriteBlocksRequest,
    ) -> Result<WriteBlocksResponse, AppError>;
    async fn read_blocks(&self, request: ReadBlocksRequest)
    -> Result<ReadBlocksResponse, AppError>;
    async fn replica_status(
        &self,
        request: ReplicaStatusRequest,
    ) -> Result<ReplicaStatusResponse, AppError>;
    async fn list_replicas(
        &self,
        request: ListReplicasRequest,
    ) -> Result<ListReplicasResponse, AppError>;
    async fn set_lease(&self, request: SetLeaseRequest) -> Result<SetLeaseResponse, AppError>;

    async fn prepare_snapshot(
        &self,
        _request: PrepareSnapshotRequest,
    ) -> Result<SnapshotResponse, AppError> {
        Err(AppError::Unavailable(
            "snapshots are not supported by this agent transport".into(),
        ))
    }
    async fn commit_snapshot(
        &self,
        _request: CommitSnapshotRequest,
    ) -> Result<SnapshotResponse, AppError> {
        Err(AppError::Unavailable(
            "snapshots are not supported by this agent transport".into(),
        ))
    }
    async fn delete_snapshot(
        &self,
        _request: AgentDeleteSnapshotRequest,
    ) -> Result<AgentDeleteSnapshotResponse, AppError> {
        Err(AppError::Unavailable(
            "snapshots are not supported by this agent transport".into(),
        ))
    }
    async fn read_snapshot(
        &self,
        _request: ReadSnapshotRequest,
    ) -> Result<ReadSnapshotResponse, AppError> {
        Err(AppError::Unavailable(
            "snapshots are not supported by this agent transport".into(),
        ))
    }
    async fn clone_replica(
        &self,
        _request: CloneReplicaRequest,
    ) -> Result<ReplicaDescriptor, AppError> {
        Err(AppError::Unavailable(
            "clones are not supported by this agent transport".into(),
        ))
    }

    async fn get_node_metrics(
        &self,
        _request: GetNodeMetricsRequest,
    ) -> Result<GetNodeMetricsResponse, AppError> {
        Err(AppError::Unavailable(
            "node metrics are not supported by this agent transport".into(),
        ))
    }
}

/// Direct in-process adapter around an agent service.
pub struct InProcessAgent {
    service: Arc<AgentService>,
}

impl InProcessAgent {
    pub fn new(service: Arc<AgentService>) -> Self {
        Self { service }
    }
}

#[async_trait]
impl AgentApi for InProcessAgent {
    async fn health(&self) -> Result<AgentHealthResponse, AppError> {
        Ok(self.service.do_health())
    }

    async fn get_inventory(&self) -> Result<NodeInventory, AppError> {
        tokio::task::spawn_blocking({
            let service = Arc::clone(&self.service);
            move || service.do_get_inventory()
        })
        .await
        .map_err(|error| AppError::Internal(format!("inventory task failed: {error}")))?
    }

    async fn create_replica(
        &self,
        request: CreateReplicaRequest,
    ) -> Result<ReplicaDescriptor, AppError> {
        let service = Arc::clone(&self.service);
        tokio::task::spawn_blocking(move || service.do_create_replica(&request))
            .await
            .map_err(|error| AppError::Internal(format!("agent task failed: {error}")))?
    }

    async fn delete_replica(
        &self,
        request: DeleteReplicaRequest,
    ) -> Result<DeleteReplicaResponse, AppError> {
        let service = Arc::clone(&self.service);
        tokio::task::spawn_blocking(move || service.do_delete_replica(&request))
            .await
            .map_err(|error| AppError::Internal(format!("agent task failed: {error}")))?
    }

    async fn expand_replica(
        &self,
        request: ExpandReplicaRequest,
    ) -> Result<ReplicaDescriptor, AppError> {
        let service = Arc::clone(&self.service);
        tokio::task::spawn_blocking(move || service.do_expand_replica(&request))
            .await
            .map_err(|error| AppError::Internal(format!("agent task failed: {error}")))?
    }

    async fn rollback_expand_replica(
        &self,
        request: RollbackExpandReplicaRequest,
    ) -> Result<ReplicaDescriptor, AppError> {
        let service = Arc::clone(&self.service);
        tokio::task::spawn_blocking(move || service.do_rollback_expand_replica(&request))
            .await
            .map_err(|error| AppError::Internal(format!("agent task failed: {error}")))?
    }

    async fn write_blocks(
        &self,
        request: WriteBlocksRequest,
    ) -> Result<WriteBlocksResponse, AppError> {
        let service = Arc::clone(&self.service);
        tokio::task::spawn_blocking(move || service.do_write_blocks(&request))
            .await
            .map_err(|error| AppError::Internal(format!("agent task failed: {error}")))?
    }

    async fn read_blocks(
        &self,
        request: ReadBlocksRequest,
    ) -> Result<ReadBlocksResponse, AppError> {
        let service = Arc::clone(&self.service);
        tokio::task::spawn_blocking(move || service.do_read_blocks(&request))
            .await
            .map_err(|error| AppError::Internal(format!("agent task failed: {error}")))?
    }

    async fn replica_status(
        &self,
        request: ReplicaStatusRequest,
    ) -> Result<ReplicaStatusResponse, AppError> {
        let service = Arc::clone(&self.service);
        tokio::task::spawn_blocking(move || service.do_replica_status(&request))
            .await
            .map_err(|error| AppError::Internal(format!("agent task failed: {error}")))?
    }

    async fn list_replicas(
        &self,
        request: ListReplicasRequest,
    ) -> Result<ListReplicasResponse, AppError> {
        let service = Arc::clone(&self.service);
        tokio::task::spawn_blocking(move || service.do_list_replicas(&request))
            .await
            .map_err(|error| AppError::Internal(format!("agent task failed: {error}")))?
    }

    async fn set_lease(&self, request: SetLeaseRequest) -> Result<SetLeaseResponse, AppError> {
        let service = Arc::clone(&self.service);
        tokio::task::spawn_blocking(move || service.do_set_lease(&request))
            .await
            .map_err(|error| AppError::Internal(format!("agent task failed: {error}")))?
    }

    async fn prepare_snapshot(
        &self,
        request: PrepareSnapshotRequest,
    ) -> Result<SnapshotResponse, AppError> {
        let service = Arc::clone(&self.service);
        tokio::task::spawn_blocking(move || service.do_prepare_snapshot(&request))
            .await
            .map_err(|error| AppError::Internal(format!("agent task failed: {error}")))?
    }

    async fn commit_snapshot(
        &self,
        request: CommitSnapshotRequest,
    ) -> Result<SnapshotResponse, AppError> {
        let service = Arc::clone(&self.service);
        tokio::task::spawn_blocking(move || service.do_commit_snapshot(&request))
            .await
            .map_err(|error| AppError::Internal(format!("agent task failed: {error}")))?
    }

    async fn delete_snapshot(
        &self,
        request: AgentDeleteSnapshotRequest,
    ) -> Result<AgentDeleteSnapshotResponse, AppError> {
        let service = Arc::clone(&self.service);
        tokio::task::spawn_blocking(move || service.do_delete_snapshot(&request))
            .await
            .map_err(|error| AppError::Internal(format!("agent task failed: {error}")))?
    }

    async fn read_snapshot(
        &self,
        request: ReadSnapshotRequest,
    ) -> Result<ReadSnapshotResponse, AppError> {
        let service = Arc::clone(&self.service);
        tokio::task::spawn_blocking(move || service.do_read_snapshot(&request))
            .await
            .map_err(|error| AppError::Internal(format!("agent task failed: {error}")))?
    }

    async fn clone_replica(
        &self,
        request: CloneReplicaRequest,
    ) -> Result<ReplicaDescriptor, AppError> {
        let service = Arc::clone(&self.service);
        tokio::task::spawn_blocking(move || service.do_clone_replica(&request))
            .await
            .map_err(|error| AppError::Internal(format!("agent task failed: {error}")))?
    }

    async fn get_node_metrics(
        &self,
        request: GetNodeMetricsRequest,
    ) -> Result<GetNodeMetricsResponse, AppError> {
        let service = Arc::clone(&self.service);
        tokio::task::spawn_blocking(move || service.do_get_node_metrics(&request))
            .await
            .map_err(|error| AppError::Internal(format!("agent task failed: {error}")))?
    }
}

/// gRPC agent client with optional shared-secret authentication.
#[derive(Clone)]
pub struct GrpcAgentClient {
    endpoint: String,
    token: Option<String>,
}

impl GrpcAgentClient {
    pub fn new(endpoint: impl Into<String>, token: Option<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            token,
        }
    }

    async fn connect(&self) -> Result<NodeAgentClient<Channel>, AppError> {
        let channel = Channel::from_shared(self.endpoint.clone())
            .map_err(|error| AppError::InvalidArgument(format!("invalid agent endpoint: {error}")))?
            .connect_timeout(std::time::Duration::from_secs(3))
            .connect()
            .await
            .map_err(|error| {
                AppError::Unavailable(format!(
                    "cannot connect to agent {}: {error}",
                    self.endpoint
                ))
            })?;
        Ok(NodeAgentClient::new(channel))
    }

    fn authorized<T>(&self, mut request: tonic::Request<T>) -> Result<tonic::Request<T>, AppError> {
        if let Some(token) = &self.token {
            let value = MetadataValue::try_from(token.as_str())
                .map_err(|_| AppError::Configuration("invalid auth token".into()))?;
            request.metadata_mut().insert(TOKEN_HEADER, value);
        }
        Ok(request)
    }

    fn map_status(operation: &str, status: tonic::Status) -> AppError {
        match status.code() {
            tonic::Code::NotFound => AppError::NotFound(status.message().to_string()),
            tonic::Code::InvalidArgument => AppError::InvalidArgument(status.message().to_string()),
            tonic::Code::AlreadyExists => AppError::AlreadyExists(status.message().to_string()),
            tonic::Code::FailedPrecondition => {
                AppError::FailedPrecondition(status.message().to_string())
            }
            tonic::Code::PermissionDenied => {
                AppError::PermissionDenied(status.message().to_string())
            }
            tonic::Code::Unavailable => AppError::Unavailable(status.message().to_string()),
            _ => AppError::Unavailable(format!("agent {operation} failed: {}", status.message())),
        }
    }
}

#[async_trait]
impl AgentApi for GrpcAgentClient {
    async fn health(&self) -> Result<AgentHealthResponse, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(AgentHealthRequest {}))?;
        client
            .health(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("health", status))
    }

    async fn get_inventory(&self) -> Result<NodeInventory, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(Empty {}))?;
        client
            .get_inventory(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("get_inventory", status))
    }

    async fn create_replica(
        &self,
        request: CreateReplicaRequest,
    ) -> Result<ReplicaDescriptor, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .create_replica(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("create_replica", status))
    }

    async fn delete_replica(
        &self,
        request: DeleteReplicaRequest,
    ) -> Result<DeleteReplicaResponse, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .delete_replica(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("delete_replica", status))
    }

    async fn expand_replica(
        &self,
        request: ExpandReplicaRequest,
    ) -> Result<ReplicaDescriptor, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .expand_replica(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("expand_replica", status))
    }

    async fn rollback_expand_replica(
        &self,
        request: RollbackExpandReplicaRequest,
    ) -> Result<ReplicaDescriptor, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .rollback_expand_replica(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("rollback_expand_replica", status))
    }

    async fn write_blocks(
        &self,
        request: WriteBlocksRequest,
    ) -> Result<WriteBlocksResponse, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .write_blocks(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("write_blocks", status))
    }

    async fn read_blocks(
        &self,
        request: ReadBlocksRequest,
    ) -> Result<ReadBlocksResponse, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .read_blocks(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("read_blocks", status))
    }

    async fn replica_status(
        &self,
        request: ReplicaStatusRequest,
    ) -> Result<ReplicaStatusResponse, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .replica_status(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("replica_status", status))
    }

    async fn list_replicas(
        &self,
        request: ListReplicasRequest,
    ) -> Result<ListReplicasResponse, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .list_replicas(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("list_replicas", status))
    }

    async fn set_lease(&self, request: SetLeaseRequest) -> Result<SetLeaseResponse, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .set_lease(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("set_lease", status))
    }

    async fn prepare_snapshot(
        &self,
        request: PrepareSnapshotRequest,
    ) -> Result<SnapshotResponse, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .prepare_snapshot(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("prepare_snapshot", status))
    }

    async fn commit_snapshot(
        &self,
        request: CommitSnapshotRequest,
    ) -> Result<SnapshotResponse, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .commit_snapshot(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("commit_snapshot", status))
    }

    async fn delete_snapshot(
        &self,
        request: AgentDeleteSnapshotRequest,
    ) -> Result<AgentDeleteSnapshotResponse, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .delete_snapshot(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("delete_snapshot", status))
    }

    async fn read_snapshot(
        &self,
        request: ReadSnapshotRequest,
    ) -> Result<ReadSnapshotResponse, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .read_snapshot(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("read_snapshot", status))
    }

    async fn clone_replica(
        &self,
        request: CloneReplicaRequest,
    ) -> Result<ReplicaDescriptor, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .clone_replica(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("clone_replica", status))
    }

    async fn get_node_metrics(
        &self,
        request: GetNodeMetricsRequest,
    ) -> Result<GetNodeMetricsResponse, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .get_node_metrics(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("get_node_metrics", status))
    }
}

/// Logs a denied operation as an audit event.
pub fn audit_denied(service: &str, operation: &str, target: &str) {
    audit_event(service, operation, target, "denied");
}
