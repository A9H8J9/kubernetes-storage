//! Control plane client abstraction used by the CSI controller.

use async_trait::async_trait;
use tonic::metadata::MetadataValue;
use tonic::transport::Channel;

use crate::agent::api::TOKEN_HEADER;
use crate::controlplane::cluster::ControlPlane;
use crate::controlplane::convert::{spec_from_request, volume_to_proto};
use crate::core::error::AppError;
use crate::proto::ksp::control_plane_client::ControlPlaneClient;
use crate::proto::ksp::{
    AttachVolumeRequest, AttachVolumeResponse, AutopilotRule, ClusterStatusRequest,
    ClusterStatusResponse, CreateCloneRequest, CreateGroupSnapshotRequest, CreateSnapshotRequest,
    CreateVolumeRequest, DeleteAutopilotRuleRequest, DeleteGroupSnapshotRequest,
    DeleteSnapshotRequest, DeleteVolumeRequest, DeleteVolumeResponse, DetachVolumeRequest,
    DetachVolumeResponse, Empty, ExecuteAutopilotActionRequest, ExecuteAutopilotActionResponse,
    ExpandVolumeRequest, GetAutopilotHistoryRequest, GetAutopilotHistoryResponse,
    GetAutopilotRulesRequest, GetAutopilotRulesResponse, GetMetricsRequest, GetMetricsResponse,
    GetNodeMetricsRequest, GetNodeMetricsResponse, GetVolumeRequest, GetVolumeResponse,
    ListSnapshotsRequest, ListSnapshotsResponse, ListVolumesRequest, ListVolumesResponse,
    SnapshotGroup, SnapshotInfo, VolumeDescriptor,
};

#[async_trait]
pub trait ControlApi: Send + Sync {
    async fn rpc_create_volume(
        &self,
        request: CreateVolumeRequest,
    ) -> Result<VolumeDescriptor, AppError>;
    async fn rpc_delete_volume(
        &self,
        request: DeleteVolumeRequest,
    ) -> Result<DeleteVolumeResponse, AppError>;
    async fn rpc_expand_volume(
        &self,
        request: ExpandVolumeRequest,
    ) -> Result<VolumeDescriptor, AppError>;
    async fn rpc_get_volume(
        &self,
        request: GetVolumeRequest,
    ) -> Result<GetVolumeResponse, AppError>;
    async fn rpc_list_volumes(
        &self,
        request: ListVolumesRequest,
    ) -> Result<ListVolumesResponse, AppError>;
    async fn rpc_attach_volume(
        &self,
        request: AttachVolumeRequest,
    ) -> Result<AttachVolumeResponse, AppError>;
    async fn rpc_detach_volume(
        &self,
        request: DetachVolumeRequest,
    ) -> Result<DetachVolumeResponse, AppError>;
    async fn rpc_cluster_status(
        &self,
        request: ClusterStatusRequest,
    ) -> Result<ClusterStatusResponse, AppError>;

    async fn rpc_create_snapshot(
        &self,
        _request: CreateSnapshotRequest,
    ) -> Result<SnapshotInfo, AppError> {
        Err(AppError::FailedPrecondition(
            "snapshots are disabled; set enable_snapshots=true".into(),
        ))
    }
    async fn rpc_delete_snapshot(
        &self,
        _request: DeleteSnapshotRequest,
    ) -> Result<Empty, AppError> {
        Err(AppError::FailedPrecondition(
            "snapshots are disabled; set enable_snapshots=true".into(),
        ))
    }
    async fn rpc_list_snapshots(
        &self,
        _request: ListSnapshotsRequest,
    ) -> Result<ListSnapshotsResponse, AppError> {
        Err(AppError::FailedPrecondition(
            "snapshots are disabled; set enable_snapshots=true".into(),
        ))
    }
    async fn rpc_create_clone(
        &self,
        _request: CreateCloneRequest,
    ) -> Result<VolumeDescriptor, AppError> {
        Err(AppError::FailedPrecondition(
            "snapshots are disabled; set enable_snapshots=true".into(),
        ))
    }
    async fn rpc_create_group_snapshot(
        &self,
        _request: CreateGroupSnapshotRequest,
    ) -> Result<SnapshotGroup, AppError> {
        Err(AppError::FailedPrecondition(
            "snapshots are disabled; set enable_snapshots=true".into(),
        ))
    }
    async fn rpc_delete_group_snapshot(
        &self,
        _request: DeleteGroupSnapshotRequest,
    ) -> Result<Empty, AppError> {
        Err(AppError::FailedPrecondition(
            "snapshots are disabled; set enable_snapshots=true".into(),
        ))
    }

    async fn rpc_get_metrics(
        &self,
        _request: GetMetricsRequest,
    ) -> Result<GetMetricsResponse, AppError> {
        Err(AppError::FailedPrecondition(
            "metrics are not supported by this control plane transport".into(),
        ))
    }
    async fn rpc_get_node_metrics(
        &self,
        _request: GetNodeMetricsRequest,
    ) -> Result<GetNodeMetricsResponse, AppError> {
        Err(AppError::FailedPrecondition(
            "node metrics are not supported by this control plane transport".into(),
        ))
    }
    async fn rpc_get_autopilot_rules(
        &self,
        _request: GetAutopilotRulesRequest,
    ) -> Result<GetAutopilotRulesResponse, AppError> {
        Err(AppError::FailedPrecondition(
            "autopilot is not supported by this control plane transport".into(),
        ))
    }
    async fn rpc_get_autopilot_history(
        &self,
        _request: GetAutopilotHistoryRequest,
    ) -> Result<GetAutopilotHistoryResponse, AppError> {
        Err(AppError::FailedPrecondition(
            "autopilot is not supported by this control plane transport".into(),
        ))
    }
    async fn rpc_execute_autopilot_action(
        &self,
        _request: ExecuteAutopilotActionRequest,
    ) -> Result<ExecuteAutopilotActionResponse, AppError> {
        Err(AppError::FailedPrecondition(
            "autopilot is disabled; set enable_autopilot=true".into(),
        ))
    }
    async fn rpc_apply_autopilot_rule(
        &self,
        _request: AutopilotRule,
    ) -> Result<AutopilotRule, AppError> {
        Err(AppError::FailedPrecondition(
            "autopilot is disabled; set enable_autopilot=true".into(),
        ))
    }
    async fn rpc_delete_autopilot_rule(
        &self,
        _request: DeleteAutopilotRuleRequest,
    ) -> Result<Empty, AppError> {
        Err(AppError::FailedPrecondition(
            "autopilot is disabled; set enable_autopilot=true".into(),
        ))
    }
}

#[async_trait]
impl ControlApi for ControlPlane {
    async fn rpc_create_volume(
        &self,
        request: CreateVolumeRequest,
    ) -> Result<VolumeDescriptor, AppError> {
        let spec = spec_from_request(&request)?;
        let volume = ControlPlane::create_volume(self, &request.name, spec).await?;
        Ok(volume_to_proto(&volume))
    }

    async fn rpc_delete_volume(
        &self,
        request: DeleteVolumeRequest,
    ) -> Result<DeleteVolumeResponse, AppError> {
        let deleted = ControlPlane::delete_volume(self, &request.volume_id).await?;
        Ok(DeleteVolumeResponse {
            deleted,
            error: String::new(),
        })
    }

    async fn rpc_expand_volume(
        &self,
        request: ExpandVolumeRequest,
    ) -> Result<VolumeDescriptor, AppError> {
        let volume =
            ControlPlane::expand_volume(self, &request.volume_id, request.size_bytes).await?;
        Ok(volume_to_proto(&volume))
    }

    async fn rpc_get_volume(
        &self,
        request: GetVolumeRequest,
    ) -> Result<GetVolumeResponse, AppError> {
        let volume = ControlPlane::get_volume(self, &request.volume_id).await?;
        Ok(GetVolumeResponse {
            volume: volume.as_ref().map(volume_to_proto),
        })
    }

    async fn rpc_list_volumes(
        &self,
        _request: ListVolumesRequest,
    ) -> Result<ListVolumesResponse, AppError> {
        let volumes = ControlPlane::list_volumes(self).await?;
        Ok(ListVolumesResponse {
            volumes: volumes.iter().map(volume_to_proto).collect(),
        })
    }

    async fn rpc_attach_volume(
        &self,
        request: AttachVolumeRequest,
    ) -> Result<AttachVolumeResponse, AppError> {
        let node =
            ControlPlane::attach_volume(self, &request.volume_id, &request.node_name).await?;
        Ok(AttachVolumeResponse {
            attached: true,
            node_name: node,
            error: String::new(),
        })
    }

    async fn rpc_detach_volume(
        &self,
        request: DetachVolumeRequest,
    ) -> Result<DetachVolumeResponse, AppError> {
        ControlPlane::detach_volume(self, &request.volume_id, &request.node_name).await?;
        Ok(DetachVolumeResponse {
            detached: true,
            error: String::new(),
        })
    }

    async fn rpc_cluster_status(
        &self,
        _request: ClusterStatusRequest,
    ) -> Result<ClusterStatusResponse, AppError> {
        ControlPlane::cluster_status(self).await
    }

    async fn rpc_create_snapshot(
        &self,
        request: CreateSnapshotRequest,
    ) -> Result<SnapshotInfo, AppError> {
        let snapshot =
            ControlPlane::create_snapshot(self, &request.volume_id, &request.name).await?;
        Ok(crate::controlplane::convert::snapshot_to_proto(&snapshot))
    }

    async fn rpc_delete_snapshot(&self, request: DeleteSnapshotRequest) -> Result<Empty, AppError> {
        ControlPlane::delete_snapshot(self, &request.snapshot_id).await?;
        Ok(Empty {})
    }

    async fn rpc_list_snapshots(
        &self,
        request: ListSnapshotsRequest,
    ) -> Result<ListSnapshotsResponse, AppError> {
        let snapshots = ControlPlane::list_snapshots(self, &request.volume_id).await?;
        Ok(ListSnapshotsResponse {
            snapshots: snapshots
                .iter()
                .map(crate::controlplane::convert::snapshot_to_proto)
                .collect(),
        })
    }

    async fn rpc_create_clone(
        &self,
        request: CreateCloneRequest,
    ) -> Result<VolumeDescriptor, AppError> {
        let volume = ControlPlane::create_clone(self, &request.name, &request.snapshot_id).await?;
        Ok(volume_to_proto(&volume))
    }

    async fn rpc_create_group_snapshot(
        &self,
        request: CreateGroupSnapshotRequest,
    ) -> Result<SnapshotGroup, AppError> {
        let group =
            ControlPlane::create_group_snapshot(self, &request.name, &request.volume_ids).await?;
        Ok(crate::controlplane::convert::snapshot_group_to_proto(
            &group,
        ))
    }

    async fn rpc_delete_group_snapshot(
        &self,
        request: DeleteGroupSnapshotRequest,
    ) -> Result<Empty, AppError> {
        ControlPlane::delete_group_snapshot(self, &request.group_id).await?;
        Ok(Empty {})
    }

    async fn rpc_get_metrics(
        &self,
        request: GetMetricsRequest,
    ) -> Result<GetMetricsResponse, AppError> {
        let query = request.query.unwrap_or_default();
        ControlPlane::query_metrics(self, &query).await
    }

    async fn rpc_get_node_metrics(
        &self,
        request: GetNodeMetricsRequest,
    ) -> Result<GetNodeMetricsResponse, AppError> {
        ControlPlane::node_metrics(self, &request.node_name).await
    }

    async fn rpc_get_autopilot_rules(
        &self,
        _request: GetAutopilotRulesRequest,
    ) -> Result<GetAutopilotRulesResponse, AppError> {
        Ok(ControlPlane::get_autopilot_rules(self))
    }

    async fn rpc_get_autopilot_history(
        &self,
        request: GetAutopilotHistoryRequest,
    ) -> Result<GetAutopilotHistoryResponse, AppError> {
        Ok(ControlPlane::get_autopilot_history(self, &request))
    }

    async fn rpc_execute_autopilot_action(
        &self,
        request: ExecuteAutopilotActionRequest,
    ) -> Result<ExecuteAutopilotActionResponse, AppError> {
        ControlPlane::execute_autopilot_action(self, request).await
    }

    async fn rpc_apply_autopilot_rule(
        &self,
        request: AutopilotRule,
    ) -> Result<AutopilotRule, AppError> {
        ControlPlane::apply_autopilot_rule(self, request)
    }

    async fn rpc_delete_autopilot_rule(
        &self,
        request: DeleteAutopilotRuleRequest,
    ) -> Result<Empty, AppError> {
        ControlPlane::delete_autopilot_rule(self, &request.name);
        Ok(Empty {})
    }
}

/// gRPC client for a remote control plane.
#[derive(Clone)]
pub struct GrpcControlClient {
    endpoint: String,
    token: Option<String>,
}

impl GrpcControlClient {
    pub fn new(endpoint: impl Into<String>, token: Option<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            token,
        }
    }

    async fn connect(&self) -> Result<ControlPlaneClient<Channel>, AppError> {
        let channel = Channel::from_shared(self.endpoint.clone())
            .map_err(|error| {
                AppError::InvalidArgument(format!("invalid control plane endpoint: {error}"))
            })?
            .connect_timeout(std::time::Duration::from_secs(3))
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
            _ => AppError::Unavailable(format!(
                "control plane {operation} failed: {}",
                status.message()
            )),
        }
    }
}

#[async_trait]
impl ControlApi for GrpcControlClient {
    async fn rpc_create_volume(
        &self,
        request: CreateVolumeRequest,
    ) -> Result<VolumeDescriptor, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .create_volume(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("create_volume", status))
    }

    async fn rpc_delete_volume(
        &self,
        request: DeleteVolumeRequest,
    ) -> Result<DeleteVolumeResponse, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .delete_volume(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("delete_volume", status))
    }

    async fn rpc_expand_volume(
        &self,
        request: ExpandVolumeRequest,
    ) -> Result<VolumeDescriptor, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .expand_volume(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("expand_volume", status))
    }

    async fn rpc_get_volume(
        &self,
        request: GetVolumeRequest,
    ) -> Result<GetVolumeResponse, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .get_volume(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("get_volume", status))
    }

    async fn rpc_list_volumes(
        &self,
        request: ListVolumesRequest,
    ) -> Result<ListVolumesResponse, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .list_volumes(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("list_volumes", status))
    }

    async fn rpc_attach_volume(
        &self,
        request: AttachVolumeRequest,
    ) -> Result<AttachVolumeResponse, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .attach_volume(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("attach_volume", status))
    }

    async fn rpc_detach_volume(
        &self,
        request: DetachVolumeRequest,
    ) -> Result<DetachVolumeResponse, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .detach_volume(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("detach_volume", status))
    }

    async fn rpc_cluster_status(
        &self,
        request: ClusterStatusRequest,
    ) -> Result<ClusterStatusResponse, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .get_cluster_status(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("get_cluster_status", status))
    }

    async fn rpc_create_snapshot(
        &self,
        request: CreateSnapshotRequest,
    ) -> Result<SnapshotInfo, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .create_snapshot(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("create_snapshot", status))
    }

    async fn rpc_delete_snapshot(&self, request: DeleteSnapshotRequest) -> Result<Empty, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .delete_snapshot(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("delete_snapshot", status))
    }

    async fn rpc_list_snapshots(
        &self,
        request: ListSnapshotsRequest,
    ) -> Result<ListSnapshotsResponse, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .list_snapshots(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("list_snapshots", status))
    }

    async fn rpc_create_clone(
        &self,
        request: CreateCloneRequest,
    ) -> Result<VolumeDescriptor, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .create_clone(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("create_clone", status))
    }

    async fn rpc_create_group_snapshot(
        &self,
        request: CreateGroupSnapshotRequest,
    ) -> Result<SnapshotGroup, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .create_group_snapshot(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("create_group_snapshot", status))
    }

    async fn rpc_delete_group_snapshot(
        &self,
        request: DeleteGroupSnapshotRequest,
    ) -> Result<Empty, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .delete_group_snapshot(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("delete_group_snapshot", status))
    }

    async fn rpc_get_metrics(
        &self,
        request: GetMetricsRequest,
    ) -> Result<GetMetricsResponse, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .get_metrics(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("get_metrics", status))
    }

    async fn rpc_get_node_metrics(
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

    async fn rpc_get_autopilot_rules(
        &self,
        request: GetAutopilotRulesRequest,
    ) -> Result<GetAutopilotRulesResponse, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .get_autopilot_rules(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("get_autopilot_rules", status))
    }

    async fn rpc_get_autopilot_history(
        &self,
        request: GetAutopilotHistoryRequest,
    ) -> Result<GetAutopilotHistoryResponse, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .get_autopilot_history(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("get_autopilot_history", status))
    }

    async fn rpc_execute_autopilot_action(
        &self,
        request: ExecuteAutopilotActionRequest,
    ) -> Result<ExecuteAutopilotActionResponse, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .execute_autopilot_action(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("execute_autopilot_action", status))
    }

    async fn rpc_apply_autopilot_rule(
        &self,
        request: AutopilotRule,
    ) -> Result<AutopilotRule, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .apply_autopilot_rule(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("apply_autopilot_rule", status))
    }

    async fn rpc_delete_autopilot_rule(
        &self,
        request: DeleteAutopilotRuleRequest,
    ) -> Result<Empty, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(request))?;
        client
            .delete_autopilot_rule(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| Self::map_status("delete_autopilot_rule", status))
    }
}

/// Reconcile trigger used by the operator or background loops.
pub async fn trigger_reconcile(control: &dyn ControlApi) -> Result<(), AppError> {
    let _ = control.rpc_cluster_status(ClusterStatusRequest {}).await?;
    Ok(())
}

/// Helper used by tests and CLI to build an empty request.
pub fn empty_request() -> Empty {
    Empty {}
}
