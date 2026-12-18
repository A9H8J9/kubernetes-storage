//! gRPC server for the control plane.

use std::sync::Arc;

use tonic::{Request, Response, Status};

use crate::core::error::AppError;
use crate::proto::ksp::control_plane_server::{
    ControlPlane as ControlPlaneRpc, ControlPlaneServer,
};
use crate::proto::ksp::{
    AcquireLeaseRequest, AttachVolumeRequest, AttachVolumeResponse, AutopilotRule,
    ClusterStatusRequest, ClusterStatusResponse, CreateCloneRequest, CreateGroupSnapshotRequest,
    CreateSnapshotRequest, CreateVolumeRequest, DeleteAutopilotRuleRequest,
    DeleteGroupSnapshotRequest, DeleteSnapshotRequest, DeleteVolumeRequest, DeleteVolumeResponse,
    DetachVolumeRequest, DetachVolumeResponse, Empty, ExecuteAutopilotActionRequest,
    ExecuteAutopilotActionResponse, ExpandVolumeRequest, GetAutopilotHistoryRequest,
    GetAutopilotHistoryResponse, GetAutopilotRulesRequest, GetAutopilotRulesResponse,
    GetLeaseRequest, GetLeaseResponse, GetMetricsRequest, GetMetricsResponse,
    GetNodeMetricsRequest, GetNodeMetricsResponse, GetVolumeRequest, GetVolumeResponse,
    GetVolumeRouteRequest, GetVolumeRouteResponse, HeartbeatRequest, HeartbeatResponse,
    LeaseDescriptor, ListSnapshotsRequest, ListSnapshotsResponse, ListVolumesRequest,
    ListVolumesResponse, RegisterNodeRequest, RegisterNodeResponse, ReleaseLeaseRequest,
    RenewLeaseRequest, SnapshotGroup, SnapshotInfo, VolumeDescriptor,
};
use crate::replication::lease::lease_to_proto;

use super::cluster::ControlPlane;

#[derive(Clone)]
pub struct ControlPlaneService {
    control: Arc<ControlPlane>,
    auth_token: Option<String>,
}

impl ControlPlaneService {
    pub fn new(control: Arc<ControlPlane>, auth_token: Option<String>) -> Self {
        Self {
            control,
            auth_token: auth_token.filter(|token| !token.is_empty()),
        }
    }

    fn check_auth<T>(&self, request: &Request<T>) -> Result<(), Status> {
        let Some(expected) = &self.auth_token else {
            return Ok(());
        };
        let presented = request
            .metadata()
            .get(crate::agent::api::TOKEN_HEADER)
            .and_then(|value| value.to_str().ok());
        match presented {
            Some(value)
                if value.len() == expected.len()
                    && value
                        .bytes()
                        .zip(expected.bytes())
                        .fold(0u8, |acc, (a, b)| acc | (a ^ b))
                        == 0 =>
            {
                Ok(())
            }
            Some(_) => Err(Status::permission_denied("invalid authentication token")),
            None => Err(Status::unauthenticated("missing authentication token")),
        }
    }
}

#[tonic::async_trait]
impl ControlPlaneRpc for ControlPlaneService {
    async fn register_node(
        &self,
        request: Request<RegisterNodeRequest>,
    ) -> Result<Response<RegisterNodeResponse>, Status> {
        self.check_auth(&request)?;
        let response = self
            .control
            .register_node(request.into_inner())
            .await
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(response))
    }

    async fn heartbeat(
        &self,
        request: Request<HeartbeatRequest>,
    ) -> Result<Response<HeartbeatResponse>, Status> {
        self.check_auth(&request)?;
        let response = self
            .control
            .heartbeat(request.into_inner())
            .await
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(response))
    }

    async fn create_volume(
        &self,
        request: Request<CreateVolumeRequest>,
    ) -> Result<Response<VolumeDescriptor>, Status> {
        self.check_auth(&request)?;
        let inner = request.into_inner();
        let spec = crate::controlplane::convert::spec_from_request(&inner)
            .map_err(|error| error.to_grpc())?;
        let volume = self
            .control
            .create_volume(&inner.name, spec)
            .await
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(
            crate::controlplane::convert::volume_to_proto(&volume),
        ))
    }

    async fn delete_volume(
        &self,
        request: Request<DeleteVolumeRequest>,
    ) -> Result<Response<DeleteVolumeResponse>, Status> {
        self.check_auth(&request)?;
        let deleted = self
            .control
            .delete_volume(&request.into_inner().volume_id)
            .await
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(DeleteVolumeResponse {
            deleted,
            error: String::new(),
        }))
    }

    async fn expand_volume(
        &self,
        request: Request<ExpandVolumeRequest>,
    ) -> Result<Response<VolumeDescriptor>, Status> {
        self.check_auth(&request)?;
        let inner = request.into_inner();
        let volume = self
            .control
            .expand_volume(&inner.volume_id, inner.size_bytes)
            .await
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(
            crate::controlplane::convert::volume_to_proto(&volume),
        ))
    }

    async fn get_volume(
        &self,
        request: Request<GetVolumeRequest>,
    ) -> Result<Response<GetVolumeResponse>, Status> {
        self.check_auth(&request)?;
        let volume = self
            .control
            .get_volume(&request.into_inner().volume_id)
            .await
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(GetVolumeResponse {
            volume: volume
                .as_ref()
                .map(crate::controlplane::convert::volume_to_proto),
        }))
    }

    async fn list_volumes(
        &self,
        request: Request<ListVolumesRequest>,
    ) -> Result<Response<ListVolumesResponse>, Status> {
        self.check_auth(&request)?;
        let volumes = self
            .control
            .list_volumes()
            .await
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(ListVolumesResponse {
            volumes: volumes
                .iter()
                .map(crate::controlplane::convert::volume_to_proto)
                .collect(),
        }))
    }

    async fn attach_volume(
        &self,
        request: Request<AttachVolumeRequest>,
    ) -> Result<Response<AttachVolumeResponse>, Status> {
        self.check_auth(&request)?;
        let inner = request.into_inner();
        let node = self
            .control
            .attach_volume(&inner.volume_id, &inner.node_name)
            .await
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(AttachVolumeResponse {
            attached: true,
            node_name: node,
            error: String::new(),
        }))
    }

    async fn detach_volume(
        &self,
        request: Request<DetachVolumeRequest>,
    ) -> Result<Response<DetachVolumeResponse>, Status> {
        self.check_auth(&request)?;
        let inner = request.into_inner();
        self.control
            .detach_volume(&inner.volume_id, &inner.node_name)
            .await
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(DetachVolumeResponse {
            detached: true,
            error: String::new(),
        }))
    }

    async fn get_cluster_status(
        &self,
        request: Request<ClusterStatusRequest>,
    ) -> Result<Response<ClusterStatusResponse>, Status> {
        self.check_auth(&request)?;
        let status = self
            .control
            .cluster_status()
            .await
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(status))
    }

    async fn get_volume_route(
        &self,
        request: Request<GetVolumeRouteRequest>,
    ) -> Result<Response<GetVolumeRouteResponse>, Status> {
        self.check_auth(&request)?;
        let inner = request.into_inner();
        let route = self
            .control
            .volume_route_info(&inner.volume_id)
            .await
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(GetVolumeRouteResponse {
            route: Some(crate::controlplane::convert::route_to_proto(&route)),
        }))
    }

    async fn acquire_lease(
        &self,
        request: Request<AcquireLeaseRequest>,
    ) -> Result<Response<LeaseDescriptor>, Status> {
        self.check_auth(&request)?;
        let inner = request.into_inner();
        let lease = self
            .control
            .acquire_lease(&inner.volume_id, &inner.node_name, &inner.request_id)
            .await
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(lease_to_proto(&lease)))
    }

    async fn renew_lease(
        &self,
        request: Request<RenewLeaseRequest>,
    ) -> Result<Response<LeaseDescriptor>, Status> {
        self.check_auth(&request)?;
        let inner = request.into_inner();
        let lease = self
            .control
            .renew_lease(
                &inner.volume_id,
                &inner.node_name,
                &inner.lease_id,
                inner.committed_seq,
            )
            .await
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(lease_to_proto(&lease)))
    }

    async fn release_lease(
        &self,
        request: Request<ReleaseLeaseRequest>,
    ) -> Result<Response<Empty>, Status> {
        self.check_auth(&request)?;
        let inner = request.into_inner();
        self.control
            .release_lease(&inner.volume_id, &inner.node_name, &inner.lease_id)
            .await
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(Empty {}))
    }

    async fn get_lease(
        &self,
        request: Request<GetLeaseRequest>,
    ) -> Result<Response<GetLeaseResponse>, Status> {
        self.check_auth(&request)?;
        let lease = self
            .control
            .get_lease(&request.into_inner().volume_id)
            .await
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(GetLeaseResponse {
            lease: lease.as_ref().map(lease_to_proto),
        }))
    }

    async fn reconcile(&self, request: Request<Empty>) -> Result<Response<Empty>, Status> {
        self.check_auth(&request)?;
        self.control
            .reconcile()
            .await
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(Empty {}))
    }

    async fn create_snapshot(
        &self,
        request: Request<CreateSnapshotRequest>,
    ) -> Result<Response<SnapshotInfo>, Status> {
        self.check_auth(&request)?;
        let inner = request.into_inner();
        let snapshot = self
            .control
            .create_snapshot(&inner.volume_id, &inner.name)
            .await
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(
            crate::controlplane::convert::snapshot_to_proto(&snapshot),
        ))
    }

    async fn delete_snapshot(
        &self,
        request: Request<DeleteSnapshotRequest>,
    ) -> Result<Response<Empty>, Status> {
        self.check_auth(&request)?;
        self.control
            .delete_snapshot(&request.into_inner().snapshot_id)
            .await
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(Empty {}))
    }

    async fn list_snapshots(
        &self,
        request: Request<ListSnapshotsRequest>,
    ) -> Result<Response<ListSnapshotsResponse>, Status> {
        self.check_auth(&request)?;
        let snapshots = self
            .control
            .list_snapshots(&request.into_inner().volume_id)
            .await
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(ListSnapshotsResponse {
            snapshots: snapshots
                .iter()
                .map(crate::controlplane::convert::snapshot_to_proto)
                .collect(),
        }))
    }

    async fn create_clone(
        &self,
        request: Request<CreateCloneRequest>,
    ) -> Result<Response<VolumeDescriptor>, Status> {
        self.check_auth(&request)?;
        let inner = request.into_inner();
        let volume = self
            .control
            .create_clone(&inner.name, &inner.snapshot_id)
            .await
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(
            crate::controlplane::convert::volume_to_proto(&volume),
        ))
    }

    async fn create_group_snapshot(
        &self,
        request: Request<CreateGroupSnapshotRequest>,
    ) -> Result<Response<SnapshotGroup>, Status> {
        self.check_auth(&request)?;
        let inner = request.into_inner();
        let group = self
            .control
            .create_group_snapshot(&inner.name, &inner.volume_ids)
            .await
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(
            crate::controlplane::convert::snapshot_group_to_proto(&group),
        ))
    }

    async fn delete_group_snapshot(
        &self,
        request: Request<DeleteGroupSnapshotRequest>,
    ) -> Result<Response<Empty>, Status> {
        self.check_auth(&request)?;
        self.control
            .delete_group_snapshot(&request.into_inner().group_id)
            .await
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(Empty {}))
    }

    async fn get_metrics(
        &self,
        request: Request<GetMetricsRequest>,
    ) -> Result<Response<GetMetricsResponse>, Status> {
        self.check_auth(&request)?;
        let query = request.into_inner().query.unwrap_or_default();
        let response = self
            .control
            .query_metrics(&query)
            .await
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(response))
    }

    async fn get_node_metrics(
        &self,
        request: Request<GetNodeMetricsRequest>,
    ) -> Result<Response<GetNodeMetricsResponse>, Status> {
        self.check_auth(&request)?;
        let response = self
            .control
            .node_metrics(&request.into_inner().node_name)
            .await
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(response))
    }

    async fn get_autopilot_rules(
        &self,
        request: Request<GetAutopilotRulesRequest>,
    ) -> Result<Response<GetAutopilotRulesResponse>, Status> {
        self.check_auth(&request)?;
        Ok(Response::new(self.control.get_autopilot_rules()))
    }

    async fn get_autopilot_history(
        &self,
        request: Request<GetAutopilotHistoryRequest>,
    ) -> Result<Response<GetAutopilotHistoryResponse>, Status> {
        self.check_auth(&request)?;
        Ok(Response::new(
            self.control.get_autopilot_history(&request.into_inner()),
        ))
    }

    async fn execute_autopilot_action(
        &self,
        request: Request<ExecuteAutopilotActionRequest>,
    ) -> Result<Response<ExecuteAutopilotActionResponse>, Status> {
        self.check_auth(&request)?;
        let response = self
            .control
            .execute_autopilot_action(request.into_inner())
            .await
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(response))
    }

    async fn apply_autopilot_rule(
        &self,
        request: Request<AutopilotRule>,
    ) -> Result<Response<AutopilotRule>, Status> {
        self.check_auth(&request)?;
        let rule = self
            .control
            .apply_autopilot_rule(request.into_inner())
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(rule))
    }

    async fn delete_autopilot_rule(
        &self,
        request: Request<DeleteAutopilotRuleRequest>,
    ) -> Result<Response<Empty>, Status> {
        self.check_auth(&request)?;
        self.control
            .delete_autopilot_rule(&request.into_inner().name);
        Ok(Response::new(Empty {}))
    }
}

pub async fn serve_controlplane(service: ControlPlaneService, bind: &str) -> Result<(), AppError> {
    let addr = bind.parse().map_err(|error| {
        AppError::Configuration(format!(
            "invalid control plane bind address {bind}: {error}"
        ))
    })?;
    tracing::info!(bind = bind, "control plane listening");
    tonic::transport::Server::builder()
        .add_service(ControlPlaneServer::new(service))
        .serve(addr)
        .await
        .map_err(|error| AppError::Internal(format!("control plane server failed: {error}")))
}
