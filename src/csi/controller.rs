//! CSI Controller service backed by the control plane API.

use std::sync::Arc;

use tonic::{Request, Response, Status};

use crate::controlplane::api::ControlApi;
use crate::core::domain::{AccessMode, MIB};
use crate::core::error::AppError;
use crate::core::ids::NodeId;
use crate::observability::Metrics;
use crate::proto::csi::controller_server::Controller;
use crate::proto::csi::controller_service_capability::Rpc;
use crate::proto::csi::controller_service_capability::rpc::Type as RpcType;
use crate::proto::csi::volume_capability::AccessType;
use crate::proto::csi::volume_capability::access_mode::Mode;
use crate::proto::csi::{
    CapacityRange, ControllerExpandVolumeRequest, ControllerExpandVolumeResponse,
    ControllerGetCapabilitiesRequest, ControllerGetCapabilitiesResponse,
    ControllerGetVolumeRequest, ControllerGetVolumeResponse, ControllerPublishVolumeRequest,
    ControllerPublishVolumeResponse, ControllerServiceCapability, ControllerUnpublishVolumeRequest,
    ControllerUnpublishVolumeResponse, CreateSnapshotRequest, CreateSnapshotResponse,
    CreateVolumeRequest, CreateVolumeResponse, DeleteSnapshotRequest, DeleteSnapshotResponse,
    DeleteVolumeRequest, DeleteVolumeResponse, GetCapacityRequest, GetCapacityResponse,
    ListSnapshotsRequest, ListSnapshotsResponse, ListVolumesRequest, ListVolumesResponse,
    ValidateVolumeCapabilitiesRequest, ValidateVolumeCapabilitiesResponse, Volume,
    controller_get_volume_response, list_volumes_response,
};
use crate::proto::ksp::{
    AttachVolumeRequest, ClusterStatusRequest, CreateCloneRequest,
    CreateSnapshotRequest as KspCreateSnapshotRequest,
    CreateVolumeRequest as KspCreateVolumeRequest,
    DeleteSnapshotRequest as KspDeleteSnapshotRequest,
    DeleteVolumeRequest as KspDeleteVolumeRequest, DetachVolumeRequest, ExpandVolumeRequest,
    GetVolumeRequest, ListSnapshotsRequest as KspListSnapshotsRequest,
    ListVolumesRequest as KspListVolumesRequest, SnapshotInfo as KspSnapshotInfo, VolumeDescriptor,
};

#[derive(Clone)]
pub struct CsiController {
    control: Arc<dyn ControlApi>,
    metrics: Arc<Metrics>,
}

impl CsiController {
    pub fn new(control: Arc<dyn ControlApi>, metrics: Arc<Metrics>) -> Self {
        Self { control, metrics }
    }

    fn map_error(operation: &str, error: AppError) -> Status {
        match &error {
            AppError::InvalidArgument(_) => Status::invalid_argument(error.to_string()),
            AppError::NotFound(_) => Status::not_found(error.to_string()),
            AppError::AlreadyExists(_) => Status::already_exists(error.to_string()),
            AppError::FailedPrecondition(message) if message.contains("snapshots are disabled") => {
                Status::unimplemented(error.to_string())
            }
            AppError::FailedPrecondition(_) => Status::failed_precondition(error.to_string()),
            AppError::PermissionDenied(_) => Status::permission_denied(error.to_string()),
            AppError::Unavailable(_) => Status::unavailable(error.to_string()),
            AppError::Engine(message) if message.contains("out of space") => {
                Status::resource_exhausted(error.to_string())
            }
            _ => {
                tracing::error!(operation, error = %error, "CSI controller operation failed");
                error.to_grpc()
            }
        }
    }

    fn parse_capabilities(
        capabilities: &[crate::proto::csi::VolumeCapability],
    ) -> Result<(AccessMode, String), Status> {
        if capabilities.is_empty() {
            return Err(Status::invalid_argument(
                "volume_capabilities must not be empty",
            ));
        }
        let mut access_mode = None;
        let mut fs_type = String::new();
        for capability in capabilities {
            let mode = capability
                .access_mode
                .as_ref()
                .and_then(|mode| Mode::try_from(mode.mode).ok())
                .ok_or_else(|| Status::invalid_argument("unsupported access mode"))?;
            let parsed = match mode {
                Mode::SingleNodeWriter => AccessMode::SingleNodeWriter,
                Mode::SingleNodeReaderOnly => AccessMode::SingleNodeReaderOnly,
                Mode::MultiNodeReaderOnly => AccessMode::MultiNodeReaderOnly,
                Mode::MultiNodeSingleWriter => AccessMode::MultiNodeSingleWriter,
                Mode::MultiNodeMultiWriter => AccessMode::MultiNodeMultiWriter,
                Mode::SingleNodeSingleWriter => AccessMode::SingleNodeWriterPod,
                Mode::SingleNodeMultiWriter => AccessMode::SingleNodeWriter,
                Mode::Unknown => {
                    return Err(Status::invalid_argument(
                        "access mode UNKNOWN is not supported",
                    ));
                }
            };
            if let Some(previous) = access_mode
                && previous != parsed
            {
                return Err(Status::invalid_argument(
                    "all volume capabilities must use the same access mode",
                ));
            }
            access_mode = Some(parsed);
            match &capability.access_type {
                Some(AccessType::Mount(mount)) => {
                    if !mount.fs_type.is_empty() {
                        if fs_type.is_empty() {
                            fs_type = mount.fs_type.clone();
                        } else if fs_type != mount.fs_type {
                            return Err(Status::invalid_argument("conflicting filesystem types"));
                        }
                    }
                }
                Some(AccessType::Block(_)) => {
                    return Err(Status::invalid_argument(
                        "raw block volumes are not supported yet",
                    ));
                }
                None => {
                    return Err(Status::invalid_argument(
                        "volume capability has no access type",
                    ));
                }
            }
        }
        Ok((access_mode.unwrap(), fs_type))
    }

    fn requested_size(range: Option<&CapacityRange>) -> Result<u64, Status> {
        let required = range.map(|r| r.required_bytes).unwrap_or(MIB as i64);
        let limit = range.map(|r| r.limit_bytes).unwrap_or(0);
        if required < 0 || limit < 0 {
            return Err(Status::invalid_argument("negative capacity range"));
        }
        let required = required.max(1) as u64;
        // Round up to 1 MiB.
        let rounded = required.div_ceil(MIB) * MIB;
        if limit > 0 && rounded > limit as u64 {
            return Err(Status::out_of_range(format!(
                "requested size {required} cannot be rounded to {rounded} within limit {limit}"
            )));
        }
        Ok(rounded)
    }

    fn to_csi_snapshot(snapshot: &KspSnapshotInfo) -> crate::proto::csi::Snapshot {
        let seconds = snapshot.created_at_ms.div_euclid(1000);
        let nanos = (snapshot.created_at_ms.rem_euclid(1000) * 1_000_000) as i32;
        crate::proto::csi::Snapshot {
            size_bytes: snapshot.size_bytes as i64,
            snapshot_id: snapshot.snapshot_id.clone(),
            source_volume_id: snapshot.volume_id.clone(),
            creation_time: Some(prost_types::Timestamp { seconds, nanos }),
            ready_to_use: true,
            group_snapshot_id: snapshot.group_id.clone(),
        }
    }

    fn to_csi_volume(descriptor: &VolumeDescriptor) -> Volume {
        let mut context = std::collections::HashMap::new();
        context.insert(
            "replicationFactor".to_string(),
            descriptor.replication_factor.to_string(),
        );
        context.insert("storageClass".to_string(), descriptor.storage_class.clone());
        context.insert(
            "storage.kubernetes.io/name".to_string(),
            descriptor.id.clone(),
        );
        Volume {
            capacity_bytes: descriptor.size_bytes as i64,
            volume_id: descriptor.id.clone(),
            volume_context: context,
            content_source: None,
            accessible_topology: Vec::new(),
        }
    }
}

#[tonic::async_trait]
impl Controller for CsiController {
    async fn create_volume(
        &self,
        request: Request<CreateVolumeRequest>,
    ) -> Result<Response<CreateVolumeResponse>, Status> {
        let request = request.into_inner();
        if request.name.is_empty() {
            return Err(Status::invalid_argument("volume name is required"));
        }
        let (access_mode, fs_type) = Self::parse_capabilities(&request.volume_capabilities)?;
        let size_bytes = Self::requested_size(request.capacity_range.as_ref())?;
        if let Some(content_source) = request.volume_content_source.as_ref() {
            let snapshot_id = match &content_source.r#type {
                Some(crate::proto::csi::volume_content_source::Type::Snapshot(snapshot)) => {
                    snapshot.snapshot_id.clone()
                }
                Some(crate::proto::csi::volume_content_source::Type::Volume(_)) => {
                    return Err(Status::invalid_argument(
                        "cloning a volume directly is not supported; use a snapshot",
                    ));
                }
                None => {
                    return Err(Status::invalid_argument(
                        "volume_content_source has no source",
                    ));
                }
            };
            if snapshot_id.is_empty() {
                return Err(Status::invalid_argument("snapshot_id is required"));
            }
            // Probe snapshot support first; disabled snapshots map to
            // UNIMPLEMENTED with a clear message.
            let _ = self
                .control
                .rpc_list_snapshots(KspListSnapshotsRequest {
                    volume_id: String::new(),
                })
                .await
                .map_err(|error| Self::map_error("create_volume", error))?;
            let mut descriptor = self
                .control
                .rpc_create_clone(CreateCloneRequest {
                    name: request.name.clone(),
                    snapshot_id,
                })
                .await
                .map_err(|error| Self::map_error("create_volume", error))?;
            if size_bytes > descriptor.size_bytes {
                descriptor = self
                    .control
                    .rpc_expand_volume(ExpandVolumeRequest {
                        volume_id: descriptor.id.clone(),
                        size_bytes,
                    })
                    .await
                    .map_err(|error| Self::map_error("create_volume", error))?;
            }
            self.metrics.counter_inc(
                crate::observability::names::VOLUME_OPS_TOTAL,
                &[("op", "csi_clone")],
            );
            return Ok(Response::new(CreateVolumeResponse {
                volume: Some(Self::to_csi_volume(&descriptor)),
            }));
        }

        let replication_factor = match request.parameters.get("replication_factor") {
            Some(value) => value.parse::<u32>().map_err(|_| {
                Status::invalid_argument("replication_factor must be a positive integer")
            })?,
            None => 1,
        };
        let storage_class = request
            .parameters
            .get("storage_class")
            .cloned()
            .unwrap_or_else(|| "standard".to_string());
        let filesystem_type = if fs_type.is_empty() {
            "ext4".to_string()
        } else {
            fs_type
        };
        let allowed_nodes = match request.parameters.get("allowed_nodes") {
            Some(value) if !value.is_empty() => value
                .split(',')
                .map(|name| {
                    NodeId::new(name.trim().to_string())
                        .map_err(|_| Status::invalid_argument(format!("invalid node name {name}")))
                })
                .collect::<Result<Vec<_>, _>>()?,
            _ => Vec::new(),
        };
        let allowed_node_names: Vec<String> =
            allowed_nodes.iter().map(ToString::to_string).collect();

        // Idempotency: an existing volume with the same name is returned only
        // when the requested capacity and all creating parameters match.
        let existing = self
            .control
            .rpc_list_volumes(KspListVolumesRequest {})
            .await
            .map_err(|error| Self::map_error("create_volume", error))?
            .volumes;
        if let Some(found) = existing.iter().find(|volume| volume.name == request.name) {
            let limit = request
                .capacity_range
                .as_ref()
                .map(|range| range.limit_bytes)
                .unwrap_or(0);
            let capacity_compatible =
                found.size_bytes >= size_bytes && (limit <= 0 || found.size_bytes <= limit as u64);
            let mut existing_nodes = found.allowed_nodes.clone();
            let mut requested_nodes = allowed_node_names.clone();
            existing_nodes.sort();
            requested_nodes.sort();
            let compatible = capacity_compatible
                && found.replication_factor == replication_factor
                && found.storage_class == storage_class
                && found.access_mode == access_mode.as_str()
                && found.filesystem_type == filesystem_type
                && existing_nodes == requested_nodes;
            if compatible {
                return Ok(Response::new(CreateVolumeResponse {
                    volume: Some(Self::to_csi_volume(found)),
                }));
            }
            return Err(Status::already_exists(format!(
                "volume {} exists with different parameters",
                request.name
            )));
        }

        let ksp_request = KspCreateVolumeRequest {
            name: request.name.clone(),
            size_bytes,
            replication_factor,
            storage_class,
            access_mode: access_mode.as_str().to_string(),
            filesystem_type,
            allowed_nodes: allowed_node_names,
        };
        let descriptor = self
            .control
            .rpc_create_volume(ksp_request)
            .await
            .map_err(|error| Self::map_error("create_volume", error))?;
        self.metrics.counter_inc(
            crate::observability::names::VOLUME_OPS_TOTAL,
            &[("op", "csi_create")],
        );
        Ok(Response::new(CreateVolumeResponse {
            volume: Some(Self::to_csi_volume(&descriptor)),
        }))
    }

    async fn delete_volume(
        &self,
        request: Request<DeleteVolumeRequest>,
    ) -> Result<Response<DeleteVolumeResponse>, Status> {
        let volume_id = request.into_inner().volume_id;
        if volume_id.is_empty() {
            return Err(Status::invalid_argument("volume_id is required"));
        }
        match self
            .control
            .rpc_delete_volume(KspDeleteVolumeRequest {
                volume_id: volume_id.clone(),
            })
            .await
        {
            Ok(_) => Ok(Response::new(DeleteVolumeResponse {})),
            Err(AppError::NotFound(_)) => Ok(Response::new(DeleteVolumeResponse {})),
            Err(error) => Err(Self::map_error("delete_volume", error)),
        }
    }

    async fn controller_publish_volume(
        &self,
        request: Request<ControllerPublishVolumeRequest>,
    ) -> Result<Response<ControllerPublishVolumeResponse>, Status> {
        let request = request.into_inner();
        if request.volume_id.is_empty() || request.node_id.is_empty() {
            return Err(Status::invalid_argument(
                "volume_id and node_id are required",
            ));
        }
        let response = self
            .control
            .rpc_attach_volume(AttachVolumeRequest {
                volume_id: request.volume_id.clone(),
                node_name: request.node_id.clone(),
            })
            .await
            .map_err(|error| Self::map_error("controller_publish_volume", error))?;
        if !response.attached {
            return Err(Status::failed_precondition(response.error));
        }
        let mut publish_context = std::collections::HashMap::new();
        publish_context.insert("node_id".to_string(), response.node_name);
        Ok(Response::new(ControllerPublishVolumeResponse {
            publish_context,
        }))
    }

    async fn controller_unpublish_volume(
        &self,
        request: Request<ControllerUnpublishVolumeRequest>,
    ) -> Result<Response<ControllerUnpublishVolumeResponse>, Status> {
        let request = request.into_inner();
        if request.volume_id.is_empty() {
            return Err(Status::invalid_argument("volume_id is required"));
        }
        let node_id = if request.node_id.is_empty() {
            // Unpublish from whichever node currently holds the volume.
            match self
                .control
                .rpc_get_volume(GetVolumeRequest {
                    volume_id: request.volume_id.clone(),
                })
                .await
            {
                Ok(response) => response
                    .volume
                    .map(|volume| volume.attached_node)
                    .unwrap_or_default(),
                Err(AppError::NotFound(_)) => {
                    return Ok(Response::new(ControllerUnpublishVolumeResponse {}));
                }
                Err(error) => return Err(Self::map_error("controller_unpublish_volume", error)),
            }
        } else {
            request.node_id
        };
        if node_id.is_empty() {
            return Ok(Response::new(ControllerUnpublishVolumeResponse {}));
        }
        self.control
            .rpc_detach_volume(DetachVolumeRequest {
                volume_id: request.volume_id,
                node_name: node_id,
            })
            .await
            .map_err(|error| Self::map_error("controller_unpublish_volume", error))?;
        Ok(Response::new(ControllerUnpublishVolumeResponse {}))
    }

    async fn validate_volume_capabilities(
        &self,
        request: Request<ValidateVolumeCapabilitiesRequest>,
    ) -> Result<Response<ValidateVolumeCapabilitiesResponse>, Status> {
        let request = request.into_inner();
        if request.volume_id.is_empty() {
            return Err(Status::invalid_argument("volume_id is required"));
        }
        let response = self
            .control
            .rpc_get_volume(GetVolumeRequest {
                volume_id: request.volume_id,
            })
            .await
            .map_err(|error| Self::map_error("validate_volume_capabilities", error))?;
        if response.volume.is_none() {
            return Err(Status::not_found("volume not found"));
        }
        match Self::parse_capabilities(&request.volume_capabilities) {
            Ok(_) => Ok(Response::new(ValidateVolumeCapabilitiesResponse {
                confirmed: Some(validate_volume_capabilities_response::Confirmed {
                    volume_context: Default::default(),
                    volume_capabilities: request.volume_capabilities,
                    parameters: request.parameters,
                    mutable_parameters: Default::default(),
                }),
                message: String::new(),
            })),
            Err(status) => Ok(Response::new(ValidateVolumeCapabilitiesResponse {
                confirmed: None,
                message: status.message().to_string(),
            })),
        }
    }

    async fn list_volumes(
        &self,
        request: Request<ListVolumesRequest>,
    ) -> Result<Response<ListVolumesResponse>, Status> {
        let request = request.into_inner();
        if request.max_entries < 0 {
            return Err(Status::invalid_argument("max_entries must not be negative"));
        }
        let start = if request.starting_token.is_empty() {
            0usize
        } else {
            request
                .starting_token
                .parse::<usize>()
                .map_err(|_| Status::aborted("invalid starting_token"))?
        };
        let volumes = self
            .control
            .rpc_list_volumes(KspListVolumesRequest {})
            .await
            .map_err(|error| Self::map_error("list_volumes", error))?
            .volumes;
        if start > volumes.len() {
            return Err(Status::aborted("starting_token out of range"));
        }
        let max = if request.max_entries == 0 {
            volumes.len()
        } else {
            request.max_entries as usize
        };
        let total = volumes.len();
        let page: Vec<VolumeDescriptor> = volumes.into_iter().skip(start).take(max).collect();
        let entries = page
            .iter()
            .map(|descriptor| list_volumes_response::Entry {
                volume: Some(Self::to_csi_volume(descriptor)),
                status: Some(list_volumes_response::VolumeStatus {
                    published_node_ids: if descriptor.attached_node.is_empty() {
                        Vec::new()
                    } else {
                        vec![descriptor.attached_node.clone()]
                    },
                    volume_condition: None,
                }),
            })
            .collect::<Vec<_>>();
        let next_token = if request.max_entries > 0 && start + page.len() < total {
            (start + page.len()).to_string()
        } else {
            String::new()
        };
        Ok(Response::new(ListVolumesResponse {
            entries,
            next_token,
        }))
    }

    async fn get_capacity(
        &self,
        _request: Request<GetCapacityRequest>,
    ) -> Result<Response<GetCapacityResponse>, Status> {
        let status = self
            .control
            .rpc_cluster_status(ClusterStatusRequest {})
            .await
            .map_err(|error| Self::map_error("get_capacity", error))?;
        let available = status
            .total_capacity_bytes
            .saturating_sub(status.used_capacity_bytes);
        Ok(Response::new(GetCapacityResponse {
            available_capacity: available as i64,
            maximum_volume_size: None,
            minimum_volume_size: Some(MIB as i64),
        }))
    }

    async fn controller_get_capabilities(
        &self,
        _request: Request<ControllerGetCapabilitiesRequest>,
    ) -> Result<Response<ControllerGetCapabilitiesResponse>, Status> {
        let rpc = |rpc_type: RpcType| ControllerServiceCapability {
            r#type: Some(crate::proto::csi::controller_service_capability::Type::Rpc(
                Rpc {
                    r#type: rpc_type as i32,
                },
            )),
        };
        let mut capabilities = vec![
            rpc(RpcType::CreateDeleteVolume),
            rpc(RpcType::PublishUnpublishVolume),
            rpc(RpcType::ListVolumes),
            rpc(RpcType::GetCapacity),
            rpc(RpcType::ExpandVolume),
            rpc(RpcType::ListVolumesPublishedNodes),
        ];
        // Advertise snapshot RPCs only when the control plane has snapshots
        // enabled; disabled deployments keep the historical capability set.
        if self
            .control
            .rpc_list_snapshots(KspListSnapshotsRequest {
                volume_id: String::new(),
            })
            .await
            .is_ok()
        {
            capabilities.push(rpc(RpcType::CreateDeleteSnapshot));
            capabilities.push(rpc(RpcType::ListSnapshots));
        }
        Ok(Response::new(ControllerGetCapabilitiesResponse {
            capabilities,
        }))
    }

    async fn controller_expand_volume(
        &self,
        request: Request<ControllerExpandVolumeRequest>,
    ) -> Result<Response<ControllerExpandVolumeResponse>, Status> {
        let request = request.into_inner();
        if request.volume_id.is_empty() {
            return Err(Status::invalid_argument("volume_id is required"));
        }
        let Some(range) = request.capacity_range.as_ref() else {
            return Err(Status::invalid_argument("capacity_range is required"));
        };
        let size_bytes = Self::requested_size(Some(range))?;
        let current = self
            .control
            .rpc_get_volume(GetVolumeRequest {
                volume_id: request.volume_id.clone(),
            })
            .await
            .map_err(|error| Self::map_error("controller_expand_volume", error))?;
        let Some(current) = current.volume else {
            return Err(Status::not_found("volume not found"));
        };
        if current.size_bytes >= size_bytes {
            // Expanding to an equal or smaller size is idempotent and must
            // return the current capacity rather than a shrink error.
            return Ok(Response::new(ControllerExpandVolumeResponse {
                capacity_bytes: current.size_bytes as i64,
                node_expansion_required: true,
            }));
        }
        let descriptor = self
            .control
            .rpc_expand_volume(ExpandVolumeRequest {
                volume_id: request.volume_id,
                size_bytes,
            })
            .await
            .map_err(|error| Self::map_error("controller_expand_volume", error))?;
        Ok(Response::new(ControllerExpandVolumeResponse {
            capacity_bytes: descriptor.size_bytes as i64,
            node_expansion_required: true,
        }))
    }

    async fn controller_get_volume(
        &self,
        request: Request<ControllerGetVolumeRequest>,
    ) -> Result<Response<ControllerGetVolumeResponse>, Status> {
        let volume_id = request.into_inner().volume_id;
        let response = self
            .control
            .rpc_get_volume(GetVolumeRequest { volume_id })
            .await
            .map_err(|error| Self::map_error("controller_get_volume", error))?;
        let Some(volume) = response.volume else {
            return Err(Status::not_found("volume not found"));
        };
        Ok(Response::new(ControllerGetVolumeResponse {
            volume: Some(Self::to_csi_volume(&volume)),
            status: Some(controller_get_volume_response::VolumeStatus {
                published_node_ids: if volume.attached_node.is_empty() {
                    Vec::new()
                } else {
                    vec![volume.attached_node.clone()]
                },
                volume_condition: None,
            }),
        }))
    }

    async fn create_snapshot(
        &self,
        request: Request<CreateSnapshotRequest>,
    ) -> Result<Response<CreateSnapshotResponse>, Status> {
        let request = request.into_inner();
        // Probe the feature flag through the control plane. When snapshots are
        // disabled the default control plane returns FailedPrecondition with a
        // well-known message, mapped to UNIMPLEMENTED for CSI compatibility.
        let _ = self
            .control
            .rpc_list_snapshots(KspListSnapshotsRequest {
                volume_id: String::new(),
            })
            .await
            .map_err(|error| Self::map_error("create_snapshot", error))?;
        if request.source_volume_id.is_empty() {
            return Err(Status::invalid_argument("source_volume_id is required"));
        }
        if request.name.is_empty() {
            return Err(Status::invalid_argument("snapshot name is required"));
        }
        let snapshot = self
            .control
            .rpc_create_snapshot(KspCreateSnapshotRequest {
                volume_id: request.source_volume_id,
                name: request.name,
            })
            .await
            .map_err(|error| Self::map_error("create_snapshot", error))?;
        Ok(Response::new(CreateSnapshotResponse {
            snapshot: Some(Self::to_csi_snapshot(&snapshot)),
        }))
    }

    async fn delete_snapshot(
        &self,
        request: Request<DeleteSnapshotRequest>,
    ) -> Result<Response<DeleteSnapshotResponse>, Status> {
        let snapshot_id = request.into_inner().snapshot_id;
        if snapshot_id.is_empty() {
            return Err(Status::invalid_argument("snapshot_id is required"));
        }
        match self
            .control
            .rpc_delete_snapshot(KspDeleteSnapshotRequest { snapshot_id })
            .await
        {
            Ok(_) => Ok(Response::new(DeleteSnapshotResponse {})),
            Err(AppError::NotFound(_)) => Ok(Response::new(DeleteSnapshotResponse {})),
            Err(error) => Err(Self::map_error("delete_snapshot", error)),
        }
    }

    async fn list_snapshots(
        &self,
        request: Request<ListSnapshotsRequest>,
    ) -> Result<Response<ListSnapshotsResponse>, Status> {
        let request = request.into_inner();
        if request.max_entries < 0 {
            return Err(Status::invalid_argument("max_entries must not be negative"));
        }
        let snapshots = self
            .control
            .rpc_list_snapshots(KspListSnapshotsRequest {
                volume_id: request.source_volume_id.clone(),
            })
            .await
            .map_err(|error| Self::map_error("list_snapshots", error))?
            .snapshots;
        let filtered: Vec<KspSnapshotInfo> = snapshots
            .into_iter()
            .filter(|snapshot| {
                request.snapshot_id.is_empty() || snapshot.snapshot_id == request.snapshot_id
            })
            .collect();
        let start = if request.starting_token.is_empty() {
            0usize
        } else {
            request
                .starting_token
                .parse::<usize>()
                .map_err(|_| Status::aborted("invalid starting_token"))?
        };
        if start > filtered.len() {
            return Err(Status::aborted("starting_token out of range"));
        }
        let max = if request.max_entries == 0 {
            filtered.len()
        } else {
            request.max_entries as usize
        };
        let total = filtered.len();
        let page: Vec<KspSnapshotInfo> = filtered.into_iter().skip(start).take(max).collect();
        let entries = page
            .iter()
            .map(
                |snapshot| crate::proto::csi::list_snapshots_response::Entry {
                    snapshot: Some(Self::to_csi_snapshot(snapshot)),
                },
            )
            .collect::<Vec<_>>();
        let next_token = if request.max_entries > 0 && start + page.len() < total {
            (start + page.len()).to_string()
        } else {
            String::new()
        };
        Ok(Response::new(ListSnapshotsResponse {
            entries,
            next_token,
        }))
    }

    async fn controller_modify_volume(
        &self,
        _request: Request<crate::proto::csi::ControllerModifyVolumeRequest>,
    ) -> Result<Response<crate::proto::csi::ControllerModifyVolumeResponse>, Status> {
        Err(Status::unimplemented("modify volume is not implemented"))
    }
}

use crate::proto::csi::validate_volume_capabilities_response;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::controlplane::{ControlPlane, ControlPlaneConfig};
    use crate::core::domain::Volume;
    use crate::core::ids::ReplicaId;
    use crate::proto::csi::VolumeCapability;
    use crate::proto::csi::volume_capability::{AccessMode as CsiAccessMode, MountVolume};

    fn mount_capability() -> VolumeCapability {
        VolumeCapability {
            access_type: Some(AccessType::Mount(MountVolume {
                fs_type: "ext4".into(),
                mount_flags: vec![],
                volume_mount_group: String::new(),
            })),
            access_mode: Some(CsiAccessMode {
                mode: Mode::SingleNodeWriter as i32,
            }),
        }
    }

    async fn controller() -> (tempfile::TempDir, Arc<ControlPlane>, CsiController) {
        use crate::agent::api::InProcessAgent;
        use crate::agent::service::AgentService;
        use crate::core::config::AppConfig;
        use crate::core::ids::NodeId;
        use crate::engine::{PoolEngine, PoolOptions};
        use crate::proto::ksp::RegisterNodeRequest;

        let dir = tempfile::tempdir().unwrap();
        let pool_dir = dir.path().join("pool");
        let engine = Arc::new(
            PoolEngine::create(
                &pool_dir,
                PoolOptions {
                    pool_id: "pool-1".into(),
                    node_name: "node-a".into(),
                    capacity_bytes: 64 * MIB,
                    extent_size_bytes: 4 * MIB,
                },
            )
            .unwrap(),
        );
        let config = AppConfig {
            node_name: "node-a".into(),
            ..Default::default()
        };
        let agent = Arc::new(AgentService::new(
            &config,
            &pool_dir,
            engine,
            Arc::new(Metrics::new()),
        ));
        let control = Arc::new(
            ControlPlane::new(
                None,
                ControlPlaneConfig::default(),
                Arc::new(Metrics::new()),
            )
            .unwrap(),
        );
        control
            .register_node(RegisterNodeRequest {
                node_name: "node-a".into(),
                address: "inproc://node-a".into(),
                inventory: None,
                storage_capacity_bytes: 64 * MIB,
                pool_dir: pool_dir.to_string_lossy().to_string(),
                host: String::new(),
                rack: String::new(),
                availability_zone: String::new(),
            })
            .await
            .unwrap();
        control.register_agent(
            NodeId::new("node-a").unwrap(),
            Arc::new(InProcessAgent::new(agent)),
        );
        let service = CsiController::new(
            Arc::clone(&control) as Arc<dyn ControlApi>,
            Arc::new(Metrics::new()),
        );
        (dir, control, service)
    }

    fn create_request(name: &str, bytes: i64) -> CreateVolumeRequest {
        CreateVolumeRequest {
            name: name.to_string(),
            capacity_range: Some(CapacityRange {
                required_bytes: bytes,
                limit_bytes: 0,
            }),
            volume_capabilities: vec![mount_capability()],
            parameters: Default::default(),
            secrets: Default::default(),
            volume_content_source: None,
            accessibility_requirements: None,
            mutable_parameters: Default::default(),
        }
    }

    #[tokio::test]
    async fn identity_controller_capabilities() {
        let (_dir, _control, controller) = controller().await;
        let response = controller
            .controller_get_capabilities(Request::new(ControllerGetCapabilitiesRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(response.capabilities.len(), 6);
    }

    #[tokio::test]
    async fn create_volume_validates_inputs_and_creates_through_control_plane() {
        let (_dir, control, controller) = controller().await;
        // Invalid name.
        let error = controller
            .create_volume(Request::new(create_request("", MIB as i64)))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);

        // Too small request rounds up to 1 MiB.
        let created = controller
            .create_volume(Request::new(create_request("pvc-1", 100)))
            .await
            .unwrap()
            .into_inner()
            .volume
            .unwrap();
        assert_eq!(created.capacity_bytes, MIB as i64);
        assert!(!created.volume_id.is_empty());

        let stored = control.find_volume_by_name("pvc-1").await.unwrap().unwrap();
        assert_eq!(stored.id.to_string(), created.volume_id);

        // Idempotent retry returns the same volume.
        let again = controller
            .create_volume(Request::new(create_request("pvc-1", 100)))
            .await
            .unwrap()
            .into_inner()
            .volume
            .unwrap();
        assert_eq!(again.volume_id, created.volume_id);

        // Same name with a different size conflicts.
        let error = controller
            .create_volume(Request::new(create_request("pvc-1", 2 * MIB as i64)))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::AlreadyExists);
    }

    #[tokio::test]
    async fn create_volume_idempotency_requires_matching_parameters() {
        let (_dir, _control, controller) = controller().await;
        let mut request = create_request("pvc-params", MIB as i64);
        request
            .parameters
            .insert("storage_class".into(), "fast".into());
        request
            .parameters
            .insert("allowed_nodes".into(), "node-a".into());
        let created = controller
            .create_volume(Request::new(request.clone()))
            .await
            .unwrap()
            .into_inner()
            .volume
            .unwrap();

        let retry = controller
            .create_volume(Request::new(request.clone()))
            .await
            .unwrap()
            .into_inner()
            .volume
            .unwrap();
        assert_eq!(retry.volume_id, created.volume_id);

        let mut other_storage = request.clone();
        other_storage
            .parameters
            .insert("storage_class".into(), "slow".into());
        assert_eq!(
            controller
                .create_volume(Request::new(other_storage))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::AlreadyExists
        );

        let mut other_fs = request.clone();
        other_fs.volume_capabilities = vec![VolumeCapability {
            access_type: Some(AccessType::Mount(MountVolume {
                fs_type: "xfs".into(),
                mount_flags: vec![],
                volume_mount_group: String::new(),
            })),
            access_mode: Some(CsiAccessMode {
                mode: Mode::SingleNodeWriter as i32,
            }),
        }];
        assert_eq!(
            controller
                .create_volume(Request::new(other_fs))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::AlreadyExists
        );

        let mut other_mode = request.clone();
        other_mode.volume_capabilities = vec![VolumeCapability {
            access_type: Some(AccessType::Mount(MountVolume {
                fs_type: "ext4".into(),
                mount_flags: vec![],
                volume_mount_group: String::new(),
            })),
            access_mode: Some(CsiAccessMode {
                mode: Mode::MultiNodeReaderOnly as i32,
            }),
        }];
        assert_eq!(
            controller
                .create_volume(Request::new(other_mode))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::AlreadyExists
        );

        let mut other_nodes = request;
        other_nodes
            .parameters
            .insert("allowed_nodes".into(), "node-b".into());
        assert_eq!(
            controller
                .create_volume(Request::new(other_nodes))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::AlreadyExists
        );
    }

    #[tokio::test]
    async fn rejects_block_capability_and_unknown_access_mode() {
        let (_dir, _control, controller) = controller().await;
        let mut request = create_request("pvc-block", MIB as i64);
        request.volume_capabilities = vec![VolumeCapability {
            access_type: Some(AccessType::Block(
                crate::proto::csi::volume_capability::BlockVolume {},
            )),
            access_mode: Some(CsiAccessMode {
                mode: Mode::SingleNodeWriter as i32,
            }),
        }];
        let error = controller
            .create_volume(Request::new(request))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);

        let mut request = create_request("pvc-mode", MIB as i64);
        request.volume_capabilities = vec![VolumeCapability {
            access_type: Some(AccessType::Mount(MountVolume {
                fs_type: "ext4".into(),
                mount_flags: vec![],
                volume_mount_group: String::new(),
            })),
            access_mode: Some(CsiAccessMode {
                mode: Mode::Unknown as i32,
            }),
        }];
        let error = controller
            .create_volume(Request::new(request))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }

    #[tokio::test]
    async fn capacity_range_limit_is_enforced() {
        let (_dir, _control, controller) = controller().await;
        let mut request = create_request("pvc-limit", 2 * MIB as i64 + 1);
        request.capacity_range = Some(CapacityRange {
            required_bytes: 2 * MIB as i64 + 1,
            limit_bytes: 2 * MIB as i64 + 100,
        });
        // Rounds up to 3 MiB which exceeds the limit.
        let error = controller
            .create_volume(Request::new(request))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::OutOfRange);
    }

    #[tokio::test]
    async fn delete_is_idempotent_and_list_volumes_paginates() {
        let (_dir, _control, controller) = controller().await;
        for i in 0..3 {
            controller
                .create_volume(Request::new(create_request(
                    &format!("pvc-{i}"),
                    MIB as i64,
                )))
                .await
                .unwrap();
        }
        let page = controller
            .list_volumes(Request::new(ListVolumesRequest {
                max_entries: 2,
                starting_token: String::new(),
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(page.entries.len(), 2);
        assert!(!page.next_token.is_empty());
        let page2 = controller
            .list_volumes(Request::new(ListVolumesRequest {
                max_entries: 2,
                starting_token: page.next_token,
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(page2.entries.len(), 1);

        // Delete unknown volume succeeds (idempotent).
        controller
            .delete_volume(Request::new(DeleteVolumeRequest {
                volume_id: "missing".into(),
                secrets: Default::default(),
            }))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn expand_rounds_up_and_reports_growth() {
        let (_dir, _control, controller) = controller().await;
        let created = controller
            .create_volume(Request::new(create_request("pvc-expand", MIB as i64)))
            .await
            .unwrap()
            .into_inner()
            .volume
            .unwrap();
        let expanded = controller
            .controller_expand_volume(Request::new(ControllerExpandVolumeRequest {
                volume_id: created.volume_id.clone(),
                capacity_range: Some(CapacityRange {
                    required_bytes: 2 * MIB as i64,
                    limit_bytes: 0,
                }),
                secrets: Default::default(),
                volume_capability: None,
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(expanded.capacity_bytes, 2 * MIB as i64);
        assert!(expanded.node_expansion_required);

        // Repeating with an equal or smaller request returns the current size
        // instead of failing as a shrink.
        let repeated = controller
            .controller_expand_volume(Request::new(ControllerExpandVolumeRequest {
                volume_id: created.volume_id,
                capacity_range: Some(CapacityRange {
                    required_bytes: MIB as i64,
                    limit_bytes: 0,
                }),
                secrets: Default::default(),
                volume_capability: None,
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(repeated.capacity_bytes, 2 * MIB as i64);
    }

    #[tokio::test]
    async fn publish_requires_local_replica_and_detach_is_idempotent() {
        let (_dir, _control, controller) = controller().await;
        let created = controller
            .create_volume(Request::new(create_request("pvc-pub", MIB as i64)))
            .await
            .unwrap()
            .into_inner()
            .volume
            .unwrap();
        let error = controller
            .controller_publish_volume(Request::new(ControllerPublishVolumeRequest {
                volume_id: created.volume_id.clone(),
                node_id: "worker-1".into(),
                volume_capability: Some(mount_capability()),
                readonly: false,
                secrets: Default::default(),
                volume_context: Default::default(),
            }))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);

        controller
            .controller_unpublish_volume(Request::new(ControllerUnpublishVolumeRequest {
                volume_id: created.volume_id,
                node_id: String::new(),
                secrets: Default::default(),
            }))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn snapshots_and_modify_are_unimplemented() {
        let (_dir, _control, controller) = controller().await;
        assert_eq!(
            controller
                .create_snapshot(Request::new(CreateSnapshotRequest::default()))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::Unimplemented
        );
        assert_eq!(
            controller
                .list_snapshots(Request::new(ListSnapshotsRequest::default()))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::Unimplemented
        );
        assert_eq!(
            controller
                .controller_modify_volume(Request::new(
                    crate::proto::csi::ControllerModifyVolumeRequest::default()
                ))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::Unimplemented
        );
    }

    #[test]
    fn capacity_range_rounding() {
        let range = CapacityRange {
            required_bytes: 1,
            limit_bytes: 0,
        };
        assert_eq!(CsiController::requested_size(Some(&range)).unwrap(), MIB);
        assert_eq!(CsiController::requested_size(None).unwrap(), MIB);
        let negative = CapacityRange {
            required_bytes: -1,
            limit_bytes: 0,
        };
        assert!(CsiController::requested_size(Some(&negative)).is_err());
    }

    // Keep unused imports referenced in test builds.
    #[allow(dead_code)]
    fn _types(_: Option<Volume>, _: Option<ReplicaId>) {}
}
