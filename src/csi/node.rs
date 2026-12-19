//! CSI Node service.
//!
//! The node plugin runs on every storage node next to the agent. By default it
//! stages a replicated NBD export (`/dev/nbdN`) of the volume and mounts it
//! into pod targets. With `KSP_DATA_PATH=loop` it stages the local LVM logical
//! volume (`/dev/<vg>/<lv>`) directly. Pod I/O routed through the NBD exporter
//! goes through the control plane's replication path; the loop compatibility
//! path goes directly to the local LV.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use tonic::{Request, Response, Status};

use crate::agent::auth::Operation;
use crate::agent::service::AgentService;
use crate::core::domain::MIB;
use crate::core::error::AppError;
use crate::core::ids::validate_path_component;
use crate::csi::node_mount::{MountBackend, VolumeStats};
use crate::nbd::BlockExporter;
use crate::observability::Metrics;
use crate::proto::csi::node_server::Node;
use crate::proto::csi::node_service_capability::Rpc as NodeRpc;
use crate::proto::csi::node_service_capability::rpc::Type as NodeRpcType;
use crate::proto::csi::volume_capability::AccessType;
use crate::proto::csi::volume_usage::Unit as UsageUnit;
use crate::proto::csi::{
    NodeExpandVolumeRequest, NodeExpandVolumeResponse, NodeGetCapabilitiesRequest,
    NodeGetCapabilitiesResponse, NodeGetInfoRequest, NodeGetInfoResponse,
    NodeGetVolumeStatsRequest, NodeGetVolumeStatsResponse, NodePublishVolumeRequest,
    NodePublishVolumeResponse, NodeServiceCapability, NodeStageVolumeRequest,
    NodeStageVolumeResponse, NodeUnpublishVolumeRequest, NodeUnpublishVolumeResponse,
    NodeUnstageVolumeRequest, NodeUnstageVolumeResponse, VolumeCapability, VolumeCondition,
    VolumeUsage,
};
use crate::storage::lvm::LvmConfig;

/// Validates that this node holds an unexpired attachment lease for a volume
/// before NodeStageVolume exposes it.
#[async_trait]
pub trait AttachmentLeaseValidator: Send + Sync {
    async fn validate(&self, volume_id: &str, node_name: &str) -> Result<(), AppError>;
}

/// In-process validator backed by a control plane instance.
pub struct InProcessLeaseValidator {
    control: Arc<crate::controlplane::ControlPlane>,
}

impl InProcessLeaseValidator {
    pub fn new(control: Arc<crate::controlplane::ControlPlane>) -> Self {
        Self { control }
    }
}

#[async_trait]
impl AttachmentLeaseValidator for InProcessLeaseValidator {
    async fn validate(&self, volume_id: &str, node_name: &str) -> Result<(), AppError> {
        self.control
            .validate_attachment_lease(volume_id, node_name)
            .await
            .map(|_| ())
    }
}

/// gRPC validator used by the CSI node process.
pub struct GrpcLeaseValidator {
    reader: crate::replication::lease::GrpcLeaseReader,
}

impl GrpcLeaseValidator {
    pub fn new(endpoint: impl Into<String>, token: Option<String>) -> Self {
        Self {
            reader: crate::replication::lease::GrpcLeaseReader::new(endpoint, token),
        }
    }
}

#[async_trait]
impl AttachmentLeaseValidator for GrpcLeaseValidator {
    async fn validate(&self, volume_id: &str, node_name: &str) -> Result<(), AppError> {
        use crate::replication::lease::LeaseReader;
        let lease = self.reader.fetch_lease(volume_id).await?;
        let Some(lease) = lease else {
            return Err(AppError::FailedPrecondition(format!(
                "volume {volume_id} has no attachment lease"
            )));
        };
        if lease.is_expired(crate::core::health::now_ms()) {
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
        Ok(())
    }
}

#[derive(Clone)]
pub struct CsiNode {
    node_name: String,
    agent: Arc<AgentService>,
    backend: Arc<dyn MountBackend>,
    exporter: Option<Arc<dyn BlockExporter>>,
    lease_validator: Option<Arc<dyn AttachmentLeaseValidator>>,
    lvm: Option<LvmConfig>,
    published: Arc<Mutex<BTreeMap<String, String>>>,
    metrics: Arc<Metrics>,
}

impl CsiNode {
    pub fn new(
        node_name: impl Into<String>,
        agent: Arc<AgentService>,
        backend: Arc<dyn MountBackend>,
        metrics: Arc<Metrics>,
    ) -> Self {
        Self {
            node_name: node_name.into(),
            agent,
            backend,
            exporter: None,
            lease_validator: None,
            lvm: None,
            published: Arc::new(Mutex::new(BTreeMap::new())),
            metrics,
        }
    }

    /// Enables the replicated NBD data path for this node plugin. Without an
    /// exporter the local-device compatibility path stages the LVM LV device.
    pub fn with_exporter(mut self, exporter: Arc<dyn BlockExporter>) -> Self {
        self.exporter = Some(exporter);
        self
    }

    /// Enables attachment lease validation on the exported-device stage path.
    pub fn with_lease_validator(mut self, validator: Arc<dyn AttachmentLeaseValidator>) -> Self {
        self.lease_validator = Some(validator);
        self
    }

    /// Configures LVM logical volume devices (`/dev/<vg>/<lv>`) for local
    /// staging and expansion.
    pub fn with_lvm(mut self, config: LvmConfig) -> Self {
        self.lvm = Some(config);
        self
    }

    pub fn exporter(&self) -> Option<&Arc<dyn BlockExporter>> {
        self.exporter.as_ref()
    }

    pub fn node_name(&self) -> &str {
        &self.node_name
    }

    fn validate_volume_id(volume_id: &str) -> Result<(), AppError> {
        if volume_id.is_empty() {
            return Err(AppError::InvalidArgument("volume_id is required".into()));
        }
        validate_path_component(volume_id, "volume")
    }

    fn validate_target_path(path: &str, field: &str) -> Result<(), AppError> {
        if path.is_empty() {
            return Err(AppError::InvalidArgument(format!("{field} is required")));
        }
        if !path.starts_with('/') {
            return Err(AppError::InvalidArgument(format!(
                "{field} must be an absolute path"
            )));
        }
        if path == "/" || path.starts_with("/dev/") || path.contains("..") || path.contains('\0') {
            return Err(AppError::InvalidArgument(format!(
                "{field} is not a safe mount path"
            )));
        }
        Ok(())
    }

    fn parse_fs_type(capability: Option<&VolumeCapability>) -> Result<String, AppError> {
        let Some(capability) = capability else {
            return Ok("ext4".to_string());
        };
        match &capability.access_type {
            Some(AccessType::Mount(mount)) => {
                let fs_type = if mount.fs_type.is_empty() {
                    "ext4"
                } else {
                    mount.fs_type.as_str()
                };
                if !matches!(fs_type, "ext4" | "xfs") {
                    return Err(AppError::InvalidArgument(format!(
                        "unsupported filesystem type {fs_type}"
                    )));
                }
                Ok(fs_type.to_string())
            }
            Some(AccessType::Block(_)) => Err(AppError::InvalidArgument(
                "raw block volumes are not supported".into(),
            )),
            None => Err(AppError::InvalidArgument(
                "volume capability has no access type".into(),
            )),
        }
    }

    pub fn do_stage(&self, request: &NodeStageVolumeRequest) -> Result<(), AppError> {
        if self.exporter.is_some() {
            return Err(AppError::FailedPrecondition(
                "exported block devices must be staged through the asynchronous CSI path".into(),
            ));
        }
        Self::validate_volume_id(&request.volume_id)?;
        Self::validate_target_path(&request.staging_target_path, "staging_target_path")?;
        let fs_type = Self::parse_fs_type(request.volume_capability.as_ref())?;
        self.agent
            .authorize_operation(Operation::MountReplica, &request.volume_id)?;
        let lvm = self.lvm.as_ref().ok_or_else(|| {
            AppError::FailedPrecondition("CSI node LVM configuration is required".into())
        })?;
        let lv = lvm.volume_lv(&request.volume_id)?;
        let device = lvm.device_path(&lv);
        self.backend.stage_lv(
            &device.to_string_lossy(),
            &request.staging_target_path,
            &fs_type,
        )?;
        self.metrics.counter_inc(
            crate::observability::names::VOLUME_OPS_TOTAL,
            &[("op", "node_stage")],
        );
        Ok(())
    }

    /// Stage path used when the replicated NBD exporter is enabled. The
    /// exporter allocates `/dev/nbdN`, starts the server and returns the
    /// device; the backend then formats (only a blank device) and mounts it.
    async fn stage_exported(&self, request: &NodeStageVolumeRequest) -> Result<(), AppError> {
        Self::validate_volume_id(&request.volume_id)?;
        Self::validate_target_path(&request.staging_target_path, "staging_target_path")?;
        let fs_type = Self::parse_fs_type(request.volume_capability.as_ref())?;
        self.agent
            .authorize_operation(Operation::MountReplica, &request.volume_id)?;
        if let Some(validator) = &self.lease_validator {
            validator
                .validate(&request.volume_id, &self.node_name)
                .await?;
        }
        let exporter = self
            .exporter
            .as_ref()
            .ok_or_else(|| AppError::FailedPrecondition("NBD exporter is not configured".into()))?;

        let already_exported = exporter.exported(&request.volume_id).is_some();
        let device = exporter.export(&request.volume_id).await?;
        let backend = Arc::clone(&self.backend);
        let device_path = device.device_path.clone();
        let staging_path = request.staging_target_path.clone();
        let result = tokio::task::spawn_blocking(move || {
            backend.stage_device(&device_path, &staging_path, &fs_type)
        })
        .await;

        match result {
            Ok(Ok(())) => {
                self.metrics.counter_inc(
                    crate::observability::names::VOLUME_OPS_TOTAL,
                    &[("op", "node_stage")],
                );
                Ok(())
            }
            Ok(Err(error)) => {
                // Release a device allocated by this attempt. A pre-existing
                // export is left alone so a repeated stage does not tear down
                // an already mounted volume.
                if !already_exported {
                    let _ = exporter.unexport(&request.volume_id).await;
                }
                Err(error)
            }
            Err(join_error) => {
                if !already_exported {
                    let _ = exporter.unexport(&request.volume_id).await;
                }
                Err(AppError::Internal(format!(
                    "node device stage task failed: {join_error}"
                )))
            }
        }
    }

    /// Idempotently unmounts an exported device and releases it. Returns
    /// `false` when no exporter is configured, so the caller can use the local
    /// LVM device path.
    async fn unstage_exported(&self, request: &NodeUnstageVolumeRequest) -> Result<bool, AppError> {
        Self::validate_volume_id(&request.volume_id)?;
        Self::validate_target_path(&request.staging_target_path, "staging_target_path")?;
        self.agent
            .authorize_operation(Operation::MountReplica, &request.volume_id)?;
        let Some(exporter) = self.exporter.as_ref() else {
            return Ok(false);
        };
        let Some(device) = exporter.exported(&request.volume_id) else {
            // CSI unmount must be idempotent; there is nothing left to release.
            return Ok(true);
        };

        let backend = Arc::clone(&self.backend);
        let device_path = device.device_path.clone();
        let staging_path = request.staging_target_path.clone();
        tokio::task::spawn_blocking(move || backend.unstage_device(&device_path, &staging_path))
            .await
            .map_err(|error| AppError::Internal(format!("node unstage task failed: {error}")))??;
        // Only release the device after the filesystem is unmounted; if the
        // unmount fails we keep the export alive and return the error.
        exporter.unexport(&request.volume_id).await?;
        self.metrics.counter_inc(
            crate::observability::names::VOLUME_OPS_TOTAL,
            &[("op", "node_unstage")],
        );
        Ok(true)
    }

    pub fn do_unstage(&self, request: &NodeUnstageVolumeRequest) -> Result<(), AppError> {
        Self::validate_volume_id(&request.volume_id)?;
        Self::validate_target_path(&request.staging_target_path, "staging_target_path")?;
        self.agent
            .authorize_operation(Operation::MountReplica, &request.volume_id)?;
        let lvm = self.lvm.as_ref().ok_or_else(|| {
            AppError::FailedPrecondition("CSI node LVM configuration is required".into())
        })?;
        let lv = lvm.volume_lv(&request.volume_id)?;
        let device = lvm.device_path(&lv);
        self.backend
            .unstage_lv(&device.to_string_lossy(), &request.staging_target_path)?;
        Ok(())
    }

    pub fn do_publish(&self, request: &NodePublishVolumeRequest) -> Result<(), AppError> {
        Self::validate_volume_id(&request.volume_id)?;
        Self::validate_target_path(&request.target_path, "target_path")?;
        Self::validate_target_path(&request.staging_target_path, "staging_target_path")?;
        Self::parse_fs_type(request.volume_capability.as_ref())?;
        self.agent
            .authorize_operation(Operation::MountReplica, &request.volume_id)?;
        if !self.backend.is_mounted(&request.staging_target_path) {
            return Err(AppError::FailedPrecondition(format!(
                "staging path {} is not mounted",
                request.staging_target_path
            )));
        }
        if let Ok(published) = self.published.lock()
            && let Some(existing) = published.get(&request.volume_id)
            && existing != &request.target_path
        {
            return Err(AppError::FailedPrecondition(format!(
                "volume {} is already published to another pod target on node {}",
                request.volume_id, self.node_name
            )));
        }
        self.backend.publish(
            &request.staging_target_path,
            &request.target_path,
            request.readonly,
        )?;
        if let Ok(mut published) = self.published.lock() {
            published.insert(request.volume_id.clone(), request.target_path.clone());
        }
        self.metrics.counter_inc(
            crate::observability::names::VOLUME_OPS_TOTAL,
            &[("op", "node_publish")],
        );
        Ok(())
    }

    pub fn do_unpublish(&self, request: &NodeUnpublishVolumeRequest) -> Result<(), AppError> {
        Self::validate_volume_id(&request.volume_id)?;
        Self::validate_target_path(&request.target_path, "target_path")?;
        self.agent
            .authorize_operation(Operation::MountReplica, &request.volume_id)?;
        self.backend.unpublish(&request.target_path)?;
        if let Ok(mut published) = self.published.lock()
            && published
                .get(&request.volume_id)
                .is_some_and(|target| target == &request.target_path)
        {
            published.remove(&request.volume_id);
        }
        Ok(())
    }

    pub fn do_stats(&self, request: &NodeGetVolumeStatsRequest) -> Result<VolumeStats, AppError> {
        Self::validate_volume_id(&request.volume_id)?;
        Self::validate_target_path(&request.volume_path, "volume_path")?;
        self.backend.stats(&request.volume_path)
    }

    pub fn do_expand(&self, request: &NodeExpandVolumeRequest) -> Result<u64, AppError> {
        Self::validate_volume_id(&request.volume_id)?;
        Self::validate_target_path(&request.volume_path, "volume_path")?;
        let fs_type = Self::parse_fs_type(request.volume_capability.as_ref())?;
        self.agent
            .authorize_operation(Operation::MountReplica, &request.volume_id)?;
        if self
            .exporter
            .as_ref()
            .is_some_and(|exporter| exporter.exported(&request.volume_id).is_some())
        {
            return Err(AppError::FailedPrecondition(
                "online expansion of an NBD-exported volume is not supported in this phase".into(),
            ));
        }
        let lvm = self.lvm.as_ref().ok_or_else(|| {
            AppError::FailedPrecondition("CSI node LVM configuration is required".into())
        })?;
        let lv = lvm.volume_lv(&request.volume_id)?;
        let device = lvm.device_path(&lv);
        self.backend
            .expand_lv(&device.to_string_lossy(), &request.volume_path, &fs_type)?;
        let capacity = match request.capacity_range.as_ref() {
            Some(range) if range.required_bytes > 0 => {
                (range.required_bytes as u64).div_ceil(MIB) * MIB
            }
            _ => self.backend.stats(&request.volume_path)?.total_bytes,
        };
        self.metrics.counter_inc(
            crate::observability::names::VOLUME_OPS_TOTAL,
            &[("op", "node_expand")],
        );
        Ok(capacity)
    }

    fn stats_response(stats: VolumeStats) -> NodeGetVolumeStatsResponse {
        NodeGetVolumeStatsResponse {
            usage: vec![
                VolumeUsage {
                    available: stats.available_bytes as i64,
                    total: stats.total_bytes as i64,
                    used: stats.used_bytes as i64,
                    unit: UsageUnit::Bytes as i32,
                },
                VolumeUsage {
                    available: stats.free_inodes as i64,
                    total: stats.total_inodes as i64,
                    used: stats.total_inodes.saturating_sub(stats.free_inodes) as i64,
                    unit: UsageUnit::Inodes as i32,
                },
            ],
            volume_condition: Some(VolumeCondition {
                abnormal: false,
                message: "volume is healthy".to_string(),
            }),
        }
    }
}

fn map_blocking_error(error: tokio::task::JoinError) -> Status {
    Status::internal(format!("node task failed: {error}"))
}

#[tonic::async_trait]
impl Node for CsiNode {
    async fn node_stage_volume(
        &self,
        request: Request<NodeStageVolumeRequest>,
    ) -> Result<Response<NodeStageVolumeResponse>, Status> {
        let inner = request.into_inner();
        let service = self.clone();
        if service.exporter.is_some() {
            service
                .stage_exported(&inner)
                .await
                .map_err(|error| error.to_grpc())?;
        } else {
            tokio::task::spawn_blocking(move || service.do_stage(&inner))
                .await
                .map_err(map_blocking_error)?
                .map_err(|error| error.to_grpc())?;
        }
        Ok(Response::new(NodeStageVolumeResponse {}))
    }

    async fn node_unstage_volume(
        &self,
        request: Request<NodeUnstageVolumeRequest>,
    ) -> Result<Response<NodeUnstageVolumeResponse>, Status> {
        let inner = request.into_inner();
        let service = self.clone();
        if service.exporter.is_some() {
            service
                .unstage_exported(&inner)
                .await
                .map_err(|error| error.to_grpc())?;
        } else {
            tokio::task::spawn_blocking(move || service.do_unstage(&inner))
                .await
                .map_err(map_blocking_error)?
                .map_err(|error| error.to_grpc())?;
        }
        Ok(Response::new(NodeUnstageVolumeResponse {}))
    }

    async fn node_publish_volume(
        &self,
        request: Request<NodePublishVolumeRequest>,
    ) -> Result<Response<NodePublishVolumeResponse>, Status> {
        let inner = request.into_inner();
        let service = self.clone();
        tokio::task::spawn_blocking(move || service.do_publish(&inner))
            .await
            .map_err(map_blocking_error)?
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(NodePublishVolumeResponse {}))
    }

    async fn node_unpublish_volume(
        &self,
        request: Request<NodeUnpublishVolumeRequest>,
    ) -> Result<Response<NodeUnpublishVolumeResponse>, Status> {
        let inner = request.into_inner();
        let service = self.clone();
        tokio::task::spawn_blocking(move || service.do_unpublish(&inner))
            .await
            .map_err(map_blocking_error)?
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(NodeUnpublishVolumeResponse {}))
    }

    async fn node_get_volume_stats(
        &self,
        request: Request<NodeGetVolumeStatsRequest>,
    ) -> Result<Response<NodeGetVolumeStatsResponse>, Status> {
        let inner = request.into_inner();
        let service = self.clone();
        let stats = tokio::task::spawn_blocking(move || service.do_stats(&inner))
            .await
            .map_err(map_blocking_error)?
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(Self::stats_response(stats)))
    }

    async fn node_expand_volume(
        &self,
        request: Request<NodeExpandVolumeRequest>,
    ) -> Result<Response<NodeExpandVolumeResponse>, Status> {
        let inner = request.into_inner();
        let service = self.clone();
        let capacity = tokio::task::spawn_blocking(move || service.do_expand(&inner))
            .await
            .map_err(map_blocking_error)?
            .map_err(|error| error.to_grpc())?;
        Ok(Response::new(NodeExpandVolumeResponse {
            capacity_bytes: capacity as i64,
        }))
    }

    async fn node_get_capabilities(
        &self,
        _request: Request<NodeGetCapabilitiesRequest>,
    ) -> Result<Response<NodeGetCapabilitiesResponse>, Status> {
        let capability = |rpc_type: NodeRpcType| NodeServiceCapability {
            r#type: Some(crate::proto::csi::node_service_capability::Type::Rpc(
                NodeRpc {
                    r#type: rpc_type as i32,
                },
            )),
        };
        Ok(Response::new(NodeGetCapabilitiesResponse {
            capabilities: vec![
                capability(NodeRpcType::StageUnstageVolume),
                capability(NodeRpcType::GetVolumeStats),
                capability(NodeRpcType::ExpandVolume),
            ],
        }))
    }

    async fn node_get_info(
        &self,
        _request: Request<NodeGetInfoRequest>,
    ) -> Result<Response<NodeGetInfoResponse>, Status> {
        Ok(Response::new(NodeGetInfoResponse {
            node_id: self.node_name.clone(),
            max_volumes_per_node: 0,
            accessible_topology: None,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::config::AppConfig;
    use crate::engine::{PoolEngine, PoolOptions};
    use crate::nbd::{BlockExporter, ExportedDevice};
    use crate::proto::csi::volume_capability::access_mode::Mode;
    use crate::proto::csi::volume_capability::{AccessMode, MountVolume};
    use async_trait::async_trait;
    use std::collections::{BTreeMap, HashSet};
    use std::sync::Mutex;

    #[derive(Default)]
    struct FakeBackend {
        mounted: Mutex<HashSet<String>>,
        published: Mutex<Vec<(String, String, bool)>>,
        staged: Mutex<Vec<(String, String, String)>>,
        staged_devices: Mutex<Vec<(String, String, String)>>,
        unstaged_devices: Mutex<Vec<(String, String)>>,
        stats: Mutex<VolumeStats>,
        fail_publish: Mutex<bool>,
        fail_stage_device: Mutex<bool>,
    }

    impl MountBackend for FakeBackend {
        fn is_mounted(&self, path: &str) -> bool {
            self.mounted.lock().unwrap().contains(path)
        }
        fn publish(&self, staging: &str, target: &str, readonly: bool) -> Result<(), AppError> {
            if *self.fail_publish.lock().unwrap() {
                return Err(AppError::Engine("publish failed".into()));
            }
            self.published.lock().unwrap().push((
                staging.to_string(),
                target.to_string(),
                readonly,
            ));
            self.mounted.lock().unwrap().insert(target.to_string());
            Ok(())
        }
        fn unpublish(&self, target: &str) -> Result<(), AppError> {
            self.mounted.lock().unwrap().remove(target);
            Ok(())
        }
        fn stats(&self, _path: &str) -> Result<VolumeStats, AppError> {
            Ok(self.stats.lock().unwrap().clone())
        }
        fn stage_lv(
            &self,
            device_path: &str,
            staging_path: &str,
            fs_type: &str,
        ) -> Result<(), AppError> {
            if device_path.ends_with("-v-vol-missing") {
                return Err(AppError::NotFound(format!(
                    "LVM device {device_path} not found"
                )));
            }
            self.staged.lock().unwrap().push((
                device_path.to_string(),
                staging_path.to_string(),
                fs_type.to_string(),
            ));
            self.mounted
                .lock()
                .unwrap()
                .insert(staging_path.to_string());
            Ok(())
        }
        fn unstage_lv(&self, _device_path: &str, staging_path: &str) -> Result<(), AppError> {
            self.mounted.lock().unwrap().remove(staging_path);
            Ok(())
        }
        fn expand_lv(
            &self,
            _device_path: &str,
            _volume_path: &str,
            _fs_type: &str,
        ) -> Result<(), AppError> {
            Ok(())
        }
        fn stage_device(
            &self,
            device_path: &str,
            staging_path: &str,
            fs_type: &str,
        ) -> Result<(), AppError> {
            if *self.fail_stage_device.lock().unwrap() {
                return Err(AppError::Engine("stage device failed".into()));
            }
            self.staged_devices.lock().unwrap().push((
                device_path.to_string(),
                staging_path.to_string(),
                fs_type.to_string(),
            ));
            self.mounted
                .lock()
                .unwrap()
                .insert(staging_path.to_string());
            Ok(())
        }
        fn unstage_device(&self, device_path: &str, staging_path: &str) -> Result<(), AppError> {
            self.mounted.lock().unwrap().remove(staging_path);
            self.unstaged_devices
                .lock()
                .unwrap()
                .push((device_path.to_string(), staging_path.to_string()));
            Ok(())
        }
        fn expand_device(
            &self,
            _device_path: &str,
            _volume_path: &str,
            _fs_type: &str,
        ) -> Result<(), AppError> {
            Ok(())
        }
    }

    #[derive(Default)]
    struct FakeExporter {
        exports: Mutex<BTreeMap<String, ExportedDevice>>,
        unexports: Mutex<Vec<String>>,
        fail_export: Mutex<bool>,
    }

    #[async_trait]
    impl BlockExporter for FakeExporter {
        async fn export(&self, volume_id: &str) -> Result<ExportedDevice, AppError> {
            if *self.fail_export.lock().unwrap() {
                return Err(AppError::Unavailable("injected export failure".into()));
            }
            let mut exports = self.exports.lock().unwrap();
            if let Some(device) = exports.get(volume_id) {
                return Ok(device.clone());
            }
            let device = ExportedDevice {
                volume_id: volume_id.to_string(),
                device_path: "/dev/nbd0".to_string(),
                socket_path: None,
            };
            exports.insert(volume_id.to_string(), device.clone());
            Ok(device)
        }

        async fn unexport(&self, volume_id: &str) -> Result<(), AppError> {
            self.exports.lock().unwrap().remove(volume_id);
            self.unexports.lock().unwrap().push(volume_id.to_string());
            Ok(())
        }

        fn exported(&self, volume_id: &str) -> Option<ExportedDevice> {
            self.exports.lock().unwrap().get(volume_id).cloned()
        }
    }

    struct Fixture {
        _dir: tempfile::TempDir,
        service: CsiNode,
        backend: Arc<FakeBackend>,
    }

    fn fixture() -> Fixture {
        fixture_with(None)
    }

    fn fixture_with(exporter: Option<Arc<FakeExporter>>) -> Fixture {
        let dir = tempfile::tempdir().unwrap();
        let pool_dir = dir.path().join("pool");
        let engine = PoolEngine::create(
            &pool_dir,
            PoolOptions {
                pool_id: "pool-1".into(),
                node_name: "node-a".into(),
                capacity_bytes: 16 * 1024 * 1024,
                extent_size_bytes: 4 * 1024 * 1024,
            },
        )
        .unwrap();
        let engine = Arc::new(engine);
        engine.create_volume("vol-1", 2 * 1024 * 1024, 1).unwrap();
        let mut config = AppConfig {
            node_name: "node-a".into(),
            ..Default::default()
        };
        config.enable_loop_mounts = true;
        let agent = Arc::new(AgentService::new(
            &config,
            &pool_dir,
            Arc::clone(&engine),
            Arc::new(Metrics::new()),
        ));
        let backend = Arc::new(FakeBackend::default());
        let service = CsiNode::new(
            "node-a",
            agent,
            Arc::clone(&backend) as Arc<dyn MountBackend>,
            Arc::new(Metrics::new()),
        )
        .with_lvm(LvmConfig::default());
        let service = match exporter {
            Some(exporter) => service.with_exporter(exporter as Arc<dyn BlockExporter>),
            None => service,
        };
        Fixture {
            _dir: dir,
            service,
            backend,
        }
    }

    fn fixture_with_exporter() -> (Fixture, Arc<FakeExporter>) {
        let exporter = Arc::new(FakeExporter::default());
        let fixture = fixture_with(Some(Arc::clone(&exporter)));
        (fixture, exporter)
    }

    fn capability(fs_type: &str) -> Option<VolumeCapability> {
        Some(VolumeCapability {
            access_type: Some(AccessType::Mount(MountVolume {
                fs_type: fs_type.into(),
                mount_flags: vec![],
                volume_mount_group: String::new(),
            })),
            access_mode: Some(AccessMode {
                mode: Mode::SingleNodeWriter as i32,
            }),
        })
    }

    fn stage_request() -> NodeStageVolumeRequest {
        NodeStageVolumeRequest {
            volume_id: "vol-1".into(),
            publish_context: Default::default(),
            staging_target_path: "/var/lib/kubelet/staging/vol-1".into(),
            volume_capability: capability("ext4"),
            secrets: Default::default(),
            volume_context: Default::default(),
        }
    }

    #[test]
    fn stage_publish_stats_unpublish_unstage_flow() {
        let f = fixture();
        f.service.do_stage(&stage_request()).unwrap();
        let staged = f.backend.staged.lock().unwrap();
        assert_eq!(staged.len(), 1);
        assert_eq!(staged[0].0, "/dev/ksp/ksp-v-vol-1");
        drop(staged);

        let publish = NodePublishVolumeRequest {
            volume_id: "vol-1".into(),
            publish_context: Default::default(),
            staging_target_path: "/var/lib/kubelet/staging/vol-1".into(),
            target_path: "/var/lib/kubelet/pods/uid/volumes/vol-1".into(),
            volume_capability: capability("ext4"),
            readonly: false,
            secrets: Default::default(),
            volume_context: Default::default(),
        };
        f.service.do_publish(&publish).unwrap();
        assert!(f.backend.is_mounted(&publish.target_path));

        *f.backend.stats.lock().unwrap() = VolumeStats {
            total_bytes: 2048,
            available_bytes: 1024,
            used_bytes: 1024,
            total_inodes: 10,
            free_inodes: 7,
        };
        let stats = f
            .service
            .do_stats(&NodeGetVolumeStatsRequest {
                volume_id: "vol-1".into(),
                volume_path: publish.target_path.clone(),
                staging_target_path: String::new(),
            })
            .unwrap();
        assert_eq!(stats.total_bytes, 2048);
        let response = CsiNode::stats_response(stats);
        assert_eq!(response.usage.len(), 2);
        assert_eq!(response.usage[0].total, 2048);
        assert_eq!(response.usage[1].used, 3);
        assert!(!response.volume_condition.unwrap().abnormal);

        f.service
            .do_unpublish(&NodeUnpublishVolumeRequest {
                volume_id: "vol-1".into(),
                target_path: publish.target_path.clone(),
            })
            .unwrap();
        assert!(!f.backend.is_mounted(&publish.target_path));
        f.service
            .do_unstage(&NodeUnstageVolumeRequest {
                volume_id: "vol-1".into(),
                staging_target_path: "/var/lib/kubelet/staging/vol-1".into(),
            })
            .unwrap();
        assert!(!f.backend.is_mounted("/var/lib/kubelet/staging/vol-1"));
    }

    #[test]
    fn stage_requires_local_replica_and_valid_paths() {
        let f = fixture();
        let mut request = stage_request();
        request.volume_id = "vol-missing".into();
        let error = f.service.do_stage(&request).unwrap_err();
        assert!(matches!(error, AppError::NotFound(_)));

        let mut request = stage_request();
        request.staging_target_path = "/var/lib/kubelet/../etc".into();
        assert!(f.service.do_stage(&request).is_err());

        let mut request = stage_request();
        request.volume_capability = capability("btrfs");
        assert!(f.service.do_stage(&request).is_err());

        let mut request = stage_request();
        request.volume_id = "../vol-1".into();
        assert!(f.service.do_stage(&request).is_err());
    }

    #[test]
    fn mount_operations_need_policy_enabled() {
        let dir = tempfile::tempdir().unwrap();
        let pool_dir = dir.path().join("pool");
        let engine = Arc::new(
            PoolEngine::create(
                &pool_dir,
                PoolOptions {
                    pool_id: "pool-2".into(),
                    node_name: "node-b".into(),
                    capacity_bytes: 16 * 1024 * 1024,
                    extent_size_bytes: 4 * 1024 * 1024,
                },
            )
            .unwrap(),
        );
        engine.create_volume("vol-1", 2 * 1024 * 1024, 1).unwrap();
        let config = AppConfig {
            node_name: "node-b".into(),
            enable_loop_mounts: false,
            ..Default::default()
        };
        let agent = Arc::new(AgentService::new(
            &config,
            &pool_dir,
            Arc::clone(&engine),
            Arc::new(Metrics::new()),
        ));
        let backend = Arc::new(FakeBackend::default());
        let service = CsiNode::new(
            "node-b",
            agent,
            Arc::clone(&backend) as Arc<dyn MountBackend>,
            Arc::new(Metrics::new()),
        )
        .with_lvm(LvmConfig::default());
        let error = service.do_stage(&stage_request()).unwrap_err();
        assert!(matches!(error, AppError::PermissionDenied(_)));
    }

    #[test]
    fn publish_requires_staged_volume_and_reports_failures() {
        let f = fixture();
        let publish = NodePublishVolumeRequest {
            volume_id: "vol-1".into(),
            publish_context: Default::default(),
            staging_target_path: "/var/lib/kubelet/staging/vol-1".into(),
            target_path: "/var/lib/kubelet/pods/uid/volumes/vol-1".into(),
            volume_capability: capability("ext4"),
            readonly: true,
            secrets: Default::default(),
            volume_context: Default::default(),
        };
        let error = f.service.do_publish(&publish).unwrap_err();
        assert!(matches!(error, AppError::FailedPrecondition(_)));

        f.service.do_stage(&stage_request()).unwrap();
        *f.backend.fail_publish.lock().unwrap() = true;
        let error = f.service.do_publish(&publish).unwrap_err();
        assert!(matches!(error, AppError::Engine(_)));

        *f.backend.fail_publish.lock().unwrap() = false;
        f.service.do_publish(&publish).unwrap();
        let published = f.backend.published.lock().unwrap();
        assert_eq!(published.len(), 1);
        assert!(published[0].2);
    }

    #[test]
    fn expand_rounds_capacity_up_to_mib() {
        let f = fixture();
        f.service.do_stage(&stage_request()).unwrap();
        let capacity = f
            .service
            .do_expand(&NodeExpandVolumeRequest {
                volume_id: "vol-1".into(),
                volume_path: "/var/lib/kubelet/staging/vol-1".into(),
                capacity_range: Some(crate::proto::csi::CapacityRange {
                    required_bytes: (MIB + 1) as i64,
                    limit_bytes: 0,
                }),
                staging_target_path: String::new(),
                volume_capability: capability("ext4"),
                secrets: Default::default(),
            })
            .unwrap();
        assert_eq!(capacity, 2 * MIB);
    }

    #[tokio::test]
    async fn exported_device_stage_and_unstage_release_the_device() {
        let (f, exporter) = fixture_with_exporter();
        f.service.stage_exported(&stage_request()).await.unwrap();
        {
            let staged = f.backend.staged_devices.lock().unwrap();
            assert_eq!(staged.len(), 1);
            assert_eq!(staged[0].0, "/dev/nbd0");
            assert_eq!(staged[0].2, "ext4");
        }
        assert!(exporter.exported("vol-1").is_some());

        let handled = f
            .service
            .unstage_exported(&NodeUnstageVolumeRequest {
                volume_id: "vol-1".into(),
                staging_target_path: "/var/lib/kubelet/staging/vol-1".into(),
            })
            .await
            .unwrap();
        assert!(handled);
        assert_eq!(
            *f.backend.unstaged_devices.lock().unwrap(),
            vec![(
                "/dev/nbd0".to_string(),
                "/var/lib/kubelet/staging/vol-1".to_string()
            )]
        );
        assert!(exporter.exported("vol-1").is_none());
        assert_eq!(
            *exporter.unexports.lock().unwrap(),
            vec!["vol-1".to_string()]
        );
    }

    #[tokio::test]
    async fn exported_stage_failure_releases_the_device() {
        let (f, exporter) = fixture_with_exporter();
        *f.backend.fail_stage_device.lock().unwrap() = true;
        let error = f
            .service
            .stage_exported(&stage_request())
            .await
            .unwrap_err();
        assert!(matches!(error, AppError::Engine(_)));
        assert!(exporter.exported("vol-1").is_none());
        assert_eq!(
            *exporter.unexports.lock().unwrap(),
            vec!["vol-1".to_string()]
        );
    }

    #[tokio::test]
    async fn export_failure_does_not_touch_the_mount_backend() {
        let (f, exporter) = fixture_with_exporter();
        *exporter.fail_export.lock().unwrap() = true;
        let error = f
            .service
            .stage_exported(&stage_request())
            .await
            .unwrap_err();
        assert!(matches!(error, AppError::Unavailable(_)));
        assert!(f.backend.staged_devices.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn sync_stage_rejects_the_exporter_path() {
        let (f, _) = fixture_with_exporter();
        let error = f.service.do_stage(&stage_request()).unwrap_err();
        assert!(matches!(error, AppError::FailedPrecondition(_)));
    }

    #[tokio::test]
    async fn exported_volume_expansion_is_rejected() {
        let (f, _) = fixture_with_exporter();
        f.service.stage_exported(&stage_request()).await.unwrap();
        let error = f
            .service
            .do_expand(&NodeExpandVolumeRequest {
                volume_id: "vol-1".into(),
                volume_path: "/var/lib/kubelet/staging/vol-1".into(),
                capacity_range: None,
                staging_target_path: String::new(),
                volume_capability: capability("ext4"),
                secrets: Default::default(),
            })
            .unwrap_err();
        assert!(matches!(error, AppError::FailedPrecondition(_)));
    }
}
