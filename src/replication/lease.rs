//! Per-volume leases and fencing tokens.
//!
//! A lease grants one node the right to write a volume for a bounded time. The
//! control plane is the single issuer. Acquiring a lease always bumps the
//! volume epoch, so a previous owner is fenced both by the lease identity and
//! by the epoch checks in the engine. The holder must renew before the TTL
//! expires; after expiry the holder must stop writing and any successful write
//! returns EIO at the NBD layer.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tonic::transport::Channel;

use crate::agent::api::TOKEN_HEADER;
use crate::controlplane::cluster::ControlPlane;
use crate::core::error::AppError;
use crate::proto::ksp::control_plane_client::ControlPlaneClient;
use crate::proto::ksp::{
    AcquireLeaseRequest, GetLeaseRequest, LeaseDescriptor, ReleaseLeaseRequest, RenewLeaseRequest,
};

/// Default lease lifetime.
pub const DEFAULT_LEASE_TTL_MS: u64 = 10_000;
/// Default renewal period, shorter than the TTL.
pub const DEFAULT_LEASE_RENEW_INTERVAL_MS: u64 = 3_000;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VolumeLease {
    pub volume_id: String,
    pub owner_node: String,
    pub epoch: u64,
    pub lease_id: String,
    pub fencing_token: String,
    pub expires_at_ms: i64,
    pub ttl_ms: u64,
    #[serde(default)]
    pub request_id: String,
}

impl VolumeLease {
    pub fn is_expired(&self, now_ms: i64) -> bool {
        now_ms >= self.expires_at_ms
    }
}

pub fn lease_to_proto(lease: &VolumeLease) -> LeaseDescriptor {
    LeaseDescriptor {
        volume_id: lease.volume_id.clone(),
        owner_node: lease.owner_node.clone(),
        epoch: lease.epoch,
        lease_id: lease.lease_id.clone(),
        fencing_token: lease.fencing_token.clone(),
        expires_at_ms: lease.expires_at_ms,
        ttl_ms: lease.ttl_ms,
    }
}

pub fn lease_from_proto(lease: LeaseDescriptor) -> VolumeLease {
    VolumeLease {
        volume_id: lease.volume_id,
        owner_node: lease.owner_node,
        epoch: lease.epoch,
        lease_id: lease.lease_id,
        fencing_token: lease.fencing_token,
        expires_at_ms: lease.expires_at_ms,
        ttl_ms: lease.ttl_ms,
        request_id: String::new(),
    }
}

/// Client-side view of the control-plane lease service.
#[async_trait]
pub trait LeaseProvider: Send + Sync {
    async fn acquire(
        &self,
        volume_id: &str,
        node_name: &str,
        request_id: &str,
    ) -> Result<VolumeLease, AppError>;
    async fn renew(
        &self,
        volume_id: &str,
        node_name: &str,
        lease_id: &str,
        committed_seq: u64,
    ) -> Result<VolumeLease, AppError>;
    async fn release(
        &self,
        volume_id: &str,
        node_name: &str,
        lease_id: &str,
    ) -> Result<(), AppError>;
}

/// In-process lease provider used by tests and single-process deployments.
pub struct InProcessLeaseProvider {
    control: Arc<ControlPlane>,
}

impl InProcessLeaseProvider {
    pub fn new(control: Arc<ControlPlane>) -> Self {
        Self { control }
    }
}

#[async_trait]
impl LeaseProvider for InProcessLeaseProvider {
    async fn acquire(
        &self,
        volume_id: &str,
        node_name: &str,
        request_id: &str,
    ) -> Result<VolumeLease, AppError> {
        self.control
            .acquire_lease(volume_id, node_name, request_id)
            .await
    }

    async fn renew(
        &self,
        volume_id: &str,
        node_name: &str,
        lease_id: &str,
        committed_seq: u64,
    ) -> Result<VolumeLease, AppError> {
        self.control
            .renew_lease(volume_id, node_name, lease_id, committed_seq)
            .await
    }

    async fn release(
        &self,
        volume_id: &str,
        node_name: &str,
        lease_id: &str,
    ) -> Result<(), AppError> {
        self.control
            .release_lease(volume_id, node_name, lease_id)
            .await
    }
}

/// gRPC lease provider for the CSI node process.
pub struct GrpcLeaseProvider {
    endpoint: String,
    token: Option<String>,
}

impl GrpcLeaseProvider {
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
            _ => AppError::Unavailable(format!("lease RPC failed: {}", status.message())),
        }
    }
}

#[async_trait]
impl LeaseProvider for GrpcLeaseProvider {
    async fn acquire(
        &self,
        volume_id: &str,
        node_name: &str,
        request_id: &str,
    ) -> Result<VolumeLease, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(AcquireLeaseRequest {
            volume_id: volume_id.to_string(),
            node_name: node_name.to_string(),
            request_id: request_id.to_string(),
        }))?;
        let lease = client
            .acquire_lease(request)
            .await
            .map_err(Self::map_status)?
            .into_inner();
        Ok(lease_from_proto(lease))
    }

    async fn renew(
        &self,
        volume_id: &str,
        node_name: &str,
        lease_id: &str,
        committed_seq: u64,
    ) -> Result<VolumeLease, AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(RenewLeaseRequest {
            volume_id: volume_id.to_string(),
            node_name: node_name.to_string(),
            lease_id: lease_id.to_string(),
            committed_seq,
        }))?;
        let lease = client
            .renew_lease(request)
            .await
            .map_err(Self::map_status)?
            .into_inner();
        Ok(lease_from_proto(lease))
    }

    async fn release(
        &self,
        volume_id: &str,
        node_name: &str,
        lease_id: &str,
    ) -> Result<(), AppError> {
        let mut client = self.connect().await?;
        let request = self.authorized(tonic::Request::new(ReleaseLeaseRequest {
            volume_id: volume_id.to_string(),
            node_name: node_name.to_string(),
            lease_id: lease_id.to_string(),
        }))?;
        client
            .release_lease(request)
            .await
            .map_err(Self::map_status)?;
        Ok(())
    }
}

/// Reads the current lease from the control plane. Used by CSI stage
/// validation.
#[async_trait]
pub trait LeaseReader: Send + Sync {
    async fn fetch_lease(&self, volume_id: &str) -> Result<Option<VolumeLease>, AppError>;
}

#[async_trait]
impl LeaseReader for ControlPlane {
    async fn fetch_lease(&self, volume_id: &str) -> Result<Option<VolumeLease>, AppError> {
        ControlPlane::get_lease(self, volume_id).await
    }
}

/// gRPC lease reader for CSI validation.
pub struct GrpcLeaseReader {
    endpoint: String,
    token: Option<String>,
}

impl GrpcLeaseReader {
    pub fn new(endpoint: impl Into<String>, token: Option<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            token,
        }
    }
}

#[async_trait]
impl LeaseReader for GrpcLeaseReader {
    async fn fetch_lease(&self, volume_id: &str) -> Result<Option<VolumeLease>, AppError> {
        let provider = GrpcLeaseProvider::new(self.endpoint.clone(), self.token.clone());
        let mut client = provider.connect().await?;
        let request = provider.authorized(tonic::Request::new(GetLeaseRequest {
            volume_id: volume_id.to_string(),
        }))?;
        let response = client
            .get_lease(request)
            .await
            .map_err(GrpcLeaseProvider::map_status)?
            .into_inner();
        Ok(response.lease.map(lease_from_proto))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> VolumeLease {
        VolumeLease {
            volume_id: "vol-1".into(),
            owner_node: "node-a".into(),
            epoch: 3,
            lease_id: "lease-3".into(),
            fencing_token: "3:lease-3".into(),
            expires_at_ms: 1_000,
            ttl_ms: 10_000,
            request_id: "req-1".into(),
        }
    }

    #[test]
    fn lease_expiry_is_inclusive_at_expiry_time() {
        let lease = sample();
        assert!(!lease.is_expired(999));
        assert!(lease.is_expired(1_000));
        assert!(lease.is_expired(1_000_001));
    }

    #[test]
    fn lease_round_trips_through_proto() {
        let lease = sample();
        let restored = lease_from_proto(lease_to_proto(&lease));
        assert_eq!(restored.volume_id, lease.volume_id);
        assert_eq!(restored.owner_node, lease.owner_node);
        assert_eq!(restored.epoch, lease.epoch);
        assert_eq!(restored.lease_id, lease.lease_id);
        assert_eq!(restored.fencing_token, lease.fencing_token);
        assert_eq!(restored.expires_at_ms, lease.expires_at_ms);
        assert_eq!(restored.ttl_ms, lease.ttl_ms);
        assert!(restored.request_id.is_empty());
    }
}
