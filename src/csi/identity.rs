//! CSI Identity service.

use tonic::{Request, Response, Status};

use crate::proto::csi::identity_server::Identity;
use crate::proto::csi::plugin_capability::{
    Service as ServiceCapability, VolumeExpansion, service::Type as ServiceType,
    volume_expansion::Type as ExpansionType,
};
use crate::proto::csi::{
    GetPluginCapabilitiesRequest, GetPluginCapabilitiesResponse, GetPluginInfoRequest,
    GetPluginInfoResponse, PluginCapability, ProbeRequest, ProbeResponse,
};

pub const PLUGIN_NAME: &str = "ksp.csi.kubernetes-storage";

#[derive(Clone, Default)]
pub struct CsiIdentity {
    ready: bool,
}

impl CsiIdentity {
    pub fn new(ready: bool) -> Self {
        Self { ready }
    }
}

#[tonic::async_trait]
impl Identity for CsiIdentity {
    async fn get_plugin_info(
        &self,
        _request: Request<GetPluginInfoRequest>,
    ) -> Result<Response<GetPluginInfoResponse>, Status> {
        Ok(Response::new(GetPluginInfoResponse {
            name: PLUGIN_NAME.to_string(),
            vendor_version: crate::VERSION.to_string(),
            manifest: Default::default(),
        }))
    }

    async fn get_plugin_capabilities(
        &self,
        _request: Request<GetPluginCapabilitiesRequest>,
    ) -> Result<Response<GetPluginCapabilitiesResponse>, Status> {
        Ok(Response::new(GetPluginCapabilitiesResponse {
            capabilities: vec![
                PluginCapability {
                    r#type: Some(crate::proto::csi::plugin_capability::Type::Service(
                        ServiceCapability {
                            r#type: ServiceType::ControllerService as i32,
                        },
                    )),
                },
                PluginCapability {
                    r#type: Some(crate::proto::csi::plugin_capability::Type::VolumeExpansion(
                        VolumeExpansion {
                            r#type: ExpansionType::Online as i32,
                        },
                    )),
                },
            ],
        }))
    }

    async fn probe(
        &self,
        _request: Request<ProbeRequest>,
    ) -> Result<Response<ProbeResponse>, Status> {
        Ok(Response::new(ProbeResponse {
            ready: Some(self.ready),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn reports_plugin_info_and_capabilities() {
        let service = CsiIdentity::new(true);
        let info = service
            .get_plugin_info(Request::new(GetPluginInfoRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(info.name, PLUGIN_NAME);
        assert!(!info.vendor_version.is_empty());

        let caps = service
            .get_plugin_capabilities(Request::new(GetPluginCapabilitiesRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(caps.capabilities.len(), 2);

        let probe = service
            .probe(Request::new(ProbeRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(probe.ready, Some(true));

        let not_ready = CsiIdentity::new(false)
            .probe(Request::new(ProbeRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(not_ready.ready, Some(false));
    }
}
