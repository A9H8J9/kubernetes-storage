use k8s_openapi::api::core::v1::Node;
use kube::{Api, Client};

use crate::core::error::AppError;
use crate::kubernetes::node::NodeInfo;

pub struct KubernetesClient {
    client: Client,
}

impl KubernetesClient {
    pub async fn new() -> Result<Self, AppError> {
        let client = Client::try_default().await.map_err(|error| {
            AppError::Internal(format!("Failed to connect to Kubernetes: {error}"))
        })?;

        Ok(Self { client })
    }

    pub async fn list_nodes(&self) -> Result<Vec<NodeInfo>, AppError> {
        let nodes: Api<Node> = Api::all(self.client.clone());

        let result = nodes.list(&Default::default()).await.map_err(|error| {
            AppError::Internal(format!("Failed to list Kubernetes nodes: {error}"))
        })?;

        let node_info = result
            .items
            .into_iter()
            .filter_map(NodeInfo::from_node)
            .collect();

        Ok(node_info)
    }
}
