use k8s_openapi::api::core::v1::Node;

#[derive(Debug, Clone)]
pub struct NodeInfo {
    pub name: String,
    pub ready: bool,
    pub cpu_capacity: Option<String>,
    pub memory_capacity: Option<String>,
    pub cpu_allocatable: Option<String>,
    pub memory_allocatable: Option<String>,
}

impl NodeInfo {
    pub fn from_node(node: Node) -> Option<Self> {
        let name = node.metadata.name?;

        let status = node.status.as_ref();

        let ready = status
            .and_then(|s| s.conditions.as_ref())
            .and_then(|conditions| {
                conditions
                    .iter()
                    .find(|condition| condition.type_ == "Ready")
            })
            .map(|condition| condition.status == "True")
            .unwrap_or(false);

        let capacity = status.and_then(|s| s.capacity.as_ref());
        let allocatable = status.and_then(|s| s.allocatable.as_ref());

        let cpu_capacity = capacity
            .and_then(|resources| resources.get("cpu"))
            .map(|quantity| quantity.0.clone());

        let memory_capacity = capacity
            .and_then(|resources| resources.get("memory"))
            .map(|quantity| quantity.0.clone());

        let cpu_allocatable = allocatable
            .and_then(|resources| resources.get("cpu"))
            .map(|quantity| quantity.0.clone());

        let memory_allocatable = allocatable
            .and_then(|resources| resources.get("memory"))
            .map(|quantity| quantity.0.clone());

        Some(Self {
            name,
            ready,
            cpu_capacity,
            memory_capacity,
            cpu_allocatable,
            memory_allocatable,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use k8s_openapi::api::core::v1::{NodeCondition, NodeStatus};
    use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;

    fn make_node(name: Option<&str>, conditions: Option<Vec<NodeCondition>>) -> Node {
        Node {
            metadata: ObjectMeta {
                name: name.map(str::to_string),
                ..Default::default()
            },
            status: Some(NodeStatus {
                conditions,
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    #[test]
    fn ready_node_is_detected_correctly() {
        let node = make_node(
            Some("worker-1"),
            Some(vec![NodeCondition {
                type_: "Ready".to_string(),
                status: "True".to_string(),
                ..Default::default()
            }]),
        );

        let info = NodeInfo::from_node(node).unwrap();

        assert_eq!(info.name, "worker-1");
        assert!(info.ready);
    }

    #[test]
    fn node_without_ready_condition_is_not_ready() {
        let node = make_node(Some("worker-2"), None);

        let info = NodeInfo::from_node(node).unwrap();

        assert!(!info.ready);
    }

    #[test]
    fn node_without_name_is_rejected() {
        let node = make_node(None, None);

        let info = NodeInfo::from_node(node);

        assert!(info.is_none());
    }
}
