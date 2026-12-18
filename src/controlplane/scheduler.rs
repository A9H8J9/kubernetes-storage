//! Placement engine: chooses nodes for volume replicas.
//!
//! Selection is deterministic and depends only on cluster state and the
//! request. Candidates must be Ready, allowed by placement constraints, not
//! excluded, and have enough free capacity for one replica. Every replica goes
//! to a different node. When the eligible set has enough distinct failure
//! domains, placement also spreads replicas across hosts, racks and
//! availability zones. Nodes with more free space win; ties break by node
//! name.

use crate::controlplane::state::ClusterState;
use crate::core::domain::{NodeStatus, StorageNode, VolumeSpec};
use crate::core::error::AppError;
use crate::core::ids::NodeId;

#[derive(Debug, Clone)]
pub struct PlacementRequest {
    pub size_bytes: u64,
    pub count: usize,
    pub allowed_nodes: Vec<NodeId>,
    pub exclude_nodes: Vec<NodeId>,
}

pub struct PlacementEngine;

impl PlacementEngine {
    pub fn select_nodes(
        state: &ClusterState,
        request: &PlacementRequest,
    ) -> Result<Vec<NodeId>, AppError> {
        if request.count == 0 {
            return Ok(Vec::new());
        }
        let mut candidates: Vec<&StorageNode> = state
            .nodes
            .values()
            .filter(|node| node.status == NodeStatus::Ready)
            .filter(|node| {
                request.allowed_nodes.is_empty()
                    || request
                        .allowed_nodes
                        .iter()
                        .any(|allowed| allowed == &node.id)
            })
            .filter(|node| !request.exclude_nodes.contains(&node.id))
            .filter(|node| node.available_bytes() >= request.size_bytes)
            .collect();

        candidates.sort_by(|a, b| {
            b.available_bytes()
                .cmp(&a.available_bytes())
                .then_with(|| a.id.as_str().cmp(b.id.as_str()))
        });

        if candidates.len() < request.count {
            return Err(AppError::FailedPrecondition(format!(
                "insufficient eligible nodes: need {} for a {} byte replica, found {}",
                request.count,
                request.size_bytes,
                candidates.len()
            )));
        }

        let mut selected: Vec<NodeId> = Vec::with_capacity(request.count);
        let mut used_hosts: std::collections::HashSet<String> = std::collections::HashSet::new();
        let mut used_racks: std::collections::HashSet<String> = std::collections::HashSet::new();
        let mut used_zones: std::collections::HashSet<String> = std::collections::HashSet::new();

        while selected.len() < request.count {
            let remaining_slots = request.count - selected.len();
            let pool: Vec<&StorageNode> = candidates
                .iter()
                .copied()
                .filter(|node| !selected.contains(&node.id))
                .collect();
            if pool.is_empty() {
                return Err(AppError::FailedPrecondition(format!(
                    "insufficient distinct nodes for {} replicas",
                    request.count
                )));
            }

            // Enforce a failure-domain dimension only when the remaining
            // candidate pool has enough distinct values to fill the remaining
            // slots. Otherwise the cluster cannot satisfy it and we keep the
            // remaining dimensions plus node anti-affinity.
            let enforce_hosts = distinct_count(&pool, |node| node.host_key()) >= remaining_slots
                && pool
                    .iter()
                    .any(|node| !used_hosts.contains(node.host_key()));
            let enforce_racks = distinct_count(&pool, |node| node.rack_key()) >= remaining_slots
                && pool
                    .iter()
                    .any(|node| !used_racks.contains(node.rack_key()));
            let enforce_zones = distinct_count(&pool, |node| node.availability_zone_key())
                >= remaining_slots
                && pool
                    .iter()
                    .any(|node| !used_zones.contains(node.availability_zone_key()));

            let mut eligible: Vec<&StorageNode> = pool
                .iter()
                .copied()
                .filter(|node| !enforce_hosts || !used_hosts.contains(node.host_key()))
                .filter(|node| !enforce_racks || !used_racks.contains(node.rack_key()))
                .filter(|node| !enforce_zones || !used_zones.contains(node.availability_zone_key()))
                .collect();
            if eligible.is_empty() {
                // Relax failure-domain constraints but still pick a new node.
                eligible = pool;
            }
            // Preserve the capacity-first ordering from the initial sort.
            eligible.sort_by(|a, b| {
                b.available_bytes()
                    .cmp(&a.available_bytes())
                    .then_with(|| a.id.as_str().cmp(b.id.as_str()))
            });
            let choice = eligible[0];
            used_hosts.insert(choice.host_key().to_string());
            used_racks.insert(choice.rack_key().to_string());
            used_zones.insert(choice.availability_zone_key().to_string());
            selected.push(choice.id.clone());
        }
        Ok(selected)
    }

    /// Convenience wrapper that derives the request from a volume spec.
    pub fn select_for_spec(
        state: &ClusterState,
        spec: &VolumeSpec,
        count: usize,
        exclude_nodes: Vec<NodeId>,
    ) -> Result<Vec<NodeId>, AppError> {
        Self::select_nodes(
            state,
            &PlacementRequest {
                size_bytes: spec.size_bytes,
                count,
                allowed_nodes: spec.allowed_nodes.clone(),
                exclude_nodes,
            },
        )
    }
}

fn distinct_count<'a, F>(nodes: &[&'a StorageNode], key: F) -> usize
where
    F: Fn(&'a StorageNode) -> &'a str,
{
    nodes
        .iter()
        .map(|node| key(node))
        .collect::<std::collections::HashSet<_>>()
        .len()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::domain::{MIB, StorageNode};
    use crate::core::ids::NodeId;

    fn node(name: &str, capacity: u64, used: u64, status: NodeStatus) -> StorageNode {
        StorageNode {
            id: NodeId::new(name).unwrap(),
            address: format!("{name}:7001"),
            status,
            capacity_bytes: capacity,
            used_bytes: used,
            device_count: 1,
            last_heartbeat_ms: 1,
            registered_at_ms: 1,
            agent_version: "0.1.0".into(),
            host: String::new(),
            rack: String::new(),
            availability_zone: String::new(),
        }
    }

    fn state_with(nodes: Vec<StorageNode>) -> ClusterState {
        let mut state = ClusterState::new();
        for n in nodes {
            state.nodes.insert(n.id.to_string(), n);
        }
        state
    }

    #[test]
    fn prefers_nodes_with_more_free_space() {
        let state = state_with(vec![
            node("worker-a", 100 * MIB, 50 * MIB, NodeStatus::Ready),
            node("worker-b", 100 * MIB, 10 * MIB, NodeStatus::Ready),
            node("worker-c", 100 * MIB, 30 * MIB, NodeStatus::Ready),
        ]);
        let selected = PlacementEngine::select_nodes(
            &state,
            &PlacementRequest {
                size_bytes: 10 * MIB,
                count: 2,
                allowed_nodes: vec![],
                exclude_nodes: vec![],
            },
        )
        .unwrap();
        assert_eq!(selected[0].as_str(), "worker-b");
        assert_eq!(selected[1].as_str(), "worker-c");
    }

    #[test]
    fn places_each_replica_on_a_distinct_node() {
        let state = state_with(vec![
            node("worker-a", 100 * MIB, 0, NodeStatus::Ready),
            node("worker-b", 100 * MIB, 0, NodeStatus::Ready),
            node("worker-c", 100 * MIB, 0, NodeStatus::Ready),
        ]);
        let selected = PlacementEngine::select_nodes(
            &state,
            &PlacementRequest {
                size_bytes: 10 * MIB,
                count: 3,
                allowed_nodes: vec![],
                exclude_nodes: vec![],
            },
        )
        .unwrap();
        assert_eq!(selected.len(), 3);
        let unique: std::collections::HashSet<_> = selected.iter().map(|n| n.to_string()).collect();
        assert_eq!(unique.len(), 3);
    }

    #[test]
    fn skips_not_ready_and_insufficient_capacity_nodes() {
        let state = state_with(vec![
            node("worker-a", 100 * MIB, 0, NodeStatus::NotReady),
            node("worker-b", 100 * MIB, 95 * MIB, NodeStatus::Ready),
            node("worker-c", 100 * MIB, 0, NodeStatus::Ready),
        ]);
        let selected = PlacementEngine::select_nodes(
            &state,
            &PlacementRequest {
                size_bytes: 10 * MIB,
                count: 1,
                allowed_nodes: vec![],
                exclude_nodes: vec![],
            },
        )
        .unwrap();
        assert_eq!(selected[0].as_str(), "worker-c");
    }

    #[test]
    fn honours_allowed_and_excluded_nodes() {
        let state = state_with(vec![
            node("worker-a", 100 * MIB, 0, NodeStatus::Ready),
            node("worker-b", 100 * MIB, 0, NodeStatus::Ready),
            node("worker-c", 100 * MIB, 0, NodeStatus::Ready),
        ]);
        let allowed = vec![
            NodeId::new("worker-b").unwrap(),
            NodeId::new("worker-c").unwrap(),
        ];
        let excluded = vec![NodeId::new("worker-c").unwrap()];
        let selected = PlacementEngine::select_nodes(
            &state,
            &PlacementRequest {
                size_bytes: 10 * MIB,
                count: 1,
                allowed_nodes: allowed,
                exclude_nodes: excluded,
            },
        )
        .unwrap();
        assert_eq!(selected[0].as_str(), "worker-b");
    }

    #[test]
    fn fails_when_not_enough_nodes() {
        let state = state_with(vec![
            node("worker-a", 100 * MIB, 0, NodeStatus::Ready),
            node("worker-b", 100 * MIB, 0, NodeStatus::Ready),
        ]);
        let error = PlacementEngine::select_nodes(
            &state,
            &PlacementRequest {
                size_bytes: 10 * MIB,
                count: 3,
                allowed_nodes: vec![],
                exclude_nodes: vec![],
            },
        )
        .unwrap_err();
        assert!(error.to_string().contains("insufficient eligible nodes"));
    }

    #[test]
    fn spreads_replicas_across_failure_domains() {
        let mut nodes = Vec::new();
        for zone in ["az-a", "az-b", "az-c"] {
            for rack in ["rack-1", "rack-2"] {
                let name = format!("node-{zone}-{rack}");
                let mut n = node(&name, 100 * MIB, 0, NodeStatus::Ready);
                n.host = format!("host-{zone}-{rack}");
                n.rack = format!("{zone}/{rack}");
                n.availability_zone = zone.to_string();
                nodes.push(n);
            }
        }
        let state = state_with(nodes);
        let selected = PlacementEngine::select_nodes(
            &state,
            &PlacementRequest {
                size_bytes: 10 * MIB,
                count: 3,
                allowed_nodes: vec![],
                exclude_nodes: vec![],
            },
        )
        .unwrap();
        let zones: std::collections::HashSet<_> = selected
            .iter()
            .map(|id| state.nodes[id.as_str()].availability_zone.clone())
            .collect();
        let racks: std::collections::HashSet<_> = selected
            .iter()
            .map(|id| state.nodes[id.as_str()].rack.clone())
            .collect();
        assert_eq!(zones.len(), 3);
        assert_eq!(racks.len(), 3);
    }

    #[test]
    fn falls_back_when_a_domain_cannot_be_satisfied() {
        let mut nodes = Vec::new();
        for name in ["worker-a", "worker-b", "worker-c"] {
            let mut n = node(name, 100 * MIB, 0, NodeStatus::Ready);
            n.rack = "rack-1".into();
            n.availability_zone = "az-a".into();
            nodes.push(n);
        }
        let state = state_with(nodes);
        let selected = PlacementEngine::select_nodes(
            &state,
            &PlacementRequest {
                size_bytes: 10 * MIB,
                count: 3,
                allowed_nodes: vec![],
                exclude_nodes: vec![],
            },
        )
        .unwrap();
        assert_eq!(selected.len(), 3);
    }
}
