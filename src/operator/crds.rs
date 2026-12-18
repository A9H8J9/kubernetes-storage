//! API resource definitions for the storage CRDs.
//!
//! The Kubernetes objects are plain dynamic resources so the operator can use
//! the existing `kube` client without generated typed schemas. The matching
//! CRD YAML lives in `deploy/crds/`.

use kube::api::{ApiResource, GroupVersionKind};

pub const GROUP: &str = "storage.ksp.io";
pub const VERSION: &str = "v1alpha1";
pub const FINALIZER: &str = "storage.ksp.io/volume-protection";
pub const AUTOPILOT_GROUP: &str = "autopilot.ksp.io";
pub const AUTOPILOT_VERSION: &str = "v1";
pub const AUTOPILOT_FINALIZER: &str = "autopilot.ksp.io/rule-protection";

pub fn storage_cluster_resource() -> ApiResource {
    ApiResource::from_gvk(&GroupVersionKind::gvk(GROUP, VERSION, "StorageCluster"))
}

pub fn storage_node_resource() -> ApiResource {
    ApiResource::from_gvk(&GroupVersionKind::gvk(GROUP, VERSION, "StorageNode"))
}

pub fn storage_pool_resource() -> ApiResource {
    ApiResource::from_gvk(&GroupVersionKind::gvk(GROUP, VERSION, "StoragePool"))
}

pub fn storage_volume_resource() -> ApiResource {
    ApiResource::from_gvk(&GroupVersionKind::gvk(GROUP, VERSION, "StorageVolume"))
}

pub fn volume_snapshot_resource() -> ApiResource {
    ApiResource::from_gvk(&GroupVersionKind::gvk(GROUP, VERSION, "VolumeSnapshot"))
}

pub fn volume_group_snapshot_resource() -> ApiResource {
    ApiResource::from_gvk(&GroupVersionKind::gvk(
        GROUP,
        VERSION,
        "VolumeGroupSnapshot",
    ))
}

pub fn autopilot_rule_resource() -> ApiResource {
    ApiResource::from_gvk(&GroupVersionKind::gvk(
        AUTOPILOT_GROUP,
        AUTOPILOT_VERSION,
        "AutopilotRule",
    ))
}

/// Typed view of a `VolumeSnapshot` spec.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct VolumeSnapshotSpec {
    pub source_volume_id: String,
    #[serde(default)]
    pub snapshot_name: Option<String>,
}

impl VolumeSnapshotSpec {
    pub fn from_data(data: &serde_json::Value) -> Result<Self, String> {
        let spec = data
            .get("spec")
            .cloned()
            .ok_or_else(|| "VolumeSnapshot has no spec".to_string())?;
        serde_json::from_value(spec)
            .map_err(|error| format!("invalid VolumeSnapshot spec: {error}"))
    }
}

/// Typed view of a `VolumeGroupSnapshot` spec.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct VolumeGroupSnapshotSpec {
    #[serde(default)]
    pub volume_ids: Vec<String>,
    #[serde(default)]
    pub group_id: Option<String>,
}

impl VolumeGroupSnapshotSpec {
    pub fn from_data(data: &serde_json::Value) -> Result<Self, String> {
        let spec = data
            .get("spec")
            .cloned()
            .ok_or_else(|| "VolumeGroupSnapshot has no spec".to_string())?;
        serde_json::from_value(spec)
            .map_err(|error| format!("invalid VolumeGroupSnapshot spec: {error}"))
    }
}

/// Typed view of a `StorageVolume` spec.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct StorageVolumeSpec {
    #[serde(default = "default_size")]
    pub size_bytes: u64,
    #[serde(default = "default_rf")]
    pub replication_factor: u32,
    #[serde(default = "default_storage_class")]
    pub storage_class: String,
    #[serde(default = "default_access_mode")]
    pub access_mode: String,
    #[serde(default = "default_filesystem_type")]
    pub filesystem_type: String,
    #[serde(default)]
    pub allowed_nodes: Vec<String>,
    #[serde(default)]
    pub cluster: Option<String>,
}

fn default_size() -> u64 {
    1024 * 1024
}
fn default_rf() -> u32 {
    1
}
fn default_storage_class() -> String {
    "standard".to_string()
}
fn default_access_mode() -> String {
    "SINGLE_NODE_WRITER".to_string()
}
fn default_filesystem_type() -> String {
    "ext4".to_string()
}

impl Default for StorageVolumeSpec {
    fn default() -> Self {
        Self {
            size_bytes: default_size(),
            replication_factor: default_rf(),
            storage_class: default_storage_class(),
            access_mode: default_access_mode(),
            filesystem_type: default_filesystem_type(),
            allowed_nodes: Vec::new(),
            cluster: None,
        }
    }
}

impl StorageVolumeSpec {
    /// Reads the spec from a dynamic object, applying defaults for missing fields.
    pub fn from_data(data: &serde_json::Value) -> Result<Self, String> {
        let spec = data
            .get("spec")
            .cloned()
            .ok_or_else(|| "StorageVolume has no spec".to_string())?;
        serde_json::from_value(spec).map_err(|error| format!("invalid StorageVolume spec: {error}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spec_defaults_apply() {
        let data = serde_json::json!({ "spec": { "size_bytes": 4096 } });
        let spec = StorageVolumeSpec::from_data(&data).unwrap();
        assert_eq!(spec.size_bytes, 4096);
        assert_eq!(spec.replication_factor, 1);
        assert_eq!(spec.storage_class, "standard");
        assert_eq!(spec.access_mode, "SINGLE_NODE_WRITER");
        assert_eq!(spec.filesystem_type, "ext4");
    }

    #[test]
    fn spec_round_trips() {
        let spec = StorageVolumeSpec {
            size_bytes: 1024 * 1024,
            replication_factor: 2,
            storage_class: "fast".into(),
            access_mode: "multi_node_reader_only".into(),
            filesystem_type: "xfs".into(),
            allowed_nodes: vec!["worker-1".into(), "worker-2".into()],
            cluster: Some("lab".into()),
        };
        let data = serde_json::json!({ "spec": spec });
        assert_eq!(StorageVolumeSpec::from_data(&data).unwrap(), spec);
    }

    #[test]
    fn missing_spec_is_an_error() {
        assert!(StorageVolumeSpec::from_data(&serde_json::json!({})).is_err());
    }

    #[test]
    fn resource_gvks_are_correct() {
        let resource = storage_volume_resource();
        assert_eq!(resource.kind, "StorageVolume");
        assert_eq!(resource.group, GROUP);
        assert_eq!(resource.version, VERSION);
    }
}
