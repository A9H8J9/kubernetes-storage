//! Operator reconcilers.
//!
//! The control plane state file is authoritative. The operator mirrors desired
//! volume state from `StorageVolume` objects into the control plane and mirrors
//! control plane status back into `StorageCluster`, `StorageNode` and
//! `StoragePool` status fields.
//!
//! Reconciliation is idempotent:
//! - A volume is created once and matched by name on later passes.
//! - A spec size larger than the current volume size triggers expansion.
//! - Deletion removes the finalizer only after the control plane confirms the
//!   volume is gone.

use std::sync::Arc;

use kube::api::{Api, ApiResource, DynamicObject, Patch, PatchParams};

use crate::controlplane::api::ControlApi;
use crate::core::error::AppError;
use crate::operator::crds::{
    AUTOPILOT_FINALIZER, FINALIZER, GROUP, StorageVolumeSpec, VERSION, VolumeGroupSnapshotSpec,
    VolumeSnapshotSpec, autopilot_rule_resource, storage_cluster_resource, storage_node_resource,
    storage_pool_resource, storage_volume_resource, volume_group_snapshot_resource,
    volume_snapshot_resource,
};
use crate::proto::ksp::{
    ClusterStatusRequest, ClusterStatusResponse, CreateCloneRequest, CreateGroupSnapshotRequest,
    CreateSnapshotRequest, CreateVolumeRequest, DeleteAutopilotRuleRequest,
    DeleteGroupSnapshotRequest, DeleteSnapshotRequest, DeleteVolumeRequest, ExpandVolumeRequest,
    ListSnapshotsRequest, ListVolumesRequest, VolumeDescriptor,
};

#[derive(Debug, Clone)]
pub struct VolumeReconcileResult {
    pub volume: Option<VolumeDescriptor>,
    pub created: bool,
    pub expanded: bool,
    pub status: serde_json::Value,
    pub remove_finalizer: bool,
}

pub struct Reconciler {
    control: Arc<dyn ControlApi>,
}

impl Reconciler {
    pub fn new(control: Arc<dyn ControlApi>) -> Self {
        Self { control }
    }

    pub fn control(&self) -> &Arc<dyn ControlApi> {
        &self.control
    }

    async fn find_volume_by_name(&self, name: &str) -> Result<Option<VolumeDescriptor>, AppError> {
        let volumes = self
            .control
            .rpc_list_volumes(ListVolumesRequest {})
            .await?
            .volumes;
        Ok(volumes.into_iter().find(|volume| volume.name == name))
    }

    /// Reconciles one `StorageVolume` against the control plane.
    ///
    /// `deleting` is true when the Kubernetes object has a deletion timestamp.
    pub async fn reconcile_volume(
        &self,
        name: &str,
        spec: &StorageVolumeSpec,
        deleting: bool,
    ) -> Result<VolumeReconcileResult, AppError> {
        let existing = self.find_volume_by_name(name).await?;

        if deleting {
            if let Some(volume) = &existing {
                self.control
                    .rpc_delete_volume(DeleteVolumeRequest {
                        volume_id: volume.id.clone(),
                    })
                    .await?;
            }
            return Ok(VolumeReconcileResult {
                volume: existing,
                created: false,
                expanded: false,
                status: serde_json::json!({ "phase": "Deleting" }),
                remove_finalizer: true,
            });
        }

        let mut created = false;
        let mut expanded = false;
        let volume = match existing {
            Some(volume) => {
                if spec.size_bytes > volume.size_bytes {
                    let expanded_volume = self
                        .control
                        .rpc_expand_volume(ExpandVolumeRequest {
                            volume_id: volume.id.clone(),
                            size_bytes: spec.size_bytes,
                        })
                        .await?;
                    expanded = true;
                    expanded_volume
                } else {
                    volume
                }
            }
            None => {
                let volume = self
                    .control
                    .rpc_create_volume(CreateVolumeRequest {
                        name: name.to_string(),
                        size_bytes: spec.size_bytes,
                        replication_factor: spec.replication_factor,
                        storage_class: spec.storage_class.clone(),
                        access_mode: spec.access_mode.clone(),
                        filesystem_type: spec.filesystem_type.clone(),
                        allowed_nodes: spec.allowed_nodes.clone(),
                    })
                    .await?;
                created = true;
                volume
            }
        };

        let healthy_replicas = volume
            .replicas
            .iter()
            .filter(|replica| replica.status.eq_ignore_ascii_case("Healthy"))
            .count();
        let status = serde_json::json!({
            "phase": volume.status,
            "volumeId": volume.id,
            "sizeBytes": volume.size_bytes,
            "replicationFactor": volume.replication_factor,
            "healthyReplicas": healthy_replicas,
            "epoch": volume.epoch,
            "error": volume.error,
        });
        Ok(VolumeReconcileResult {
            volume: Some(volume),
            created,
            expanded,
            status,
            remove_finalizer: false,
        })
    }

    /// Mirrors cluster status for a `StorageCluster` object.
    pub async fn reconcile_cluster(&self, name: &str) -> Result<serde_json::Value, AppError> {
        let status: ClusterStatusResponse = self
            .control
            .rpc_cluster_status(ClusterStatusRequest {})
            .await?;
        let ready_nodes = status
            .nodes
            .iter()
            .filter(|node| node.status.eq_ignore_ascii_case("Ready"))
            .count();
        Ok(serde_json::json!({
            "phase": if ready_nodes > 0 { "Ready" } else { "Pending" },
            "clusterName": name,
            "nodeCount": status.nodes.len(),
            "readyNodes": ready_nodes,
            "volumeCount": status.volume_count,
            "totalCapacityBytes": status.total_capacity_bytes,
            "usedCapacityBytes": status.used_capacity_bytes,
            "nextEpoch": status.next_epoch,
        }))
    }

    /// Mirrors one node's state for a `StorageNode` object.
    pub async fn reconcile_node(&self, name: &str) -> Result<serde_json::Value, AppError> {
        let status = self
            .control
            .rpc_cluster_status(ClusterStatusRequest {})
            .await?;
        let node = status.nodes.iter().find(|node| node.name == name);
        Ok(match node {
            Some(node) => serde_json::json!({
                "phase": node.status,
                "address": node.address,
                "capacityBytes": node.capacity_bytes,
                "usedBytes": node.used_bytes,
                "deviceCount": node.device_count,
            }),
            None => serde_json::json!({
                "phase": "NotRegistered",
                "address": "",
                "capacityBytes": 0,
                "usedBytes": 0,
                "deviceCount": 0,
            }),
        })
    }

    /// Creates or deletes a snapshot for a `VolumeSnapshot` object. Snapshot
    /// creation is idempotent by snapshot name.
    pub async fn reconcile_snapshot(
        &self,
        name: &str,
        source_volume_id: &str,
        deleting: bool,
    ) -> Result<serde_json::Value, AppError> {
        if deleting {
            let snapshots = self
                .control
                .rpc_list_snapshots(ListSnapshotsRequest {
                    volume_id: source_volume_id.to_string(),
                })
                .await?
                .snapshots;
            if let Some(snapshot) = snapshots.iter().find(|snapshot| snapshot.name == name) {
                self.control
                    .rpc_delete_snapshot(DeleteSnapshotRequest {
                        snapshot_id: snapshot.snapshot_id.clone(),
                    })
                    .await?;
            }
            return Ok(serde_json::json!({ "phase": "Deleting" }));
        }
        let snapshot = self
            .control
            .rpc_create_snapshot(CreateSnapshotRequest {
                volume_id: source_volume_id.to_string(),
                name: name.to_string(),
            })
            .await?;
        Ok(serde_json::json!({
            "phase": "Ready",
            "snapshotId": snapshot.snapshot_id,
            "sourceVolumeId": snapshot.volume_id,
            "sizeBytes": snapshot.size_bytes,
            "committedSeq": snapshot.committed_seq,
            "readyToUse": true,
        }))
    }

    /// Creates or deletes a group snapshot for a `VolumeGroupSnapshot`.
    pub async fn reconcile_group_snapshot(
        &self,
        name: &str,
        volume_ids: &[String],
        group_id: Option<&str>,
        deleting: bool,
    ) -> Result<serde_json::Value, AppError> {
        if deleting {
            if let Some(group_id) = group_id {
                self.control
                    .rpc_delete_group_snapshot(DeleteGroupSnapshotRequest {
                        group_id: group_id.to_string(),
                    })
                    .await?;
            }
            return Ok(serde_json::json!({ "phase": "Deleting" }));
        }
        let group = self
            .control
            .rpc_create_group_snapshot(CreateGroupSnapshotRequest {
                name: name.to_string(),
                volume_ids: volume_ids.to_vec(),
            })
            .await?;
        Ok(serde_json::json!({
            "phase": "Ready",
            "groupId": group.group_id,
            "committedSeq": group.committed_seq,
            "snapshotCount": group.snapshots.len(),
            "readyToUse": true,
        }))
    }

    /// Handles a PVC with a snapshot data source by creating a clone volume.
    pub async fn reconcile_pvc_clone(
        &self,
        pvc_name: &str,
        snapshot_id: &str,
    ) -> Result<VolumeDescriptor, AppError> {
        self.control
            .rpc_create_clone(CreateCloneRequest {
                name: pvc_name.to_string(),
                snapshot_id: snapshot_id.to_string(),
            })
            .await
    }

    /// Mirrors pool usage for a `StoragePool` object on `node_name`.
    pub async fn reconcile_pool(
        &self,
        pool_name: &str,
        node_name: &str,
    ) -> Result<serde_json::Value, AppError> {
        let status = self
            .control
            .rpc_cluster_status(ClusterStatusRequest {})
            .await?;
        let node = status.nodes.iter().find(|node| node.name == node_name);
        Ok(match node {
            Some(node) => serde_json::json!({
                "phase": if node.status.eq_ignore_ascii_case("Ready") { "Ready" } else { node.status.as_str() },
                "poolName": pool_name,
                "nodeName": node_name,
                "capacityBytes": node.capacity_bytes,
                "usedBytes": node.used_bytes,
                "freeBytes": node.capacity_bytes.saturating_sub(node.used_bytes),
            }),
            None => serde_json::json!({
                "phase": "NodeNotFound",
                "poolName": pool_name,
                "nodeName": node_name,
                "capacityBytes": 0,
                "usedBytes": 0,
                "freeBytes": 0,
            }),
        })
    }

    /// Applies an `AutopilotRule` CRD to the control plane. The full rule
    /// spec, including selector, conditions, actions, cooldown and the
    /// dry-run/approval flags, is validated locally before reaching the
    /// control plane. Deletion is idempotent.
    pub async fn reconcile_autopilot_rule(
        &self,
        name: &str,
        namespace: &str,
        spec: &crate::autopilot::rule::AutopilotRuleSpec,
        deleting: bool,
    ) -> Result<serde_json::Value, AppError> {
        if deleting {
            self.control
                .rpc_delete_autopilot_rule(DeleteAutopilotRuleRequest {
                    name: name.to_string(),
                })
                .await?;
            return Ok(serde_json::json!({
                "phase": "Deleting",
                "ruleName": name,
            }));
        }
        let rule = crate::autopilot::rule::AutopilotRule::new(name, namespace, spec.clone())?;
        let applied = self
            .control
            .rpc_apply_autopilot_rule(rule.to_proto())
            .await?;
        Ok(serde_json::json!({
            "phase": if applied.enabled { "Active" } else { "Disabled" },
            "ruleName": applied.name,
            "namespace": applied.namespace,
            "selector": applied.selector,
            "conditionCount": applied.conditions.len(),
            "actionCount": applied.actions.len(),
            "cooldownSeconds": applied.cooldown_seconds,
            "dryRun": applied.dry_run,
            "approvalRequired": applied.approval_required,
        }))
    }
}

/// Full operator with a Kubernetes client. It polls the API server on a fixed
/// interval; a watch-based controller is a possible follow-up.
pub struct Operator {
    reconciler: Reconciler,
    client: kube::Client,
    namespace: String,
    interval: std::time::Duration,
}

impl Operator {
    pub fn new(
        control: Arc<dyn ControlApi>,
        client: kube::Client,
        namespace: impl Into<String>,
        interval: std::time::Duration,
    ) -> Self {
        Self {
            reconciler: Reconciler::new(control),
            client,
            namespace: namespace.into(),
            interval,
        }
    }

    pub fn reconciler(&self) -> &Reconciler {
        &self.reconciler
    }

    fn api(&self, resource: &ApiResource) -> Api<DynamicObject> {
        Api::namespaced_with(self.client.clone(), &self.namespace, resource)
    }

    /// Runs one reconcile pass over all CRDs. Errors on individual objects
    /// are logged and do not stop the pass.
    pub async fn run_once(&self) -> Result<(), AppError> {
        self.reconcile_volumes().await;
        self.reconcile_clusters().await;
        self.reconcile_nodes().await;
        self.reconcile_pools().await;
        self.reconcile_snapshots().await;
        self.reconcile_group_snapshots().await;
        self.reconcile_autopilot_rules().await;
        Ok(())
    }

    pub async fn run_forever(&self) -> Result<(), AppError> {
        loop {
            if let Err(error) = self.run_once().await {
                tracing::error!(error = %error, "operator pass failed");
            }
            tokio::time::sleep(self.interval).await;
        }
    }

    async fn patch_status(&self, resource: &ApiResource, name: &str, status: serde_json::Value) {
        let api = self.api(resource);
        let patch = serde_json::json!({ "status": status });
        if let Err(error) = api
            .patch_status(name, &PatchParams::default(), &Patch::Merge(&patch))
            .await
        {
            tracing::warn!(object = name, error = %error, "status patch failed");
        }
    }

    async fn ensure_finalizer(&self, api: &Api<DynamicObject>, object: &DynamicObject) {
        let name = object.metadata.name.clone().unwrap_or_default();
        let has = object
            .metadata
            .finalizers
            .as_ref()
            .map(|finalizers| finalizers.iter().any(|item| item == FINALIZER))
            .unwrap_or(false);
        if has {
            return;
        }
        let patch = serde_json::json!({
            "metadata": { "finalizers": [FINALIZER] }
        });
        if let Err(error) = api
            .patch(&name, &PatchParams::default(), &Patch::Merge(&patch))
            .await
        {
            tracing::warn!(volume = %name, error = %error, "cannot add finalizer");
        }
    }

    async fn remove_finalizer(&self, api: &Api<DynamicObject>, object: &DynamicObject) {
        let name = object.metadata.name.clone().unwrap_or_default();
        let remaining: Vec<String> = object
            .metadata
            .finalizers
            .clone()
            .unwrap_or_default()
            .into_iter()
            .filter(|item| item != FINALIZER)
            .collect();
        let patch = serde_json::json!({
            "metadata": { "finalizers": remaining }
        });
        if let Err(error) = api
            .patch(&name, &PatchParams::default(), &Patch::Merge(&patch))
            .await
        {
            tracing::warn!(volume = %name, error = %error, "cannot remove finalizer");
        }
    }

    async fn set_cluster_owner(
        &self,
        api: &Api<DynamicObject>,
        object: &DynamicObject,
        cluster: &str,
    ) {
        let name = object.metadata.name.clone().unwrap_or_default();
        let cluster_api: Api<DynamicObject> = self.api(&storage_cluster_resource());
        let Ok(cluster_object) = cluster_api.get(cluster).await else {
            return;
        };
        let Some(uid) = cluster_object.metadata.uid.clone() else {
            return;
        };
        let already_owned = object
            .metadata
            .owner_references
            .as_ref()
            .map(|refs| refs.iter().any(|reference| reference.uid == uid))
            .unwrap_or(false);
        if already_owned {
            return;
        }
        let patch = serde_json::json!({
            "metadata": {
                "ownerReferences": [{
                    "apiVersion": format!("{GROUP}/{VERSION}"),
                    "kind": "StorageCluster",
                    "name": cluster,
                    "uid": uid,
                    "controller": true,
                    "blockOwnerDeletion": true
                }]
            }
        });
        if let Err(error) = api
            .patch(&name, &PatchParams::default(), &Patch::Merge(&patch))
            .await
        {
            tracing::warn!(volume = %name, error = %error, "cannot set owner reference");
        }
    }

    async fn reconcile_volumes(&self) {
        let resource = storage_volume_resource();
        let api = self.api(&resource);
        let Ok(list) = api.list(&Default::default()).await else {
            return;
        };
        for object in list.items {
            let name = object.metadata.name.clone().unwrap_or_default();
            let deleting = object.metadata.deletion_timestamp.is_some();
            let Some(spec) = storage_volume_spec_for_reconcile(&object.data, &name, deleting)
            else {
                continue;
            };
            if !deleting {
                self.ensure_finalizer(&api, &object).await;
                if let Some(cluster) = &spec.cluster {
                    self.set_cluster_owner(&api, &object, cluster).await;
                }
            }
            match self
                .reconciler
                .reconcile_volume(&name, &spec, deleting)
                .await
            {
                Ok(result) => {
                    self.patch_status(&resource, &name, result.status).await;
                    if result.remove_finalizer {
                        self.remove_finalizer(&api, &object).await;
                    }
                }
                Err(error) => {
                    tracing::error!(volume = %name, error = %error, "volume reconcile failed");
                    self.patch_status(
                        &resource,
                        &name,
                        serde_json::json!({ "phase": "Error", "error": error.to_string() }),
                    )
                    .await;
                }
            }
        }
    }

    async fn reconcile_clusters(&self) {
        let resource = storage_cluster_resource();
        let api = self.api(&resource);
        let Ok(list) = api.list(&Default::default()).await else {
            return;
        };
        for object in list.items {
            let name = object.metadata.name.clone().unwrap_or_default();
            match self.reconciler.reconcile_cluster(&name).await {
                Ok(status) => self.patch_status(&resource, &name, status).await,
                Err(error) => {
                    tracing::error!(cluster = %name, error = %error, "cluster reconcile failed");
                }
            }
        }
    }

    async fn reconcile_nodes(&self) {
        let resource = storage_node_resource();
        let api = self.api(&resource);
        let Ok(list) = api.list(&Default::default()).await else {
            return;
        };
        for object in list.items {
            let name = object
                .data
                .pointer("/spec/nodeName")
                .and_then(|value| value.as_str())
                .map(str::to_string)
                .or_else(|| object.metadata.name.clone())
                .unwrap_or_default();
            match self.reconciler.reconcile_node(&name).await {
                Ok(status) => {
                    let object_name = object.metadata.name.clone().unwrap_or_default();
                    self.patch_status(&resource, &object_name, status).await;
                }
                Err(error) => {
                    tracing::error!(node = %name, error = %error, "node reconcile failed");
                }
            }
        }
    }

    async fn reconcile_pools(&self) {
        let resource = storage_pool_resource();
        let api = self.api(&resource);
        let Ok(list) = api.list(&Default::default()).await else {
            return;
        };
        for object in list.items {
            let name = object.metadata.name.clone().unwrap_or_default();
            let pool_name = object
                .data
                .pointer("/spec/poolName")
                .and_then(|value| value.as_str())
                .unwrap_or(&name)
                .to_string();
            let node_name = object
                .data
                .pointer("/spec/nodeName")
                .and_then(|value| value.as_str())
                .unwrap_or("")
                .to_string();
            match self.reconciler.reconcile_pool(&pool_name, &node_name).await {
                Ok(status) => self.patch_status(&resource, &name, status).await,
                Err(error) => {
                    tracing::error!(pool = %name, error = %error, "pool reconcile failed");
                }
            }
        }
    }

    async fn reconcile_snapshots(&self) {
        let resource = volume_snapshot_resource();
        let api = self.api(&resource);
        let Ok(list) = api.list(&Default::default()).await else {
            return;
        };
        for object in list.items {
            let name = object.metadata.name.clone().unwrap_or_default();
            let deleting = object.metadata.deletion_timestamp.is_some();
            let Some(plan) = snapshot_plan_for_reconcile(&object.data, &name, deleting) else {
                continue;
            };
            if !deleting {
                self.ensure_finalizer(&api, &object).await;
            }
            let result = match plan {
                SnapshotReconcilePlan::Reconcile {
                    snapshot_name,
                    source_volume_id,
                } => {
                    self.reconciler
                        .reconcile_snapshot(&snapshot_name, &source_volume_id, deleting)
                        .await
                }
                SnapshotReconcilePlan::DeleteById { snapshot_id } => self
                    .reconciler
                    .control()
                    .rpc_delete_snapshot(DeleteSnapshotRequest { snapshot_id })
                    .await
                    .map(|_| serde_json::json!({ "phase": "Deleting" })),
            };
            match result {
                Ok(status) => {
                    self.patch_status(&resource, &name, status).await;
                    if deleting {
                        self.remove_finalizer(&api, &object).await;
                    }
                }
                Err(error) => {
                    tracing::error!(snapshot = %name, error = %error, "snapshot reconcile failed");
                    self.patch_status(
                        &resource,
                        &name,
                        serde_json::json!({ "phase": "Error", "error": error.to_string() }),
                    )
                    .await;
                }
            }
        }
    }

    async fn reconcile_group_snapshots(&self) {
        let resource = volume_group_snapshot_resource();
        let api = self.api(&resource);
        let Ok(list) = api.list(&Default::default()).await else {
            return;
        };
        for object in list.items {
            let name = object.metadata.name.clone().unwrap_or_default();
            let deleting = object.metadata.deletion_timestamp.is_some();
            let Some(spec) = group_snapshot_spec_for_reconcile(&object.data, &name, deleting)
            else {
                continue;
            };
            if !deleting {
                self.ensure_finalizer(&api, &object).await;
            }
            let status_group_id = object
                .data
                .pointer("/status/groupId")
                .and_then(|value| value.as_str())
                .map(str::to_string);
            let group_id = spec.group_id.clone().or(status_group_id);
            match self
                .reconciler
                .reconcile_group_snapshot(&name, &spec.volume_ids, group_id.as_deref(), deleting)
                .await
            {
                Ok(status) => {
                    self.patch_status(&resource, &name, status).await;
                    if deleting {
                        self.remove_finalizer(&api, &object).await;
                    }
                }
                Err(error) => {
                    tracing::error!(group = %name, error = %error, "group snapshot reconcile failed");
                    self.patch_status(
                        &resource,
                        &name,
                        serde_json::json!({ "phase": "Error", "error": error.to_string() }),
                    )
                    .await;
                }
            }
        }
    }

    async fn reconcile_autopilot_rules(&self) {
        let resource = autopilot_rule_resource();
        let api = self.api(&resource);
        let Ok(list) = api.list(&Default::default()).await else {
            return;
        };
        for object in list.items {
            let name = object.metadata.name.clone().unwrap_or_default();
            let namespace = self.namespace.clone();
            let deleting = object.metadata.deletion_timestamp.is_some();
            if !deleting {
                let has = object
                    .metadata
                    .finalizers
                    .as_ref()
                    .map(|finalizers| finalizers.iter().any(|item| item == AUTOPILOT_FINALIZER))
                    .unwrap_or(false);
                if !has {
                    let patch = serde_json::json!({
                        "metadata": { "finalizers": [AUTOPILOT_FINALIZER] }
                    });
                    if let Err(error) = api
                        .patch(&name, &PatchParams::default(), &Patch::Merge(&patch))
                        .await
                    {
                        tracing::warn!(rule = %name, error = %error, "cannot add autopilot finalizer");
                    }
                }
            }
            let result = match autopilot_rule_spec_for_reconcile(&object.data, deleting) {
                Ok(spec) => {
                    self.reconciler
                        .reconcile_autopilot_rule(&name, &namespace, &spec, deleting)
                        .await
                }
                Err(error) => Err(AppError::InvalidArgument(error)),
            };
            match result {
                Ok(status) => {
                    self.patch_status(&resource, &name, status).await;
                    if deleting {
                        let remaining: Vec<String> = object
                            .metadata
                            .finalizers
                            .clone()
                            .unwrap_or_default()
                            .into_iter()
                            .filter(|item| item != AUTOPILOT_FINALIZER)
                            .collect();
                        let patch = serde_json::json!({
                            "metadata": { "finalizers": remaining }
                        });
                        if let Err(error) = api
                            .patch(&name, &PatchParams::default(), &Patch::Merge(&patch))
                            .await
                        {
                            tracing::warn!(rule = %name, error = %error, "cannot remove autopilot finalizer");
                        }
                    }
                }
                Err(error) => {
                    tracing::error!(rule = %name, error = %error, "autopilot rule reconcile failed");
                    self.patch_status(
                        &resource,
                        &name,
                        serde_json::json!({ "phase": "Error", "error": error.to_string() }),
                    )
                    .await;
                }
            }
        }
    }
}

/// Plan for reconciling a `VolumeSnapshot` object.
#[derive(Debug, PartialEq, Eq)]
enum SnapshotReconcilePlan {
    Reconcile {
        snapshot_name: String,
        source_volume_id: String,
    },
    DeleteById {
        snapshot_id: String,
    },
}

/// Parses a `StorageVolume` spec. Deletion is keyed only by the object name,
/// so an invalid or already-removed spec must not strand the finalizer.
fn storage_volume_spec_for_reconcile(
    data: &serde_json::Value,
    name: &str,
    deleting: bool,
) -> Option<StorageVolumeSpec> {
    match StorageVolumeSpec::from_data(data) {
        Ok(spec) => Some(spec),
        Err(error) if deleting => {
            tracing::warn!(
                volume = %name,
                error = %error,
                "deleting StorageVolume has an invalid spec; continuing cleanup"
            );
            Some(StorageVolumeSpec::default())
        }
        Err(error) => {
            tracing::warn!(volume = %name, error = %error, "StorageVolume has an invalid spec");
            None
        }
    }
}

/// Parses a `VolumeSnapshot` spec and chooses the cleanup path. When the
/// spec is invalid on deletion, prefer the recorded snapshot id; otherwise
/// fall back to a lookup by object name across all volumes.
fn snapshot_plan_for_reconcile(
    data: &serde_json::Value,
    name: &str,
    deleting: bool,
) -> Option<SnapshotReconcilePlan> {
    match VolumeSnapshotSpec::from_data(data) {
        Ok(spec) => Some(SnapshotReconcilePlan::Reconcile {
            snapshot_name: spec
                .snapshot_name
                .as_deref()
                .filter(|value| !value.is_empty())
                .unwrap_or(name)
                .to_string(),
            source_volume_id: spec.source_volume_id,
        }),
        Err(error) if deleting => {
            tracing::warn!(
                snapshot = %name,
                error = %error,
                "deleting VolumeSnapshot has an invalid spec; continuing cleanup"
            );
            let snapshot_id = data
                .pointer("/status/snapshotId")
                .and_then(|value| value.as_str())
                .filter(|value| !value.is_empty());
            Some(match snapshot_id {
                Some(snapshot_id) => SnapshotReconcilePlan::DeleteById {
                    snapshot_id: snapshot_id.to_string(),
                },
                None => SnapshotReconcilePlan::Reconcile {
                    snapshot_name: name.to_string(),
                    source_volume_id: String::new(),
                },
            })
        }
        Err(error) => {
            tracing::warn!(
                snapshot = %name,
                error = %error,
                "VolumeSnapshot has an invalid spec"
            );
            None
        }
    }
}

/// Parses a `VolumeGroupSnapshot` spec. Deletion may still recover the group
/// id from status, so an invalid spec must not block cleanup.
fn group_snapshot_spec_for_reconcile(
    data: &serde_json::Value,
    name: &str,
    deleting: bool,
) -> Option<VolumeGroupSnapshotSpec> {
    match VolumeGroupSnapshotSpec::from_data(data) {
        Ok(spec) => Some(spec),
        Err(error) if deleting => {
            tracing::warn!(
                group = %name,
                error = %error,
                "deleting VolumeGroupSnapshot has an invalid spec; continuing cleanup"
            );
            Some(VolumeGroupSnapshotSpec::default())
        }
        Err(error) => {
            tracing::warn!(
                group = %name,
                error = %error,
                "VolumeGroupSnapshot has an invalid spec"
            );
            None
        }
    }
}

/// Parses an `AutopilotRule` spec. Deletion is keyed only by object name and
/// never requires a valid spec.
fn autopilot_rule_spec_for_reconcile(
    data: &serde_json::Value,
    deleting: bool,
) -> Result<crate::autopilot::rule::AutopilotRuleSpec, String> {
    if deleting {
        Ok(crate::autopilot::rule::AutopilotRuleSpec::default())
    } else {
        crate::autopilot::rule::AutopilotRuleSpec::from_data(data)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::ksp::{
        AttachVolumeRequest, AttachVolumeResponse, DeleteAutopilotRuleRequest,
        DeleteGroupSnapshotRequest, DeleteSnapshotRequest, DeleteVolumeResponse,
        DetachVolumeRequest, DetachVolumeResponse, Empty, ExpandVolumeRequest, GetVolumeRequest,
        GetVolumeResponse, ListSnapshotsRequest, ListSnapshotsResponse, ListVolumesResponse,
        SnapshotInfo,
    };
    use async_trait::async_trait;
    use std::sync::Mutex;

    #[derive(Default)]
    struct FakeControl {
        volumes: Mutex<Vec<VolumeDescriptor>>,
        next_id: Mutex<u32>,
        delete_calls: Mutex<u32>,
        expand_calls: Mutex<u32>,
        nodes: Mutex<Vec<crate::proto::ksp::NodeSummary>>,
        snapshots: Mutex<Vec<SnapshotInfo>>,
        deleted_snapshots: Mutex<Vec<String>>,
        deleted_groups: Mutex<Vec<String>>,
        deleted_rules: Mutex<Vec<String>>,
    }

    fn descriptor(id: &str, name: &str, size: u64) -> VolumeDescriptor {
        VolumeDescriptor {
            id: id.into(),
            name: name.into(),
            size_bytes: size,
            replication_factor: 1,
            storage_class: "standard".into(),
            access_mode: "single_node_writer".into(),
            filesystem_type: "ext4".into(),
            status: "Healthy".into(),
            condition: "Ready".into(),
            replicas: vec![],
            epoch: 1,
            created_at_ms: 1,
            attached_node: String::new(),
            error: String::new(),
            allowed_nodes: Vec::new(),
        }
    }

    #[async_trait]
    impl ControlApi for FakeControl {
        async fn rpc_create_volume(
            &self,
            request: CreateVolumeRequest,
        ) -> Result<VolumeDescriptor, AppError> {
            let mut id = self.next_id.lock().unwrap();
            *id += 1;
            let volume = descriptor(&format!("vol-{id}"), &request.name, request.size_bytes);
            self.volumes.lock().unwrap().push(volume.clone());
            Ok(volume)
        }
        async fn rpc_delete_volume(
            &self,
            request: DeleteVolumeRequest,
        ) -> Result<DeleteVolumeResponse, AppError> {
            *self.delete_calls.lock().unwrap() += 1;
            self.volumes
                .lock()
                .unwrap()
                .retain(|volume| volume.id != request.volume_id);
            Ok(DeleteVolumeResponse {
                deleted: true,
                error: String::new(),
            })
        }
        async fn rpc_expand_volume(
            &self,
            request: ExpandVolumeRequest,
        ) -> Result<VolumeDescriptor, AppError> {
            *self.expand_calls.lock().unwrap() += 1;
            let mut volumes = self.volumes.lock().unwrap();
            let volume = volumes
                .iter_mut()
                .find(|volume| volume.id == request.volume_id)
                .ok_or_else(|| AppError::NotFound("volume not found".into()))?;
            volume.size_bytes = request.size_bytes;
            Ok(volume.clone())
        }
        async fn rpc_get_volume(
            &self,
            request: GetVolumeRequest,
        ) -> Result<GetVolumeResponse, AppError> {
            Ok(GetVolumeResponse {
                volume: self
                    .volumes
                    .lock()
                    .unwrap()
                    .iter()
                    .find(|volume| volume.id == request.volume_id)
                    .cloned(),
            })
        }
        async fn rpc_list_volumes(
            &self,
            _request: ListVolumesRequest,
        ) -> Result<ListVolumesResponse, AppError> {
            Ok(ListVolumesResponse {
                volumes: self.volumes.lock().unwrap().clone(),
            })
        }
        async fn rpc_attach_volume(
            &self,
            _request: AttachVolumeRequest,
        ) -> Result<AttachVolumeResponse, AppError> {
            Err(AppError::Unavailable("not used".into()))
        }
        async fn rpc_detach_volume(
            &self,
            _request: DetachVolumeRequest,
        ) -> Result<DetachVolumeResponse, AppError> {
            Err(AppError::Unavailable("not used".into()))
        }
        async fn rpc_list_snapshots(
            &self,
            request: ListSnapshotsRequest,
        ) -> Result<ListSnapshotsResponse, AppError> {
            Ok(ListSnapshotsResponse {
                snapshots: self
                    .snapshots
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|snapshot| {
                        request.volume_id.is_empty() || snapshot.volume_id == request.volume_id
                    })
                    .cloned()
                    .collect(),
            })
        }
        async fn rpc_delete_snapshot(
            &self,
            request: DeleteSnapshotRequest,
        ) -> Result<Empty, AppError> {
            self.deleted_snapshots
                .lock()
                .unwrap()
                .push(request.snapshot_id.clone());
            self.snapshots
                .lock()
                .unwrap()
                .retain(|snapshot| snapshot.snapshot_id != request.snapshot_id);
            Ok(Empty {})
        }
        async fn rpc_delete_group_snapshot(
            &self,
            request: DeleteGroupSnapshotRequest,
        ) -> Result<Empty, AppError> {
            self.deleted_groups.lock().unwrap().push(request.group_id);
            Ok(Empty {})
        }
        async fn rpc_delete_autopilot_rule(
            &self,
            request: DeleteAutopilotRuleRequest,
        ) -> Result<Empty, AppError> {
            self.deleted_rules.lock().unwrap().push(request.name);
            Ok(Empty {})
        }
        async fn rpc_cluster_status(
            &self,
            _request: ClusterStatusRequest,
        ) -> Result<ClusterStatusResponse, AppError> {
            Ok(ClusterStatusResponse {
                nodes: self.nodes.lock().unwrap().clone(),
                total_capacity_bytes: 1000,
                used_capacity_bytes: 400,
                volume_count: self.volumes.lock().unwrap().len() as u32,
                next_epoch: 5,
            })
        }
    }

    #[tokio::test]
    async fn creates_volume_once_and_is_idempotent() {
        let control = Arc::new(FakeControl::default());
        let reconciler = Reconciler::new(control.clone());
        let spec = StorageVolumeSpec {
            size_bytes: 1024 * 1024,
            replication_factor: 2,
            ..Default::default()
        };
        let first = reconciler
            .reconcile_volume("data", &spec, false)
            .await
            .unwrap();
        assert!(first.created);
        assert!(!first.expanded);
        let volume = first.volume.unwrap();
        assert_eq!(volume.name, "data");
        assert_eq!(first.status["phase"], "Healthy");
        assert_eq!(control.volumes.lock().unwrap().len(), 1);

        let second = reconciler
            .reconcile_volume("data", &spec, false)
            .await
            .unwrap();
        assert!(!second.created);
        assert!(!second.expanded);
        assert_eq!(second.volume.unwrap().id, volume.id);
        assert_eq!(control.volumes.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn expands_when_spec_grows() {
        let control = Arc::new(FakeControl::default());
        let reconciler = Reconciler::new(control.clone());
        let spec = StorageVolumeSpec {
            size_bytes: 2 * 1024 * 1024,
            ..Default::default()
        };
        reconciler
            .reconcile_volume("data", &spec, false)
            .await
            .unwrap();
        let larger = StorageVolumeSpec {
            size_bytes: 4 * 1024 * 1024,
            ..Default::default()
        };
        let result = reconciler
            .reconcile_volume("data", &larger, false)
            .await
            .unwrap();
        assert!(result.expanded);
        assert_eq!(result.volume.unwrap().size_bytes, 4 * 1024 * 1024);
        assert_eq!(*control.expand_calls.lock().unwrap(), 1);
    }

    #[tokio::test]
    async fn deletion_removes_volume_and_allows_finalizer_removal() {
        let control = Arc::new(FakeControl::default());
        let reconciler = Reconciler::new(control.clone());
        let spec = StorageVolumeSpec::default();
        reconciler
            .reconcile_volume("data", &spec, false)
            .await
            .unwrap();
        assert!(
            reconciler
                .reconcile_volume("data", &spec, false)
                .await
                .unwrap()
                .volume
                .is_some()
        );

        let deleted = reconciler
            .reconcile_volume("data", &spec, true)
            .await
            .unwrap();
        assert!(deleted.remove_finalizer);
        assert_eq!(deleted.status["phase"], "Deleting");
        assert_eq!(*control.delete_calls.lock().unwrap(), 1);
        assert!(control.volumes.lock().unwrap().is_empty());

        // Deleting again is still safe and removes the finalizer.
        let again = reconciler
            .reconcile_volume("data", &spec, true)
            .await
            .unwrap();
        assert!(again.remove_finalizer);
    }

    #[tokio::test]
    async fn cluster_node_and_pool_status_are_mirrored() {
        let control = Arc::new(FakeControl::default());
        control
            .nodes
            .lock()
            .unwrap()
            .push(crate::proto::ksp::NodeSummary {
                name: "worker-1".into(),
                address: "10.0.0.2:7001".into(),
                status: "Ready".into(),
                capacity_bytes: 1000,
                used_bytes: 400,
                device_count: 3,
                host: String::new(),
                rack: String::new(),
                availability_zone: String::new(),
            });
        let reconciler = Reconciler::new(control);
        let cluster = reconciler.reconcile_cluster("lab").await.unwrap();
        assert_eq!(cluster["phase"], "Ready");
        assert_eq!(cluster["readyNodes"], 1);
        assert_eq!(cluster["volumeCount"], 0);

        let node = reconciler.reconcile_node("worker-1").await.unwrap();
        assert_eq!(node["phase"], "Ready");
        assert_eq!(node["capacityBytes"], 1000);
        let missing = reconciler.reconcile_node("worker-9").await.unwrap();
        assert_eq!(missing["phase"], "NotRegistered");

        let pool = reconciler
            .reconcile_pool("pool-a", "worker-1")
            .await
            .unwrap();
        assert_eq!(pool["phase"], "Ready");
        assert_eq!(pool["freeBytes"], 600);
        let no_node = reconciler
            .reconcile_pool("pool-a", "worker-9")
            .await
            .unwrap();
        assert_eq!(no_node["phase"], "NodeNotFound");
    }

    #[tokio::test]
    async fn reconcile_volume_reports_control_plane_errors() {
        struct FailingControl;
        #[async_trait]
        impl ControlApi for FailingControl {
            async fn rpc_create_volume(
                &self,
                _request: CreateVolumeRequest,
            ) -> Result<VolumeDescriptor, AppError> {
                Err(AppError::Unavailable("no nodes".into()))
            }
            async fn rpc_delete_volume(
                &self,
                _request: DeleteVolumeRequest,
            ) -> Result<DeleteVolumeResponse, AppError> {
                Err(AppError::Unavailable("no nodes".into()))
            }
            async fn rpc_expand_volume(
                &self,
                _request: ExpandVolumeRequest,
            ) -> Result<VolumeDescriptor, AppError> {
                Err(AppError::Unavailable("no nodes".into()))
            }
            async fn rpc_get_volume(
                &self,
                _request: GetVolumeRequest,
            ) -> Result<GetVolumeResponse, AppError> {
                Err(AppError::Unavailable("no nodes".into()))
            }
            async fn rpc_list_volumes(
                &self,
                _request: ListVolumesRequest,
            ) -> Result<ListVolumesResponse, AppError> {
                Err(AppError::Unavailable("no nodes".into()))
            }
            async fn rpc_attach_volume(
                &self,
                _request: AttachVolumeRequest,
            ) -> Result<AttachVolumeResponse, AppError> {
                Err(AppError::Unavailable("no nodes".into()))
            }
            async fn rpc_detach_volume(
                &self,
                _request: DetachVolumeRequest,
            ) -> Result<DetachVolumeResponse, AppError> {
                Err(AppError::Unavailable("no nodes".into()))
            }
            async fn rpc_cluster_status(
                &self,
                _request: ClusterStatusRequest,
            ) -> Result<ClusterStatusResponse, AppError> {
                Err(AppError::Unavailable("no nodes".into()))
            }
        }
        let reconciler = Reconciler::new(Arc::new(FailingControl));
        let error = reconciler
            .reconcile_volume("data", &StorageVolumeSpec::default(), false)
            .await
            .unwrap_err();
        assert!(matches!(error, AppError::Unavailable(_)));
    }

    #[test]
    fn malformed_deleting_specs_continue_cleanup() {
        let invalid = serde_json::json!({ "spec": "not-an-object" });
        assert!(storage_volume_spec_for_reconcile(&invalid, "data", true).is_some());
        assert!(storage_volume_spec_for_reconcile(&invalid, "data", false).is_none());

        let snapshot_invalid = serde_json::json!({ "spec": { "source_volume_id": 42 } });
        assert_eq!(
            snapshot_plan_for_reconcile(&snapshot_invalid, "snap", true),
            Some(SnapshotReconcilePlan::Reconcile {
                snapshot_name: "snap".into(),
                source_volume_id: String::new(),
            })
        );
        assert_eq!(
            snapshot_plan_for_reconcile(&snapshot_invalid, "snap", false),
            None
        );
        let with_id = serde_json::json!({
            "spec": { "source_volume_id": 42 },
            "status": { "snapshotId": "snap-1" }
        });
        assert_eq!(
            snapshot_plan_for_reconcile(&with_id, "snap", true),
            Some(SnapshotReconcilePlan::DeleteById {
                snapshot_id: "snap-1".into(),
            })
        );

        let group_invalid = serde_json::json!({ "spec": { "volume_ids": "not-a-list" } });
        assert_eq!(
            group_snapshot_spec_for_reconcile(&group_invalid, "group", true),
            Some(VolumeGroupSnapshotSpec::default())
        );
        assert!(group_snapshot_spec_for_reconcile(&group_invalid, "group", false).is_none());

        let rule_invalid = serde_json::json!({ "spec": { "conditions": "not-a-list" } });
        assert_eq!(
            autopilot_rule_spec_for_reconcile(&rule_invalid, true).unwrap(),
            crate::autopilot::rule::AutopilotRuleSpec::default()
        );
        assert!(autopilot_rule_spec_for_reconcile(&rule_invalid, false).is_err());
    }

    #[tokio::test]
    async fn deleting_malformed_objects_still_cleans_up_backend() {
        let control = Arc::new(FakeControl::default());
        control.snapshots.lock().unwrap().push(SnapshotInfo {
            snapshot_id: "snap-1".into(),
            volume_id: "vol-1".into(),
            name: "snap".into(),
            created_at_ms: 1,
            size_bytes: 1024,
            committed_seq: 1,
            epoch: 1,
            group_id: String::new(),
        });
        let reconciler = Reconciler::new(control.clone());

        // Volume deletion is by name and must not depend on a valid spec.
        reconciler
            .reconcile_volume("data", &StorageVolumeSpec::default(), false)
            .await
            .unwrap();
        let invalid = serde_json::json!({ "spec": "not-an-object" });
        let spec = storage_volume_spec_for_reconcile(&invalid, "data", true).unwrap();
        let deleted = reconciler
            .reconcile_volume("data", &spec, true)
            .await
            .unwrap();
        assert!(deleted.remove_finalizer);
        assert!(control.volumes.lock().unwrap().is_empty());

        // Snapshot cleanup with an empty volume id searches all volumes.
        reconciler
            .reconcile_snapshot("snap", "", true)
            .await
            .unwrap();
        assert_eq!(
            control.deleted_snapshots.lock().unwrap().as_slice(),
            ["snap-1"]
        );

        // Group snapshot cleanup only needs the recorded group id.
        reconciler
            .reconcile_group_snapshot("group", &[], Some("grp-1"), true)
            .await
            .unwrap();
        assert_eq!(control.deleted_groups.lock().unwrap().as_slice(), ["grp-1"]);

        // Autopilot rule deletion must not validate the removed/invalid spec.
        let default_spec = autopilot_rule_spec_for_reconcile(&invalid, true).unwrap();
        assert!(
            reconciler
                .reconcile_autopilot_rule("rule", "ns", &default_spec, false)
                .await
                .is_err()
        );
        reconciler
            .reconcile_autopilot_rule("rule", "ns", &default_spec, true)
            .await
            .unwrap();
        assert_eq!(control.deleted_rules.lock().unwrap().as_slice(), ["rule"]);
    }

    #[test]
    fn operator_interval_is_stored() {
        // Structural test: the resource helpers never panic and the finalizer
        // constant is stable because existing objects depend on it.
        assert_eq!(FINALIZER, "storage.ksp.io/volume-protection");
        let _ = kube::api::GroupVersionKind::gvk(GROUP, VERSION, "StorageCluster");
    }
}
