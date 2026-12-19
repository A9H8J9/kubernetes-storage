# Roadmap

Status values: Done, Partial, Planned.

## Phase 0: Audit and baseline
- Done. Existing code audited, duplicate brittle storage modules replaced by
  injectable sysfs discovery, baseline tests kept passing.

## Phase 1: Core domain and configuration
- Done. Domain types, ids, errors, health, config with environment overrides.

## Phase 2: Read-only device discovery
- Done. Sysfs discovery with injectable root and fixtures, mount resolver,
  inventory, stable ids, eligibility reasons. No device writes.

## Phase 3: Node agent
- Done. gRPC NodeAgent service, authorizer, policy gating for mount
  operations, audit events, inventory, replica lifecycle and block I/O.

## Phase 4: Control plane
- Done. Node registry, heartbeat timeout, placement, volume lifecycle,
  persistence with checksum and atomic rename, reconcile/rebuild.

## Phase 5: Local storage engine
- Done. Sparse images, thin extents, CRC sidecars, snapshot and journal
  metadata, crash recovery, scrub, content checksum, compaction.

## Phase 6: Replication
- Done for control-plane data path. Fencing epochs, quorum writes, parallel
  writes, sync with checksum, expand quorum, rebuild.
- Done for pod I/O (Phase 2, Steps 2.1-2.5): `KSP_DATA_PATH=nbd` is now the
  default and routes block I/O through the replication coordinator with
  per-write sequence numbers, committed-sequence quorum reads, per-volume
  leases with TTL and fencing tokens, CSI attachment lease validation,
  failure-domain placement and end-to-end failure recovery tests. The explicit
  `KSP_DATA_PATH=loop` compatibility mode remains available for local-device
  I/O and is not replicated.
- Remaining: privileged kernel NBD validation and Kind CSI validation.

## Phase 7: CSI driver
- Partial. Identity, Controller (create/delete/publish/unpublish/expand/list/
  capacity/validate/snapshot cloning) and Node (stage/unstage/publish/unpublish/
  stats/expand/capabilities/info) implemented. Snapshot RPCs (`CreateSnapshot`,
  `DeleteSnapshot`, `ListSnapshots`) are implemented and opt-in when snapshots
  are enabled. Modify volume and raw block remain unimplemented and return errors.

## Phase 8: Kubernetes operator
- Partial. Seven CRDs (`StorageCluster`, `StorageNode`, `StoragePool`,
  `StorageVolume`, `VolumeSnapshot`, `VolumeGroupSnapshot`, `AutopilotRule`),
  dynamic kube client, volume create/expand/delete mirror, snapshot/group
  snapshot and autopilot rule reconciliation with finalizers, status mirror
  and optional owner references. A PVC-clone helper exists but PVCs are not
  watched. Planned: watch-based controller, events, automatic PVC cloning,
  CSI sidecars.

## Phase 9: Observability and security
- Done. Prometheus metrics, health endpoints, structured logs, audit events,
  token auth, path and operation authorization, safe command execution.

## Phase 10: Validation
- Done for unit and integration tests, failure and crash tests, CLI checks.
- Done: Kind validation of CRDs, operator reconciliation, replica creation and
  deletion with `scripts/kind-validate.sh`.
- Planned: Kind validation of CSI container pods, sidecars and pod mounts.

## Phase 11: Documentation and deployment
- Done. Architecture, roadmap, implementation status, decisions, manifests
  in `deploy/`.

## Phase 12: Data services (Phase 3)
- Done (opt-in where required). Metadata-only CoW snapshots with reference
  counts and periodic scrub diagnostics, two-phase replicated snapshots and
  group snapshots, lazy writable clones, increase-only serialized online
  resize with replication rollback, CSI snapshot/clone/expand RPCs, operator
  snapshot/group CRDs and reconciliation, 95 new tests (367 total).
- Remaining: NBD online expansion, Kind/privileged validation of CSI snapshot,
  clone and resize paths, automatic PVC clone provisioning in the operator.

## Phase 14: LVM storage layer
- Done. Default local storage layer is LVM: volume group + thin pool, thin
  volumes, thin snapshots and clones, `lvextend`/`lvreduce` (with deactivate/
  reactivate on shrink), `lvremove`, stats via `lvs`. Pool open reconciles
  metadata against `lvs`, fails loudly on missing/undersized expected LVs and
  removes unreferenced managed-prefix LVs left by crashes. The agent
  provisions LVs, the CSI node plugin stages `/dev/<vg>/<lv>` with
  `KSP_DATA_PATH=loop` or a replicated NBD export by default, and the control
  plane distributes replicas across hosts with quorum replication, leases,
  fencing, snapshots, clones, group snapshots, online resize and rebuild. The
  CSI controller Deployment runs `--controller-only` without opening a local
  pool or devices. There is no runtime non-LVM backend or `storage_backend`
  setting; the sparse-file engine remains only as an internal test simulator
  (`FileLvmOps` / `PoolEngine::create`).
- Remaining: validation on real Linux hosts with `lvm2` and root, privileged
  CSI deployment in Kind, and kernel NBD data-path validation. No runtime
  non-LVM fallback exists; tests use `FileLvmOps` and `PoolEngine::create`.

## Phase 13: Autopilot and enhanced observability (Phase 4)
- Done, opt-in through `KSP_ENABLE_AUTOPILOT` (default false). `AutopilotRule`
  CRD (`autopilot.ksp.io/v1`) with selector, metric conditions, cooldown,
  dry-run/approval flags and `expandVolume`, `addReplica`, `expandPool`,
  `alert` actions; engine with safety/global/rule limits, retries/backoff,
  repeated-failure alert metrics and bounded audit history; operator
  reconciliation/finalizer/status mirror; control-plane `MetricStore` and
  node/volume/pool/replica/autopilot metrics; gRPC rules/history/execute/
  metrics/status RPCs; `ksp status`, `ksp metrics`, `ksp autopilot` CLI with
  JSON/table output; HTTP `/status`, `/audit` and enhanced `/metrics`;
  50 new tests (417 total). See `docs/PHASE4_IMPLEMENTATION.md`.
- Remaining: persistent rule/cooldown/history/metric state, leader election,
  real physical pool expansion, watch-based operator reconciliation, approval
  webhook/UI and Kind validation of autopilot/HTTP paths.

## Next steps
1. Validate the default NBD data path on a disposable privileged host (kernel
   `nbd` module, `/dev/nbdN`, mount/I/O) and in Kind, and keep the explicit
   `KSP_DATA_PATH=loop` compatibility path covered by tests.
2. Add online expansion for NBD-exported volumes and validate snapshot,
   clone, resize and autopilot CSI flows in Kind with privileged pods/sidecars.
3. Add HA metadata (consensus) or document single-controller constraint with
   clear operational guardrails; persist autopilot rules/history/metrics and
   avoid duplicate rule evaluation across controllers.
4. Add operator PVC watching/automatic clone provisioning, watch-based
   reconciliation and consider push invalidation for the NBD route cache.
5. Add an approval workflow (webhook/UI) and real pool device expansion for
   autopilot actions.
