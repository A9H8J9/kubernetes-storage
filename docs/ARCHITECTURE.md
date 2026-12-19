# Architecture

`kubernetes-storage` is a Kubernetes distributed storage platform written in
Rust. It has a single crate with a library (`src/lib.rs`) and one binary
(`ksp`) with subcommands for each component.

## Components

```
+---------------------+        gRPC (ksp.v1)        +----------------------+
| ksp-controller      |<-------------------------->| ksp-agent (per node) |
| - node registry     |                            | - local pool engine  |
| - placement         |                            | - inventory          |
| - replication       |                            | - block I/O          |
| - state file        |                            | - mount/LVM policy   |
+----------+----------+                            +----------------------+
           ^
           | gRPC (ksp.v1) + CSI over Unix socket
+----------+----------+        +---------------------------+
| ksp-csi             |        | ksp-operator              |
| - Identity          |        | - StorageVolume mirror    |
| - Controller        |        | - finalizers / owner refs |
| - Node (NBD/LVM/loop) |     | - status mirror           |
+---------------------+        +---------------------------+
```

- **Agent** (`src/agent`): runs on each storage node. Serves `ksp.v1.NodeAgent`
  and owns one local pool. All privileged operations go through `Authorizer`.
- **LVM storage layer** (`src/storage/lvm.rs`): production storage backend.
  A pool is an LVM volume group and thin pool. Volumes are thin logical
  volumes (`<prefix>-v-<id>`), snapshots and writable clones are thin
  snapshots (`<prefix>-s-<id>`), expansion is `lvextend`/`lvreduce` and delete
  is `lvremove`. Commands run directly with fixed arguments (no shell). Block
  I/O uses `pread`/`pwrite` with fsync on `/dev/<vg>/<lv>`. `FileLvmOps`
  implements the same contract with files for tests. On pool open, expected
  volume/snapshot LVs are verified and unreferenced managed-prefix LVs left by
  a crash are removed.
- **Engine** (`src/engine`): pool engine over the LVM storage layer. Volumes,
  snapshots, clones, resize, stats and block I/O go to the LVM manager while
  fencing epochs, leases, sequence numbers and snapshot records stay in the
  crash-safe metadata snapshot + journal (`meta.snap`, `meta.log`), and
  `lvm.json` stores the LVM geometry. The legacy sparse-image engine remains
  only as an internal test helper (`PoolEngine::create` plus `FileLvmOps`);
  the `ksp` binary creates and opens LVM pools only.
- **Control plane** (`src/controlplane`): registers nodes, schedules replicas,
  creates/expands/deletes volumes, fences replicas, and rebuilds lost replicas.
  It also coordinates replicated snapshots, clones, online resize and group
  snapshots. State is stored in a checksummed file with atomic rename. Optional
  autopilot and a `MetricStore` collect cluster/node/volume/pool metrics and
  execute autopilot actions through explicit `add_replica` and `expand_pool`
  entry points (`docs/PHASE4_IMPLEMENTATION.md`).
- **Replication** (`src/replication`): controller-mediated single-writer
  replication with fencing epochs, per-volume leases and per-write sequence
  numbers. Quorum is `replication_factor / 2 + 1`. Versioned writes carry
  `(epoch, seq, request_id, lease_id, fencing_token)`; replicas apply writes
  in order, make duplicate `(seq, request_id)` idempotent, and reject gaps,
  stale epochs and invalid lease tokens. Quorum reads filter by epoch and
  committed `applied_seq`, group identical data and require majority
  agreement. Rebuild copies 1 MiB chunks, verifies a content checksum, refuses
  active leases, computes the committed sequence by quorum, fences healthy
  replicas and aborts if the fence quorum fails.
- **CSI** (`src/csi`): implements CSI v1.9 Identity, Controller and Node
  services. The controller supports snapshot lifecycle and snapshot-sourced
  clone creation when snapshots are enabled, plus online volume expansion. By
  default (`KSP_DATA_PATH=nbd`) the node service exports the replicated volume
  as `/dev/nbdN`, formats only a blank device, mounts and bind-mounts it into a
  pod target, reports usage, and grows the filesystem after `lvextend`. With
  `KSP_DATA_PATH=loop` it stages the local LVM logical volume device
  (`/dev/<vg>/<lv>`) directly and formats only a blank device.
  `--controller-only` serves only Identity/Controller without opening a pool
  or node device.
- **Operator** (`src/operator`): reconciles seven CRDs (`StorageCluster`,
  `StorageNode`, `StoragePool`, `StorageVolume`, `VolumeSnapshot`,
  `VolumeGroupSnapshot`, `AutopilotRule`), mirrors control plane status into
  them, and uses finalizers and optional owner references. It polls the API
  server every 5 seconds. `AutopilotRule` objects are parsed/validated, applied
  to the control plane, status-mirrored, and removed through
  `DeleteAutopilotRule` after finalizer cleanup.
- **Autopilot** (`src/autopilot`): opt-in rule engine with CRD rules,
  selectors, metric conditions, action plans (`expandVolume`, `addReplica`,
  `expandPool`, `alert`), per-rule/resource/action cooldown, dry-run, approval
  mode, size/replication limits, retries with exponential backoff, repeated-
  failure alert metrics and a bounded audit history. Rules evaluate against
  control-plane snapshots on a configurable interval (default 30 s).
- **Observability** (`src/observability`): hand-written Prometheus text
  registry exposed with axum on `/metrics`, `/healthz`, `/readyz`, plus
  provider-backed `/status` (cluster/autopilot JSON summary) and `/audit`
  (recent autopilot actions), structured logs and audit events on target
  `audit`. Enhanced `/metrics` includes node, volume, pool, replica and
  autopilot families.
- **CLI** (`src/cli`): `ksp status`, `ksp metrics`, and `ksp autopilot`
  (`rules`, `history`, `execute`) render JSON or tables and talk to the
  control plane over the existing gRPC API using `clap`, `colored` and
  `tabled`.

## LVM storage layer

The local storage layer is always LVM; there is no runtime non-LVM backend or
`storage_backend` switch. Configuration is read from `AppConfig` (`KSP_LVM_VG`,
`KSP_LVM_THIN_POOL`, `KSP_LVM_LV_PREFIX`, `KSP_LVM_DEVICES`,
`KSP_LVM_THIN_POOL_SIZE_BYTES`). `PoolEngine::open_lvm` rejects a pool
directory without `lvm.json`.

- **Pool setup:** on first start the agent verifies the configured volume group
  with `vgs`. If it does not exist and `lvm_devices` are set, it runs
  `pvcreate` on each `/dev` device and `vgcreate`. If the thin pool LV is
  missing it runs `lvcreate --type thin-pool --name <pool> --extents 100%FREE
  <vg>` (or `--size <bytes>b` when configured). The geometry is recorded in
  `<pool>/lvm.json`.
- **Volume:** `lvcreate --type thin --virtualsize <bytes>b --thinpool <pool>
  --name <prefix>-v-<id> <vg>`, device `/dev/<vg>/<prefix>-v-<id>`.
- **Snapshot / clone:** `lvcreate --snapshot --setactivationskip n --name
  <prefix>-s-<id> <vg>/<prefix>-v-<id>` and `lvcreate --snapshot
  --setactivationskip n --name <prefix>-v-<clone> <vg>/<prefix>-s-<id>`. Thin
  snapshots are writable and reference shared thin-pool blocks, so deleting
  the origin or snapshot does not affect clones.
- **Resize / delete:** `lvextend --size <bytes>b`; shrink deactivates with
  `lvchange --activate n`, runs `lvreduce --force --size <bytes>b` and
  reactivates; delete is `lvremove --force`.
- **Recovery:** on pool open, `lvs` verifies every expected volume and snapshot
  LV (missing or undersized LVs fail startup loudly). Unreferenced LVs with the
  pool's managed `<prefix>-v-` / `<prefix>-s-` prefix are removed as crash
  leftovers after verification.
- **Stats:** `lvs --noheadings --nosuffix --units b -o lv_size,data_percent`
  on the thin pool provides capacity and used bytes.
- **Authorization:** the agent only accepts `/dev/<vg>/<lv>` targets in the
  configured VG; raw disks and other devices are rejected. The CSI node plugin
  also validates device paths before mounting or growing a filesystem.

## Storage engine on-disk format

A pool directory contains:

- `pool.json`: pool id, node name, capacity, extent size.
- `lvm.json`: LVM volume group, thin pool, LV prefix, optional devices and
  thin-pool size.
- `meta.snap`: snapshot with magic `KSPS`, format version, CRC32.
- `meta.log`: append journal with magic `KJRN` and CRC32-framed JSON records.

Volume bytes live in LVM thin logical volumes (`/dev/<vg>/<prefix>-v-<id>`),
never in KSP metadata files. Metadata records are appended to `meta.log` with
CRC framing and fsynced before acknowledging state changes. On open, the
engine replays valid journal records after the snapshot, truncates a torn
tail, and `reconcile_lvm` verifies expected LVM volumes and snapshots against
`lvs` before accepting traffic.

The legacy sparse-image engine remains only as a test helper. It stores
`volumes/<volume_id>.img` plus a `.crc` sidecar (one 32-bit CRC per 4096-byte
block), uses the same metadata journal, and performs copy-on-write snapshots
and reference-count scrub in tests. It is not selected by the `ksp` binary or
by configuration.

## Replication model

- One active control plane is assumed (no distributed consensus for metadata).
- Each volume has an epoch that increases on membership changes, delete,
  expand, lease acquisition, lease release and rebuild. Agents reject writes,
  reads and deletes with a stale epoch.
- A per-volume lease grants one node the right to write for a bounded TTL
  (default 10 s, renewed every 3 s). The lease carries a fencing token. Only
  the lease holder can write; after lease expiry or loss the NBD backend
  returns EIO. Acquiring a lease advances the epoch and installs the lease on
  a quorum of replicas.
- Writes require successful writes to quorum replicas among healthy targets.
- Expands require quorum success.
- `reconcile()` marks nodes offline after the heartbeat timeout, marks their
  replicas offline, then creates new replicas on eligible nodes and syncs from
  a healthy replica. The new replica checksum must match the source. Rebuild
  refuses active leases, computes the committed sequence by quorum, fences
  healthy replicas at a new epoch, aborts if the fence quorum fails, and
  sources only from fence-acked replicas that held the committed sequence.
- Replica placement puts each replica on a different node, spreads replicas
  across distinct hosts, racks and availability zones when enough distinct
  domains exist, and prefers nodes with more free capacity. Empty domain
  fields fall back to the node id.

## CSI flow

1. Controller `CreateVolume` calls the control plane and is idempotent by
   volume name. With a snapshot content source it creates a writable clone
   (clones require snapshots enabled). Block volumes are rejected and
   modify-volume returns `UNIMPLEMENTED`.
2. Controller `ControllerPublishVolume` attaches to a node that has a healthy
   local replica.
3. Node `NodeStageVolume` authorizes the mount operation. With the default
   `KSP_DATA_PATH=nbd`, the node plugin validates that this node holds an
   unexpired attachment lease for the volume, exports a replicated NBD device,
   attaches `/dev/nbdN`, formats only a blank device and mounts it. Missing,
   expired or other-owner leases are rejected before export. With
   `KSP_DATA_PATH=loop`, the node plugin stages the validated local LVM LV
   device `/dev/<vg>/<prefix>-v-<id>` (formatting only when blank); it is not
   replicated for pod I/O.
4. Node `NodePublishVolume` bind-mounts the staged directory to the target.
   A volume can be published to only one pod target at a time on a node.
5. Node `NodeExpandVolume` runs `resize2fs` or `xfs_growfs` with fixed
   arguments after the control plane has extended the replica LV with
   `lvextend`. Online expansion of an NBD-exported volume is rejected in
   Step 2.1; it also grows the filesystem after control-plane/CSI expansion.
6. Snapshot `CreateSnapshot`, `DeleteSnapshot` and `ListSnapshots` RPCs are
   handled by the controller when snapshots are enabled, otherwise they return
   `UNIMPLEMENTED`. `ControllerGetCapabilities` advertises snapshot RPCs only
   when the control plane reports snapshots available.

**Data path selection:** `KSP_DATA_PATH=nbd` is the default. It selects the
replicated NBD exporter described in `docs/PHASE2_IMPLEMENTATION.md`: the NBD
server resolves volume routes from the control plane (cached), sends writes
through the replication coordinator, and uses a quorum timeout with EIO on
failure. `KSP_DATA_PATH=loop` explicitly selects the local LVM device path,
which is not replicated and is intended for development hosts without kernel
NBD support. The control plane is not in the per-I/O path for the loop
compatibility path.

Phase 2 NBD path: writes use per-write sequence numbers and leases, reads use
committed-sequence quorum reads, and CSI stage validates the attachment lease.
Known limits: real kernel device mounting has not been validated, the route
cache has no push invalidation, and lease expiry uses wall-clock time on the
control plane.

## Data services (Phase 3)

Snapshot, clone and group snapshot features are opt-in through
`enable_snapshots` (`KSP_ENABLE_SNAPSHOTS`, default `false`); online resize is
always available. See `docs/PHASE3_IMPLEMENTATION.md` for details.

- **Snapshots** are metadata-only at creation: the engine records the volume
  extent map and sparse files, then copies each shared 4 MiB extent on the
  first write to it (copy-on-write). Reference counts are rebuilt from the
  authoritative extent maps on replay/reopen; `scrub_pool_refcounts` (periodic
  when snapshots are enabled) reports mismatches and increments
  `ksp_refcount_anomalies_total` without mutating data. Replicated creation
  obtains a quorum committed sequence, prepares all replica targets, then
  commits; failures attempt cleanup. Control-plane metadata is persisted only
  after commit.
- **Clones** copy a committed snapshot's extent map and materialize extents
  lazily on read/write. Deleting the source snapshot first materializes every
  clone extent. Clones are independent writable volumes and can be expanded
  through CSI `CreateVolume` capacity ranges.
- **Online resize** is increase-only and 4096-byte aligned in the engine
  (1 MiB multiples at the control-plane/CSI boundary). A shared `RwLock`
  serializes expansion against writes; the control plane expands available
  replicas and rolls back already-grown replicas if one fails. Expansion is
  allowed while a lease is active. NBD-exported devices are not yet expanded
  online.
- **Group snapshots** prepare all member volumes at a shared committed
  sequence, then commit all; any prepare/commit failure aborts and deletes
  prepared snapshots. The shared sequence is the maximum per-volume quorum
  committed sequence, not a cross-volume distributed transaction.

## Autopilot and enhanced observability (Phase 4)

Autopilot is opt-in through `enable_autopilot` (`KSP_ENABLE_AUTOPILOT`,
default `false`); while disabled, rule CRUD remains available but rule
evaluation and manual execution return `FailedPrecondition`. Defaults are
30 s evaluation, 1 TiB max volume expansion, 16 TiB max pool capacity,
replication factor at most the platform maximum (5), 32 actions per cycle,
3 retry attempts with 100 ms exponential backoff and a failure-alert
threshold of 3. `AutopilotRule` (`autopilot.ksp.io/v1`) supports selectors
(`*`, `volume:<id|name>`, `pool:<node>`, `node:<node>`), ANDed conditions on
`volume_used_percent`, `volume_used_bytes`, `volume_capacity_bytes`,
`pool_used_percent`, `pool_available_bytes`, `replica_health` and
`replication_factor`, and the four actions above. Rule/action safety checks
are applied before execution; approval-required actions record
`PendingApproval` and can be executed later with the action id and an
explicit `approved` flag. Each action is written to the bounded in-memory
audit history and exposed via gRPC, `ksp autopilot`, `/audit` and `/status`.

The control-plane `MetricStore` keeps latest samples per metric/resource/
node, fills volume/pool/node snapshots from durable state, merges agent
`GetNodeMetrics` samples, and syncs Prometheus gauges. `ksp metrics` queries
metrics or node metrics via gRPC. HTTP `/status` and `/audit` require a
provider (the controller implements one); without a provider they return
`503`, and provider failures return `500`. `/metrics` remains available and
includes `ksp_node_*`, `ksp_volume_*`, `ksp_pool_*`, `ksp_replica_*` and
`ksp_autopilot_*` families. See `docs/PHASE4_IMPLEMENTATION.md` for details
and test coverage.

## Security and safety

- Discovery is read-only and never changes devices.
- The agent limits targets to its pool root or validated `/dev/<vg>/<lv>`
  logical volume devices in the configured LVM VG; raw disks and partitions
  are rejected.
- Mount operations require `enable_loop_mounts` (`KSP_ENABLE_LOOP_MOUNTS=true`).
- Unknown non-zero volume data on an LVM device or exported device is never
  formatted.
- Commands use fixed arguments, never a shell.
- Optional shared token in gRPC metadata (`x-ksp-token`), configured with
  `KSP_AUTH_TOKEN`, protects agent and control plane calls.
- Secrets are not logged; audit events record operation, resource and result.

## Known limitations

- Single active control plane; no HA metadata consensus.
- The default `KSP_DATA_PATH=nbd` path routes pod I/O through the replication
  coordinator with leases, sequence numbers and committed-sequence quorum
  reads, but has not passed privileged kernel or Kind validation. The explicit
  `KSP_DATA_PATH=loop` compatibility path writes directly to the local LV and
  is not replicated.
- Lease expiry uses wall-clock time on the control plane; clock skew between
  nodes is not compensated.
- Degraded singleton rebuilds (fewer healthy replicas than quorum) still copy
  from the sole healthy source to preserve availability.
- No raw block volume support and no `ControllerModifyVolume` implementation.
- Snapshot, clone and group snapshot features are opt-in (`enable_snapshots`
  defaults to false) and return `UNIMPLEMENTED` or `FailedPrecondition` when
  disabled. Group snapshots share the maximum per-volume committed sequence
  rather than a cross-volume transaction. Snapshots retained after source
  volume deletion can leave agent files behind because target resolution
  requires the source volume.
- Online expansion of NBD-exported volumes is not implemented. Kind/privileged
  CSI validation for snapshots, clones and resize has not been run.
- Operator polls the API server (no watch-based controller); it reconciles
  snapshot/group/autopilot CRDs and exposes a PVC-clone helper but does not
  watch PVCs or automatically provision clones.
- Autopilot rules, cooldowns, failure counters, audit history and the metric
  store are in memory and are lost on controller restart; the operator
  re-applies rules on its next poll, but history/cooldowns are not durable.
  `expandPool` is logical control-plane capacity accounting, approval is a
  CLI/audit workflow (no admission webhook), and multiple controllers can
  evaluate rules more than once (single-controller assumption).
- `ksp` CLI defaults to `127.0.0.1:7000` (`KSP_CONTROL_PLANE_ENDPOINT`,
  optional `KSP_AUTH_TOKEN`); the HTTP metrics/status endpoint uses
  `metrics_bind` (default `127.0.0.1:9100`). `/status` and `/audit` return
  `503` on services without a provider (agents/CSI).
- CSI manifests need upstream sidecars (external-provisioner, node registrar)
  for full Kubernetes dynamic provisioning.
- Real block-device discovery is implemented but destructive device use is
  intentionally not automated.
- Kind validation covers CRDs, operator reconciliation and the control-plane
  volume path with local processes. CSI pods, sidecars, LVM host mounts and
  NBD devices were not validated in Kind; use unit/integration tests and a
  privileged host for those.
