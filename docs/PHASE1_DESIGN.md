# Phase 1 Design Document: Replicated Block Data Path for kubernetes-storage

> **Later update (Phase 14 LVM migration):** This is the historical Phase 1
> design proposal. The replicated NBD data path is now enabled by default
> (`KSP_DATA_PATH=nbd`), while `KSP_DATA_PATH=loop` remains an explicit
> unreplicated compatibility fallback; references below to loop being the
> default or NBD being opt-in describe the original proposal.

Status: design proposal for approval. No implementation code is included in this phase.

Repository: `/home/amir/kubernetes-storage`

## 1. Scope and purpose

This document defines how pod block I/O can pass through the replication engine.
It also defines the replication, fencing, failure-domain, CSI and testing rules
that Phase 2 must satisfy.

This document does NOT claim production readiness. It records what the code does
today, what is missing, and the proposed design.

## 2. Verified baseline and existing code audit

All statements below were checked in the repository. Line numbers refer to the
current working tree.

### 2.1 Test baseline (independently checked)

Command run in WSL:

```bash
wsl.exe -d Ubuntu -- bash -lc 'cd ~/kubernetes-storage && cargo test'
```

Result on 2026-12-17:

- Library tests: `134 passed; 0 failed`.
- Binary unit tests: `0 passed`.
- Integration tests in `tests/controlplane_flow.rs`: `3 passed; 0 failed`.
- Doc tests: `0 passed`.
- Total executed passing tests: **137**.

The tests use in-memory or temporary-directory fixtures. They do not test real
kernel block devices, real loop/NBD mounts, or real independent physical nodes.
The reported baseline of 137 is correct.

### 2.2 Storage engine: verified facts

- `PoolEngine` writes to `<pool>/volumes/<volume_id>.img` and a CRC sidecar
  `volumes/<volume_id>.img.crc` (`src/engine/pool.rs:1-19`).
- `write` checks alignment, range and capacity first, then calls
  `write_data_and_crc` (`src/engine/pool.rs:512-591`).
- `write_data_and_crc` does:
  1. `write_all_at(data)` on the image (`src/engine/pool.rs:606`),
  2. `sync_data()` on the image (`src/engine/pool.rs:609`),
  3. `write_all_at(crc_bytes)` on the CRC sidecar (`src/engine/pool.rs:625`),
  4. `sync_data()` on the CRC sidecar (`src/engine/pool.rs:628`).
- After data and CRC are stable, `write` appends allocation records with
  `append_record`. Each record is written and `sync_data()` is called
  (`src/engine/metadata.rs:307-320`, called from `src/engine/pool.rs:571-586`).
- `create_volume` creates and syncs the image and CRC files, syncs the volumes
  directory, then appends and syncs the journal record (`src/engine/pool.rs:324-395`).
- `append_record` appends a length-prefixed CRC32-framed JSON record and fsyncs
  it (`src/engine/metadata.rs:307-320`).
- On open, the engine reads the snapshot and replays journal records. It skips
  records already covered by the snapshot (`tx <= applied_tx`,
  `src/engine/metadata.rs:134-136` and `343-352`), stops at the first invalid
  record, and truncates the torn tail (`src/engine/metadata.rs:326-407`).
- Snapshot writes use temp file, fsync, rename, directory fsync
  (`src/engine/metadata.rs:235-261`).
- `set_epoch` persists `UpdateEpoch` records and returns `false` for older
  epochs (`src/engine/pool.rs:487-510`).
- Reads verify the CRC of every block and return an error on mismatch
  (`src/engine/pool.rs:634-710`).

Assessment: the engine has real durable write ordering for its own API and
crash recovery for local metadata. The write is not acknowledged to the agent
until data, CRC and metadata are fsynced.

### 2.3 Agent and replication: verified facts

- `AgentService::do_write_blocks` calls `authorize`, validates the volume id,
  then calls `engine.set_epoch` before `engine.write` (`src/agent/service.rs:224-266`).
  A stale epoch returns `ok=false, stale_epoch=true`.
- `do_create_replica`, `do_delete_replica` and `do_expand_replica` also call
  `set_epoch` before changing data (`src/agent/service.rs:121-223`).
- `do_read_blocks` validates the path and calls `engine.read`. It does not check
  epoch (`src/agent/service.rs:268-295`). The gRPC wrapper checks the shared
  token, not a read epoch.
- Quorum formula is `replication_factor / 2 + 1`
  (`src/replication/coordinator.rs:19-22`).
- `ReplicationCoordinator::write` sends the same write to all targets with
  `join_all`, counts successes, and returns success when
  `acknowledged >= required` (`src/replication/coordinator.rs:88-157`).
- `ReplicationCoordinator::read` returns the first healthy target response and
  does not compare replicas (`src/replication/coordinator.rs:159-197`).
- `sync_replica` copies 1 MiB chunks from a source to a target, then compares
  full-volume content checksums (`src/replication/coordinator.rs:199-275`).
- `fence_replicas` sends an empty write with the new epoch
  (`src/replication/coordinator.rs:58-84`).

Assessment of correctness gaps:

1. **Pod I/O does not use this path** (see 2.4).
2. **Partial quorum writes are not repaired or versioned.** If 2 of 3 replicas
   accept a write and one fails, the write succeeds. The failed replica remains
   "Healthy" in the control plane and reads can return its older data because
   `read` takes the first responder (`coordinator.rs:159-197`).
3. **No per-write ordering or version.** All writes at the same epoch are
   accepted. Two concurrent `write_data` calls can arrive in different orders
   on different replicas. `write_data` does not hold a per-volume writer lock
   (`src/controlplane/cluster.rs:634-658`).
4. **Fencing is per replica and best effort during rebuild.** `reconcile`
   ignores fence errors (`let _ = ...`, `src/controlplane/cluster.rs:780-800`).
   A partitioned old replica can still accept old-epoch writes until it sees a
   new epoch.
5. **Single control plane only.** State is a local file with atomic replace
   (`src/controlplane/state.rs:118-150`). There is no leader election or
   metadata consensus. Two controllers are unsafe.
6. **`reconcile` uses the in-memory state after rebuild and syncs from a
   replica without proving it is current** (there is no committed sequence).
7. **Replication factor validation allows 1 through 5**
   (`src/core/domain.rs:319`, `335-340`), while the product requirement names
   1, 2 and 3. The new policy must explicitly cover or reject 4 and 5.
8. **Failure domain placement is node-id anti-affinity only.** `StorageNode`
   has no host, rack or zone fields (`src/core/domain.rs:42-52`). The scheduler
   filters Ready nodes, allowed/excluded nodes and capacity, sorts by free
   bytes and takes distinct nodes (`src/controlplane/scheduler.rs:25-69`). It
   has no topology awareness.

### 2.4 CSI and pod data path: verified facts

- `src/csi/node.rs:1-9` states the limitation: pod I/O goes directly to the
  local image through a loop device; replication is not used by pod I/O.
- `CsiNode::do_stage` validates the volume id and staging path, checks that a
  local image exists, then calls `MountBackend::stage`
  (`src/csi/node.rs:126-157`).
- It does **not** check control-plane attachment, volume epoch, or a fencing
  token.
- `LinuxMountBackend::attach_loop` opens `/dev/loop-control`, gets a free loop
  device with `LOOP_CTL_GET_FREE`, opens the image, and attaches it with
  `LOOP_SET_FD` (`src/csi/node_mount.rs:91-137`, constants at `22-24`).
- `stage` inspects the first 4096 bytes. Blank images get `mkfs.ext4` or
  `mkfs.xfs`; ext4/XFS signatures are accepted; unknown data is rejected
  (`src/csi/node_mount.rs:173-207`, `224-272`). It then mounts the loop device
  on the staging path (`src/csi/node_mount.rs:255-266`).
- `publish` creates a bind mount from staging path to the pod target and can
  remount read-only (`src/csi/node_mount.rs:285-325`).
- `do_publish` checks that the staging path is mounted and calls the backend
  (`src/csi/node.rs:159-190`).
- `run_csi` always uses `LinuxMountBackend` and serves CSI on a Unix socket
  (`src/main.rs:339-378`).
- `CsiController::create_volume` sends the control plane request with
  `replication_factor` from StorageClass parameters
  (`src/csi/controller.rs:167-260`).
- `controller_publish_volume` calls `rpc_attach_volume` and returns only
  `node_id` in `publish_context` (`src/csi/controller.rs:283-309`).
- `attach_volume` only checks that the node is Ready, has a healthy local
  replica, and does not conflict with `attached_node`
  (`src/controlplane/cluster.rs:548-590`). It does not issue a fencing token,
  verify epoch, or tell the node to fence old writers.

### 2.5 Actual current data path (verified)

```mermaid
flowchart LR
    Pod["Pod container I/O"] --> FS["mounted ext4/xfs"]
    FS --> K["kernel loop driver"]
    K --> L["/dev/loopN"]
    L --> Img["pool/volumes/ID.img (local file)"]
    Img --> Disk["local filesystem / disk"]

    subgraph Bypassed["NOT in pod data path"]
        CP["ControlPlane::write_data"]
        Rep["ReplicationCoordinator.write"]
        Eng["PoolEngine::write (CRC + journal + quorum)"]
        CRC["ID.img.crc"]
        CP --> Rep --> Eng
        Eng --> CRC
    end

    X["CsiNode::do_stage / kubelet"] -. "attaches loop and mounts" .-> K
    Ctrl["CSI Controller attach_volume"] -. "records attached_node only" .-> X
```

The pod write path is: pod -> mounted filesystem -> loop device -> kernel loop
-> local sparse image file. It does not pass through `PoolEngine::write`, CRC
verification, metadata journal fsync, epoch checks, the replication coordinator,
or any remote agent.

The only replicated path today is an explicit control-plane API call
(`ControlPlane::write_data`/`read_data`, `src/controlplane/cluster.rs:634-678`)
used by tests. It is not connected to CSI or kubelet.

## 3. Proposed data path

### 3.1 Target architecture

```mermaid
flowchart TB
    Pod["Pod I/O"] --> FS["mounted filesystem"]
    FS --> Dev["/dev/nbdX (or /dev/ublkbN)"]
    Dev --> Kernel["kernel NBD/ublk client"]
    Kernel --> Server["NBD/ublk server in node agent or CSI node"]
    Server --> Client["VolumeDataClient (owner RPC)"]

    subgraph Owner["Volume owner (one per volume, lease + epoch)"]
        Lock["request ordering and seq assignment"]
        Policy["QuorumPolicy: ack/flush/FUA"]
        Lock --> Policy
    end

    Client --> Lock
    Policy --> R1["Replica store node A: data + version/CRC + fsync"]
    Policy --> R2["Replica store node B: data + version/CRC + fsync"]
    Policy --> R3["Replica store node C: data + version/CRC + fsync"]

    CP["Control plane (metadata, placement, lease/fencing, rebuild)"] -. "lease, membership, topology" .-> Owner
    CP -. "repair / sync with commit check" .-> R3
    Node["CSI node: mkfs + mount on /dev/nbdX after lease/attach check"] --> Dev
    Node -. "fencing token + attachment" .-> CP
```

The owner is the single writer authority for one volume. It may run on the
attached node or on a dedicated coordinator; the design below assumes the
attached node runs the owner after it receives a lease for a higher epoch. The
control plane is not in the per-I/O data path.

The NBD server exposes a block device to the kernel. The pod mounts a
filesystem on that block device. All block requests go to the owner, which
applies the quorum policy and sends durable writes to replicas.

### 3.2 Why NBD first, with ublk as a later fast path

Both NBD and ublk are userspace block-device transports. Both can be placed
behind the same internal `BlockExporter` trait. The comparison below is
qualitative; no benchmark has been run in this repository.

| Criterion | NBD (kernel client + userspace server) | ublk (userspace block driver) | Other options |
|---|---|---|---|
| Kernel compatibility | Mainline Linux since 2.6; `nbd` module common on servers and Kind nodes; needs `/dev/nbd*` and module load | Linux 6.0+; needs `ublk_drv` module and io_uring support; newer distro/kernel dependency | FUSE file server: not a block device, poor flush/FUA/block semantics. Loop on a file: current path, no interception. Custom kernel module: high risk and out of scope. `tcmu`: complex LIO setup. |
| Rust ecosystem | Simple fixed-size header protocol; easy to implement and test without C bindings; existing crates are small | Newer; needs libublk/C ABI or io_uring command interface; less mature Rust support and fewer examples | FUSE crates are mature but wrong abstraction for raw block durability |
| Performance / latency | Extra kernel-userspace socket round trip per request; one connection per device can limit queue depth; acceptable for correctness phase | Designed for high IOPS, multiqueue and low overhead through io_uring; likely faster, but unproven here | Loop on file is fastest but bypasses replication. FUSE adds filesystem overhead. |
| Network transport | Local `AF_UNIX` socket to server on same node; replication uses internal gRPC/TCP. Do not expose raw NBD to cluster network. | Local control device; no network protocol. Server talks to replicas over internal gRPC/TCP. | Loop has no transport. FUSE over network is not suitable here. |
| Crash recovery | Server crash gives I/O errors/timeouts; kernel device can be reconnected, but stale requests need idempotent ids and commit checks. Simple state machine. | Similar disconnect/recovery, plus io_uring/ublk device lifecycle complexity; fewer operational tools. | Loop survives server restart because kernel owns the file, but data is unreplicated. |
| Concurrent I/O | Protocol has request handles; server must process many in-flight requests asynchronously. Queue depth is limited by one socket and single connection behavior. | Multiqueue by design; better concurrent throughput. More difficult to reason about ordering and cancellation. | Loop handles kernel concurrency but has no replication ordering. |
| Flush and FUA | Explicit `NBD_CMD_FLUSH` and `NBD_CMD_FLAG_FUA`; server advertises support and can map both to quorum durable barriers | ublk passes flush/FUA flags in userspace requests; correct support depends on newer kernel/API details and must be verified case by case | FUSE has fsync but no block FUA semantics. Loop has fsync/FUA handled by local filesystem only. |
| Security / privilege | Root or CAP_SYS_ADMIN to configure `/dev/nbd*`; container needs `/dev` access; socket file must be private to the node agent. | Root/CAP_SYS_ADMIN plus `/dev/ublk-control`; module and io_uring permissions; similar isolation risk. | Kernel module has highest privilege risk. FUSE needs `/dev/fuse`. |
| Kubernetes CSI integration | Device `/dev/nbdX` is a normal block device for `mkfs`/mount; works with existing CSI node flow; maps cleanly to privileged DaemonSet and host `/dev` mount (`deploy/csi.yaml:33-97`) | Also a normal block device (`/dev/ublkbN`) but requires newer kernel on every node and more setup. | Loop already works in CSI code, but cannot satisfy replication requirement. |
| Operational complexity | Lower: mature tooling, common module, simple daemon health check; need `nbds_max` sizing and stale-device cleanup | Higher: newer kernel, module availability checks, io_uring tuning, less familiar failure modes | Custom kernel module is unacceptable for Phase 2. |

Recommendation: implement the Phase 2 exported block device with a userspace
NBD server over a local Unix socket, behind a `BlockExporter` abstraction. Keep
the loop backend as an explicit compatibility fallback (`KSP_DATA_PATH=loop`),
but mark it as unreplicated. Design the same trait so a ublk exporter can be
added later without changing CSI, replication or engine APIs. Revisit ublk only
after Phase 2 correctness tests pass and a benchmark on the target kernel shows
NBD is the bottleneck.

## 4. Strict replication semantics

### 4.1 Scope of replication factors

The product requirement is replication factor 1, 2 and 3. Current validation
allows 1 through 5 (`src/core/domain.rs:319`, `335-340`). The proposed rule is:

- Phase 2 supports RF 1, 2 and 3 only. Values 4 and 5 are rejected with
  `InvalidArgument` until a separate design defines them.
- For every volume, `required_acks = floor(RF / 2) + 1`.

| RF | Required durable acks | Tolerance to one replica loss | Notes |
|---|---:|---|---|
| 1 | 1 | None; node loss loses data | Explicit single copy; no quorum benefit |
| 2 | 2 | No write availability if one replica is down; no fault tolerance under majority rule | Both replicas must be durable before success |
| 3 | 2 | One replica or one failure domain can fail and writes continue | Majority quorum; with 3 replicas, at most one uncommitted target |

RF 2 is intentionally strict: the policy requires both replicas, so a write
never succeeds on only one copy. If the product requires RF 2 to tolerate one
failure, that is a different policy (`required_acks = 1`) and must be explicitly
approved; it weakens durability and is not the default.

### 4.2 Durable acknowledgement definition

A replica acknowledges a write only after all of these steps complete and are
stable on that replica:

1. The new data is written to its log/data store.
2. The data store is flushed (`fsync`/equivalent) so the bytes survive power
   loss.
3. The per-block version, length and checksum record is written and flushed.
4. The write sequence/commit metadata is written and flushed.

If any step fails, the replica returns a failure, not an acknowledgement. The
owner counts only durable acknowledgements. No write is reported successful
before `required_acks` durable acknowledgements are received.

A write request carries at least:

```text
WriteRequest {
  volume_id,
  epoch,          // owner fencing epoch
  seq,            // monotonically increasing per volume within epoch
  offset,
  length,
  data,
  data_crc32,
  request_id,     // idempotency key for retries
  flags: Write | Fua
}
```

Replicas persist the accepted `(epoch, seq)` and per-block version. A replica
rejects:

- `epoch < current_epoch` (stale owner),
- a duplicate `request_id` with different content,
- a write that would create an uncommitted gap outside the allowed protocol.

Retries with the same `request_id` and identical content are idempotent and
return the original result.

### 4.3 Write ordering and concurrent writers

- Exactly one owner lease exists per volume. The lease includes `owner_node`,
  `epoch`, `lease_expiry`, and a fencing token.
- The control plane grants the lease with a compare-and-swap on persisted
  state. The new owner must obtain durable fencing acknowledgements from a
  quorum of replicas for the new epoch before it serves any I/O.
- The owner serializes sequence assignment. Requests may execute in parallel
  across different offsets only if the replica applies per-block versions and
  the engine keeps a commit sequence; Phase 2 should start with a per-volume
  ordered write queue to make the first implementation easy to verify.
- A second process or node cannot write: it has no valid lease. Its requests
  use an old epoch and are rejected by a quorum of replicas. A stale writer can
  at most write to a minority that has not seen the new epoch; those writes are
  not acknowledged and are discarded or overwritten during repair.
- Node stage/mount must require the valid lease/fencing token from the control
  plane. A node with only a local replica cannot mount the volume for a pod
  without a lease.

### 4.4 Read consistency

Reads must not return data newer than the committed sequence from a minority
or stale replica. Proposed rules:

- Every read carries the volume epoch and, where possible, is served by the
  owner for the attached volume.
- The owner selects a replica whose `last_commit_seq >= committed_seq` and
  whose checksum/version is valid. It verifies the reply's version/checksum.
- If the owner cannot confirm a current replica, it returns an error rather
  than falling back to an unknown replica.
- Read-only caching/lease reads are allowed only while the owner lease is
  valid and the replica is confirmed at the committed sequence. After lease
  loss, no local reads are served.
- Multi-node reader modes require the same lease/version rules; the default
  `SINGLE_NODE_WRITER` has one owner and one attached node.

### 4.5 Quorum unavailable and network partitions

- If fewer than `required_acks` replicas are reachable, the write returns an
  error (mapped to block `EIO`/unavailable). The owner must not report success,
  must not acknowledge to the kernel, and must not silently write only to the
  local replica.
- A minority partition loses the lease when it expires. The majority may grant
  a new lease with a higher epoch. The new owner fences a quorum before serving
  I/O.
- When the partition heals, an old owner with an old epoch cannot get quorum
  acknowledgements. Its uncommitted local writes are not part of the committed
  history; repair compares committed sequence/checksums and replaces stale
  data.
- In-flight requests that time out are retried with the same `request_id`.
  The owner and replicas must make retries idempotent.
- On restart, the owner reads the last durable committed sequence from a quorum
  and discards uncommitted tails. It then opens service only after the lease is
  valid and the quorum is reachable. Replicas with holes or old sequence numbers
  are marked stale and rebuilt before they can serve reads.
- Do not accept a new write while a previous write at a lower sequence is
  uncommitted. If an incomplete write exists on a minority, the next owner
  either overwrites it with a committed version or excludes that replica until
  sync.

### 4.6 Flush and FUA semantics

These are mandatory because pod filesystems issue flush/FUA barriers.

- **Normal write:** the NBD/ublk server forwards a versioned write. It replies
  only after `required_acks` replicas have completed the durable steps in 4.2.
  Default mode is write-through: a normal write is already durable on a quorum
  before completion. There is no "successful but only in RAM" write.
- **FUA (`NBD_CMD_FLAG_FUA` / equivalent):** the write must be durable on
  `required_acks` replicas before the device reports completion. Under the
  write-through default this is the same durability rule as a normal write;
  the flag must still be parsed, passed to the replicas, and tested. Using a
  write-back cache later is allowed only when FUA forces the durable path.
- **FLUSH (`NBD_CMD_FLUSH`):** the server must first stop assigning new
  sequences beyond the barrier, wait for all earlier writes to reach quorum
  durable acknowledgement, issue a durable flush to `required_acks` replicas
  (covering data, checksum/version metadata and write log), and reply only
  after those flushes complete. If quorum is unavailable, FLUSH returns an
  error. FLUSH must never return success while an earlier write is only in
  page cache or on a minority.
- **Ordering:** a FLUSH is a barrier for all writes accepted before it. A write
  accepted after the barrier must not be acknowledged before the flush
  completes if the filesystem expects that ordering, or the owner must enforce
  the per-volume sequence order.
- **Crash consistency:** because every acknowledged write is durable on a
  quorum, a crash after acknowledgement preserves those writes on a quorum.
  A crash before acknowledgement may leave a write on some replicas; it is
  uncommitted and is truncated/overwritten using sequence and checksum
  comparison. The block layer may retry the request; idempotency keys prevent
  duplicate version changes.
- **Kernel behavior:** the NBD server advertises FLUSH and FUA support. If the
  kernel or server cannot support required flags, the server must reject the
  request or fail startup; it must not silently clear the flags.

### 4.7 Failure recovery flow and Kubernetes coordination

1. Heartbeats stop. The control plane marks the node Offline after the timeout
   (existing logic in `src/controlplane/cluster.rs:680-720`).
2. The affected volumes lose one replica. With RF 3 and quorum 2, I/O can
   continue only when the remaining quorum is reachable and the owner lease is
   valid. With RF 2, writes fail until both copies are available.
3. Kubernetes detects the pod/node failure. CSI `ControllerUnpublishVolume` and
   `ControllerPublishVolume` coordinate with the control plane.
4. A new node requests a volume lease. The control plane grants a higher epoch
   only after the old lease expires or is revoked. The new node fences a
   quorum of replicas at the new epoch before stage/publish.
5. CSI `NodeStageVolume` accepts only a valid lease/fencing token. It attaches
   the exported block device (`/dev/nbdX`) and mounts it. A stale node cannot
   remount.
6. A replica rebuild creates a fresh replica, syncs from a committed source
   with sequence/checksum checks, fences the target at the current epoch, and
   marks it healthy only after verification. It does not trust a replica just
   because the old status was "Healthy".

Coordination with Kubernetes uses CSI's `attachRequired: true` and the CSI
controller/node calls already in the repository (`deploy/csi.yaml:1-9`).
Upstream external-provisioner, external-attacher and node-registrar sidecars
are still needed for full Kubernetes dynamic provisioning; this design does not
pretend they exist today.

### 4.8 RPO, RTO and consistency guarantees

These are design targets, not measured results:

| Configuration | Acknowledged-write RPO under one failure | Availability under one failure | Consistency |
|---|---|---|---|
| RF 1 | Data on the failed node is lost | None for that copy | Local only |
| RF 2 | 0 if both acks were received before failure; no write progress when one replica is down | Writes unavailable; surviving copy may serve controlled reads | Strict quorum both replicas; no single-copy ack |
| RF 3, 3 failure domains | 0 for acknowledged writes if at most one domain fails, because 2 durable acks remain | Writes and reads continue with quorum | Linearizable owner-ordered writes; committed sequence; stale replicas never served as current |

RTO depends on failure detection, lease expiry, scheduling and rebuild
bandwidth. The design sets these measurable objectives for Phase 2 tests:

- detect node loss within the configured node timeout (default from config);
- grant a new lease and fence a quorum within a bounded lease timeout after
  detection;
- resume I/O only after fencing succeeds;
- rebuild time is reported as bytes divided by measured sync throughput; the
  test must record actual numbers, never assume them.

## 5. Failure-domain placement

Current placement only guarantees different node ids
(`src/controlplane/scheduler.rs:25-69`). Proposed changes:

- Add `FailureDomain { host, rack, zone, region }` to node registration and
  persisted node metadata. Populate from Kubernetes node labels:
  `kubernetes.io/hostname`, `topology.kubernetes.io/zone`,
  `topology.kubernetes.io/region`, and an explicit `ksp.io/rack` label when
  available. Host is the physical machine, which can differ from multiple
  Kubernetes node names (for example VMs on one hypervisor).
- Extend placement constraints with a topology level: `Node`, `Host`, `Rack`,
  `AZ`. The placement algorithm must not put two replicas of the same volume in
  the same domain at the configured level:
  - RF 2: 2 distinct nodes; by default 2 distinct hosts; require 2 racks/AZs
    when labels and capacity exist.
  - RF 3: 3 distinct nodes; prefer and, in strict mode, require 3 distinct
    hosts/racks/AZs. Never co-locate two replicas on the same node.
- Use a strict policy by default for `Node` and `Host`; for `Rack`/`AZ`, record
  a clear placement warning when topology labels are missing, and fail creation
  in strict mode if distinct domains cannot be satisfied. The chosen policy
  must be visible in volume status and must not silently weaken placement.
- Update `reconcile` replacement selection to use the same failure-domain rules
  so a rebuild does not land in the failed domain or on a co-located node.
- Expose topology in CSI `accessible_topology` once node topology is reliable;
  currently CSI responses return empty topology (`src/csi/controller.rs:144-162`,
  `src/csi/node.rs:350-359`).

## 6. Proposed Rust interfaces (design only)

These are proposed signatures for Phase 2. They are not implemented in this
phase.

### 6.1 Engine (`src/engine`)

```rust
pub type Epoch = u64;
pub type Seq = u64;

pub struct BlockVersion {
    pub seq: Seq,
    pub crc32: u32,
    pub length: u32,
}

pub enum WriteDurability {
    Normal,
    Fua,
}

pub struct VersionedWrite {
    pub volume_id: String,
    pub epoch: Epoch,
    pub seq: Seq,
    pub offset: u64,
    pub data: Vec<u8>,
    pub durability: WriteDurability,
    pub request_id: String,
}

pub struct VersionedRead {
    pub volume_id: String,
    pub offset: u64,
    pub length: u32,
}

pub struct VersionedReadResult {
    pub data: Vec<u8>,
    pub versions: Vec<BlockVersion>,
}

pub trait ReplicaBlockStore: Send + Sync {
    fn create_replica(&self, volume_id: &str, size_bytes: u64, epoch: Epoch)
        -> Result<(), AppError>;
    fn write_blocks(&self, write: VersionedWrite) -> Result<Seq, AppError>;
    fn read_blocks(&self, read: VersionedRead) -> Result<VersionedReadResult, AppError>;
    fn flush(&self, volume_id: &str, epoch: Epoch, through_seq: Seq) -> Result<(), AppError>;
    fn fence(&self, volume_id: &str, epoch: Epoch) -> Result<(), AppError>;
    fn commit_seq(&self, volume_id: &str, epoch: Epoch) -> Result<Seq, AppError>;
    fn content_checksum(&self, volume_id: &str) -> Result<u32, AppError>;
}
```

Implementation requirements for `PoolEngine`/a new `VersionedPoolEngine`:

- Keep the existing `PoolEngine` API and on-disk tests working during
  migration.
- Persist per-block sequence/version and checksum; flush data before version
  metadata, and flush both before acknowledging.
- Reject an epoch older than the stored epoch and reject a conflicting
  duplicate request id.
- On open, recover to the last valid committed state and report uncommitted
  tails for repair.
- Add operation-level locking so concurrent requests on one volume are ordered
  by sequence.

### 6.2 Replication (`src/replication`)

```rust
pub struct VolumeLease {
    pub volume_id: String,
    pub owner_node: NodeId,
    pub epoch: Epoch,
    pub expires_at_ms: i64,
    pub fencing_token: String,
}

pub struct ReplicaEndpoint {
    pub node_id: NodeId,
    pub replica_id: ReplicaId,
    pub store: Arc<dyn ReplicaBlockStore>,
}

pub trait ReplicationPolicy: Send + Sync {
    fn required_acks(&self, replication_factor: u32) -> usize;
    fn can_serve_read(&self, lease: &VolumeLease, now_ms: i64) -> bool;
}

pub struct VolumeReplicator {
    pub volume_id: String,
    pub epoch: Epoch,
    pub lease: VolumeLease,
    pub replicas: Vec<ReplicaEndpoint>,
    pub policy: Arc<dyn ReplicationPolicy>,
}

pub trait VolumeDataPlane: Send + Sync {
    async fn write(&self, request: VersionedWrite) -> Result<WriteAck, AppError>;
    async fn read(&self, request: VersionedRead) -> Result<VersionedReadResult, AppError>;
    async fn flush(&self, volume_id: &str, epoch: Epoch, through_seq: Seq)
        -> Result<(), AppError>;
    async fn acquire_lease(&self, volume_id: &str, owner: &NodeId)
        -> Result<VolumeLease, AppError>;
    async fn fence_quorum(&self, volume_id: &str, epoch: Epoch) -> Result<(), AppError>;
}

pub struct WriteAck {
    pub seq: Seq,
    pub acknowledged: usize,
    pub required: usize,
    pub failed_replicas: Vec<NodeId>,
}
```

`VolumeReplicator` owns ordering, durable quorum counting, retry ids, flush
barriers and repair. The existing `ReplicationCoordinator` can remain as a
compatibility layer, but it must not be used as a successful block-write path
until it has sequence/version and strict quorum checks.

### 6.3 CSI (`src/csi`)

```rust
pub trait BlockExporter: Send + Sync {
    fn export(&self, volume_id: &str, size_bytes: u64) -> Result<ExportedDevice, AppError>;
    fn unexport(&self, device: &ExportedDevice) -> Result<(), AppError>;
    fn is_attached(&self, device: &ExportedDevice) -> bool;
}

pub struct ExportedDevice {
    pub volume_id: String,
    pub device_path: String, // /dev/nbdX or /dev/ublkbN
    pub socket_path: Option<String>,
}

pub trait NodeMountBackend: Send + Sync {
    fn stage_device(&self, device_path: &str, staging_path: &str, fs_type: &str,
                    lease: &VolumeLease) -> Result<(), AppError>;
    fn unstage_device(&self, device_path: &str, staging_path: &str) -> Result<(), AppError>;
    fn publish(&self, staging_path: &str, target_path: &str, readonly: bool)
        -> Result<(), AppError>;
    fn unpublish(&self, target_path: &str) -> Result<(), AppError>;
    fn expand(&self, device_path: &str, mount_path: &str, fs_type: &str)
        -> Result<(), AppError>;
}
```

Required CSI changes:

- `CsiNode` receives the lease/fencing token from controller `publish_context`
  or queries the control plane with the volume id and node id. It refuses
  stage/publish when the lease is missing, expired, or belongs to another node.
- `NodeStageVolume` attaches/mounts the exported block device, not the local
  image file. It formats only a completely blank exported device, as today.
- `NodeUnstageVolume` flushes/quiesces the device before unmounting and
  unexporting; it must not drop uncommitted I/O.
- `ControllerPublishVolume` returns the lease epoch/token and no longer relies
  on `attached_node` alone.
- `create_volume` passes the requested replication factor and placement policy;
  replication factors outside 1/2/3 are rejected.

## 7. Security, privilege model and kernel requirements

- CSI node and NBD/ublk helper run in a privileged DaemonSet with host
  `/dev`, `/var/lib/kubelet` and pool directories mounted
  (`deploy/csi.yaml:33-97`). This grants root-level access to the node; it
  must stay limited to the node plugin, not the operator or user pods.
- NBD requirements: Linux `nbd` module loaded, enough `/dev/nbd*` devices
  (`nbds_max`), root or `CAP_SYS_ADMIN` to configure the device, private Unix
  socket under the agent runtime directory (mode 0600, owner-only).
- ublk (future): Linux 6.0+, `ublk_drv` module, `/dev/ublk-control`, io_uring
  permissions; must be feature-detected and refused if unavailable.
- Do not pass user-controlled paths to ioctl or mount. Export only devices
  created by the node plugin for a known volume id. Validate volume ids and
  paths with the existing `validate_path_component` and `Authorizer` checks
  (`src/core/ids.rs`, `src/agent/auth.rs:91-130`).
- Keep the agent rule that `/dev/*` is never accepted as an operation target
  from a remote caller; the node plugin owns device paths internally.
- Authentication now uses an optional shared token in gRPC metadata
  (`src/agent/auth.rs:70-90`). For production, add per-node mTLS or signed
  lease tokens and do not send the shared token to user namespaces. Never log
  tokens.
- Kernel/container requirements: host PID/device access as needed, no
  unprivileged user namespace, no SELinux/AppArmor policy that blocks NBD,
  and a startup check that fails closed if the required module/device is
  missing.
- Rebuild and sync must verify checksums and committed sequence; never trust a
  node-provided "healthy" status without proof.

## 8. Test strategy and migration

### 8.1 Invariants

- Preserve all 137 existing tests. Do not delete or weaken existing tests to
  pass. Fix behavior without changing existing assertions.
- Use only temporary directories and disposable, isolated devices created for
  tests. Never use WSL/Windows host disks or existing block devices as
  destructive targets.
- A simulated node failure (stop agent, timeout heartbeat, drop RPCs in a
  test stub) is not a physical-node failure test. Label physical-node tests
  separately and report exactly what was run.
- No test may claim success for block I/O without checking that data survives
  an engine reopen and matches checksum/version on every required replica.

### 8.2 New test layers

1. **Engine version/durability tests:** versioned write, CRC/version fsync
   order, torn journal tail, duplicate request id, stale epoch, reopen after
   simulated crash, flush barrier.
2. **Protocol framing tests:** NBD request/reply parsing for READ, WRITE,
   FLUSH, FUA, malformed header, short read, request retry/idempotency.
3. **Quorum tests:** RF 1/2/3 acknowledgement thresholds; one replica down;
   quorum lost; simultaneous writers; partial write followed by read; repair
   discards/overwrites uncommitted data; stale owner fence.
4. **Flush/FUA tests:** records show FLUSH does not complete before quorum
   fsync; FUA forces durable write; quorum loss makes FLUSH fail; no ack on
   local-only write.
5. **Placement tests:** RF 3 on 3 nodes in 3 hosts/racks/AZs; rejection when
   fewer domains are available in strict mode; rebuild never reuses failed
   domain or co-locates.
6. **CSI tests with fake exporter/backend:** stage requires valid lease;
   expired lease denied; publish uses exported device; remove a failed node and
   reattach on a surviving node through the control plane.
7. **Isolated kernel tests (opt-in, privileged):** NBD device on a disposable
   image, mkfs/mount/I/O/unmount, server crash and reconnect. These must use
   a dedicated container/VM and must not touch host data.
8. **Kind acceptance test:** PVC creation with RF 3, pod write, node/pod
   disruption, verify data through a second pod, verify rebuild status. If
   run with simulated failures only, report that clearly. Actual independent
   physical-node failure testing requires a multi-node cluster and is a
   separate reported test.
9. **Acceptance mapping:**
   - PVC creates RF volume; pod writes; replicas hold identical committed data.
   - Node failure simulation; surviving quorum serves reads/writes per policy.
   - Old owner is fenced; new owner uses higher epoch; data integrity verified
     via checksum and version.
   - Rebuilt replica matches source checksum and serves reads only after
     verification.

### 8.3 Migration stages preserving current functionality

1. **Stage 0 (Phase 1):** this document only; baseline tests remain unchanged.
2. **Stage 1:** add versioned engine APIs and tests behind new methods; keep
   existing `PoolEngine` API and all existing tests. Fix replication policy
   tests (strict quorum, fencing, seq/version) while keeping existing test
   behavior intact.
3. **Stage 2:** implement NBD exporter and protocol tests. Wire it behind an
   environment flag (`KSP_DATA_PATH=loop` default until validated;
   `KSP_DATA_PATH=nbd` opt-in). Keep loop path available for compatibility.
4. **Stage 3:** add lease/fencing to control plane, CSI controller and CSI node.
   Add attachment validation and flush on unstage. Keep existing CSI tests
   using the fake backend; add new tests.
5. **Stage 4:** add failure-domain metadata and placement policy, then
   rebuild placement rules. Keep existing scheduler tests for capacity and
   distinct-node behavior.
6. **Stage 5:** enable NBD by default only after isolated kernel tests and Kind
   acceptance pass. Update manifests (sidecars, `/dev/nbd*`, module loading)
   and document measured RPO/RTO results. Keep the loop fallback documented as
   unsupported for replication.

## 9. Decisions to approve before Phase 2

1. Approve NBD over Unix socket as the Phase 2 block-device transport, with
   ublk deferred as a fast path behind the same trait.
2. Approve write-through durability: every acknowledged write is durable on a
   quorum; RF 1, 2, 3 only; RF 2 requires both replicas; RF 3 requires 2 of 3.
3. Approve per-volume owner lease with monotonic epoch fencing, durable
   sequence numbers, idempotent requests, and flush/FUA barriers as defined in
   Section 4.
4. Approve strict failure-domain placement (Node and Host required; Rack/AZ
   strict when labels and capacity allow) and the topology labels to collect.
5. Approve that the control plane stays single-active for Phase 2, with
   leader election/HA metadata deferred and explicitly documented as a
   limitation, because no consensus protocol exists today.
6. Approve the migration flag and staged rollout so existing tests and the
   current loop-based behavior remain available during Phase 2.

No Phase 2 implementation starts until these decisions are approved.
