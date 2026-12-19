# Decisions

> **Later update (LVM migration):** D3's sparse-image engine remains only as an
> internal test simulator; production pools use LVM thin logical volumes. D6's
> loop-device staging was replaced by the default replicated NBD export or
> local LVM LV staging (`KSP_DATA_PATH=loop`) with bind mounts. See
> `README.md` and `docs/ARCHITECTURE.md` for the current behavior.

## D1: One crate with library and binary
- Decision: keep one crate `kubernetes-storage` with modules and one binary
  `ksp` using subcommands.
- Reason: simpler build and shared types. Keeps tests in one place.
- Consequence: compile time is coupled across components.

## D2: Replace duplicate host-bound storage modules with injectable discovery
- Decision: removed old `storage/device.rs`, `device_resolver.rs`, `disk.rs`,
  `topology.rs` and replaced them with `storage/discovery` with an injectable
  sysfs root and `FakeSysfs` fixture.
- Reason: old modules were duplicated and had host-dependent tests. New
  discovery is read-only and testable without root.

## D3: Local engine format
- Decision: sparse image file per volume, 4 MiB extents, 4096-byte CRC sidecar
  with 0 meaning unwritten, metadata snapshot `KSPS` plus journal `KJRN`.
- Reason: crash safety with cheap fsync ordering and no external database.
- Consequence: 4096-byte alignment requirement and no variable block size.

## D4: Fencing-epoch single-writer replication
- Decision: controller-mediated replication with monotonic epochs, quorum
  `rf/2+1`, parallel writes and checksum-verified full sync.
- Reason: simple correct behavior for one active control plane.
- Consequence: no HA control plane; split brain is prevented only by fencing
  at the agent, not by metadata consensus.

## D5: Control plane state file is authoritative
- Decision: control plane persists state in a checksummed, atomically renamed
  file. CRDs mirror state but are not the source of truth.
- Reason: never lose fencing epochs on restart. Avoids a dependency on the
  API server for data safety.
- Consequence: operator is a mirror; direct edits to CRDs can be overwritten
  by status updates or rejected if conflicting.

## D6: CSI node uses loop devices and bind mounts
- Decision: stage local image with loop device and filesystem, bind mount to
  pod target. Format only when the image is completely blank.
- Reason: real file-level volumes in Kubernetes without a kernel module.
- Consequence: requires privileged container and host access; pod I/O is not
  replicated through the engine yet.

## D7: Shared token authentication
- Decision: optional shared secret carried in gRPC metadata header
  `x-ksp-token`, configurable via `KSP_AUTH_TOKEN`, constant-time compare.
- Reason: minimal protection for internal gRPC without external auth service.
- Consequence: not per-node identity and no mTLS yet.

## D8: Operator uses dynamic kube resources
- Decision: use `kube` client with `DynamicObject` and CRD YAML instead of
  generated typed CRDs.
- Reason: avoids an extra schema/derive dependency chain while keeping full
  kube-rs resource operations, finalizers and owner references.
- Consequence: spec validation lives in the CRD schema and operator code
  rather than Rust types generated from the CRD.

## D9: Unimplemented CSI operations return errors
- Decision: modify volume and raw block capabilities are rejected or return
  `UNIMPLEMENTED`. Snapshot and clone operations are implemented but opt-in
  behind `enable_snapshots`; when disabled they return `UNIMPLEMENTED` or
  `FailedPrecondition`. They are never reported as success.
- Reason: do not fake success and keep default deployments unchanged.

## D10: Documentation must state limits
- Decision: docs list actual validation performed and known gaps, including
  single active control plane and non-replicated pod I/O.

## D11: Snapshots and clones are opt-in
- Decision: `enable_snapshots` (`KSP_ENABLE_SNAPSHOTS`) defaults to false;
  snapshot, clone and group snapshot APIs fail while disabled. Online resize
  is always available.
- Reason: keep existing deployments and write-path behavior unchanged.
- Consequence: when enabled, the engine tracks per-volume snapshot state,
  but with zero snapshots the write path skips the CoW scan.

## D12: Copy-on-write snapshots and lazy clone materialization
- Decision: snapshot creation records metadata and extent maps only; shared
  4 MiB extents are copied on the first write that touches them. Clones share
  the snapshot map and materialize extents lazily; deleting a source snapshot
  first materializes all clone extents.
- Reason: metadata-only creation and cheap clones while preserving snapshot
  and clone independence.
- Consequence: first write to a shared extent incurs a synchronous 4 MiB copy
  spike; group snapshots share the maximum per-volume committed sequence.

## D13: Replicated snapshots and group snapshots use prepare/commit
- Decision: the control plane resolves a quorum committed sequence, prepares
  all targets, then commits. Group snapshots prepare all member volumes first,
  then commit all, aborting and deleting prepared snapshots on failure.
- Reason: snapshots become visible only after all replicas committed at the
  same sequence.
- Consequence: cleanup is best-effort, and group snapshots stop at the maximum
  per-volume committed sequence rather than a cross-volume transaction.

## D14: Online resize is serialized, replicated and rolled back
- Decision: engine resize is increase-only and 4096-byte aligned, serialized
  against writes with an `RwLock`; control plane and CSI require 1 MiB
  multiples. Replicas expand in parallel and already-grown replicas are rolled
  back if any expansion fails.
- Reason: preserve data safety under concurrent I/O and avoid partial resize.
- Consequence: NBD-exported volumes reject online expansion until NBD resize
  support exists, and rollback is best-effort if an agent is unreachable.
