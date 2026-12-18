# Implementation status

This file reports what exists in the repository and what was verified. It does
not claim production readiness.

## Summary by component

| Component | Status | Notes |
| --- | --- | --- |
| Core domain/config/errors | Implemented | Unit tests; snapshot config fields and env overrides |
| Sysfs discovery | Implemented | Fixture tests, read-only |
| Local engine | Implemented | Sparse images, CRC, journal, crash recovery, CoW snapshots, clones, refcount scrub, online expand |
| Node agent | Implemented | Unit tests, gRPC service; snapshot/clone/expand replica handlers |
| Control plane | Implemented | Persistence, failure-domain placement, leases, reconcile/rebuild fencing, snapshot/clone/group/resize replication |
| Replication coordinator | Implemented | Versioned quorum writes, committed-sequence quorum reads, leases, fencing, sync tests, prepare/commit/delete/read snapshot |
| CSI Identity | Implemented | Unit tests |
| CSI Controller | Implemented | Unit tests; snapshots/clones/expand implemented (snapshots opt-in); modify/raw block unimplemented |
| CSI Node | Implemented | Unit tests with fake backend; loop backend, opt-in NBD exported-device path, attachment lease validation, online FS growth |
| NBD data path | Implemented, opt-in | Protocol, server, route cache, quorum timeout, lease-aware sequences/quorum reads, device lifecycle; no kernel validation |
| Operator | Implemented | Seven CRDs, finalizer/owner ref, status mirror, snapshot/group and autopilot rule reconciliation; unit tests with fake control API; PVC clone helper only |
| Autopilot | Implemented, opt-in | Rule CRD/engine, selectors/conditions, four actions, cooldown, limits, dry-run, approvals, retries/backoff, failure alerts, audit history; rule/safety tests (27), plus e2e/metrics/CLI/unit coverage (50 new Phase 4 tests) |
| CLI | Implemented | `version`, `discover`, `agent`, `controller`, `csi`, `operator`, `status`, `metrics`, `autopilot` |
| Metrics/health HTTP | Implemented | `/metrics` enhanced with node/volume/pool/replica/autopilot families; provider-backed `/status` and `/audit`; unit/integration tests |
| Deploy manifests | Written | CRDs include `VolumeSnapshot`, `VolumeGroupSnapshot`, `AutopilotRule`; RBAC extended; five example `AutopilotRule` manifests; Kind validation covered earlier volume CRDs |

## Commands and results

All Rust commands run inside WSL Ubuntu at `~/kubernetes-storage`:

```bash
cargo fmt --check
cargo test --all-targets
cargo test --test snapshot_tests write_latency_benchmark_zero_one_ten_snapshots -- --nocapture
```

- `cargo fmt --check`: clean.
- `cargo test --all-targets`: 425 tests passed, 0 failed, 0 ignored, 0 warnings
  (367 pre-Phase-4 + 50 Phase 4 + 8 audit regression tests). Breakdown: 192
  library unit tests, 1 binary unit test and 232 integration tests — 3
  autopilot_e2e + 13 autopilot_safety_tests + 14 autopilot_tests + 10 cli_tests
  + 24 clone + 4 controlplane_flow + 8 e2e_failure_recovery + 14
  failure_domain_placement + 16 fencing_enforcement + 22 group_snapshot + 8
  metrics_tests + 6 nbd_data_path + 40 replication_correctness + 26 resize +
  24 snapshot.
- `cargo clippy --all-targets -- -D warnings`: clean.
- `cargo build --release`: succeeds.
- Post-Phase-4 audit fixes: heartbeat usage now reports allocated bytes and
  preserves Offline status while ignoring stale epoch reports; rollback-expand
  is epoch-fenced; replica read-block RPCs require the configured token; CSI
  CreateVolume idempotency checks all creation parameters and volume expansion
  is idempotent for equal/smaller requests; failed resize rollbacks are
  reported; the operator removes finalizers and deletes backend resources even
  when a deleting object's spec is invalid.
- Phase 4 breakdown: 50 new tests across `tests/autopilot_tests.rs` (14),
  `tests/autopilot_safety_tests.rs` (13), `tests/metrics_tests.rs` (8),
  `tests/cli_tests.rs` (10), `tests/autopilot_e2e.rs` (3) and two library
  unit tests. The original Phase 4 report and its full logs remain in
  `docs/PHASE4_IMPLEMENTATION.md`.
- Benchmark output (Phase 3): `write latency benchmark (minimum): baseline
  49.6us, 1 snapshot 50.7us (1.02x), 10 snapshots 50.4us (1.02x)`.

Earlier Kind validation (`scripts/kind-validate.sh`) ran the controller, three
local agents and the operator against a live Kind cluster. It verified CRD
creation, `StorageVolume` reconciliation into a real volume, two replica images
in agent pool directories, status mirroring, finalizer protection, and volume
and finalizer removal on delete. It was not rerun for the new snapshot/group
CRDs or for snapshot, clone and resize CSI flows in this phase.

Not validated in Kind: CSI container images, CSI sidecars, pod mounts, loop
devices and the new snapshot/clone/resize CSI paths. Those need a built image
and privileged DaemonSet plus the upstream CSI sidecars.

## Tests present

- Core: ids, domain spec validation, config loading, error code mapping.
- Storage discovery: sysfs fixture devices, partitions, stable ids, mount
  resolution, eligibility.
- Engine: metadata snapshot/journal recovery, torn tail truncation, extent
  allocation, checksum errors, capacity limits, concurrency, compaction.
- Agent: create/write/read/status/expand/delete, stale epoch fencing, invalid
  ids, raw device rejection, checksum error metric, health and inventory.
- Replication: quorum writes, failure handling, fencing, replica sync,
  per-write sequences, idempotency, out-of-order rejection, committed-sequence
  quorum reads, leases with TTL/renewal/fencing tokens, rebuild fencing and
  sequence rules (`tests/replication_correctness.rs`, 40 tests).
- Control plane: end-to-end with three in-process agents (create, write, read,
  persistence restart, expand, delete), offline node replica rebuild, atomic
  create rollback, failure-domain placement (`tests/failure_domain_placement.rs`,
  14 tests).
- Fencing enforcement: agent read epoch checks, fencing token validation, CSI
  stage attachment lease validation and single pod target enforcement
  (`tests/fencing_enforcement.rs`, 16 tests).
- End-to-end failure recovery: RF 3 placement and NBD replication, node failure
  detection, quorum reads without stale data, rebuild with fence/sequence,
  lease transfer and renewal, quorum loss EIO, node return detection
  (`tests/e2e_failure_recovery.rs`, 8 tests).
- CSI: identity capabilities, controller create/list/delete/publish/expand and
  error paths, node stage/publish/stats/unpublish/unstage/expand with fake
  mount backend, policy gating, path validation.
- Operator: spec parse, volume create idempotency, expand, delete/finalizer,
  status mirror for cluster/node/pool, control plane error reporting.
- Observability: metrics rendering, label escaping, histograms, HTTP endpoints.
- Kubernetes: node Ready parsing.
- NBD: protocol framing, route cache TTL and epoch invalidation, quorum
  writes/timeouts, FLUSH barriers, abrupt disconnect, device leak guards,
  exporter lifecycle, CSI exported-device stage/unstage, and five end-to-end
  wire tests in `tests/nbd_data_path.rs`.
- Phase 3 snapshots (`tests/snapshot_tests.rs`, 24 tests): point-in-time
  capture, CoW after writes, repeated CoW, sparse extents, multiple snapshots
  and refcounts, delete/reopen/persistence, prepare/commit visibility,
  corruption and scrub anomalies, replicated create/delete, disabled feature
  rejection, CSI lifecycle and pagination, gRPC round trip, write-latency
  benchmark.
- Phase 3 clones (`tests/clone_tests.rs`, 24 tests): clone reads, shared
  extents, independence, source snapshot deletion materialization, clone
  deletion, multiple/sparse/clone-after-source-delete, reopen, validation and
  idempotency, refcount cleanliness, replicated clone create/independence/delete,
  capacity/name conflicts, disabled rejection, CSI snapshot-source create and
  expand, failure isolation.
- Phase 3 online resize (`tests/resize_tests.rs`, 25 tests): engine expansion
  data retention, shrink/alignment rejection, rollback, out-of-space atomicity,
  reopen, concurrent writes, snapshot preservation, scrub cleanliness,
  replicated expansion, capacity failure, single-replica rollback, active
  lease, active replicated writes, snapshot+resize, CSI controller expand,
  persistence, missing volume, flag independence, sparse allocation, monotonic
  epochs and idempotent same-size resize.
- Phase 3 group snapshots (`tests/group_snapshot_tests.rs`, 22 tests):
  multi-volume shared sequence, unchanged data after writes, isolation,
  delete-group cleanup, prepare failures, prepare/commit abort, idempotency,
  disabled rejection, validation, single volume/missing delete, restart
  persistence, clone after group delete, independent groups, active lease,
  resized volume size, read bounds, operator create/delete/PVC clone, and
  replicated group sequence.
- Phase 4 autopilot (`tests/autopilot_tests.rs`, 14 tests):
  CRD camelCase/snake_case parsing and defaults, invalid field/rule rejection,
  metric/operator/action validation, selector matching, condition boundaries,
  volume/pool snapshots and metric maps, supported metric registry, action
  planning, cooldown windows, bounded audit history/filtering, engine rule
  evaluation for expandVolume/addReplica/expandPool/alert, disabled rules and
  unmatched conditions.
- Phase 4 safety (`tests/autopilot_safety_tests.rs`, 13 tests):
  opt-in config defaults, safety policy defaults/validation, global and
  rule-level size/replica limits, dry-run engine/rule overrides, pending
  approval, retry/backoff and exhausted retries, repeated-failure alert
  metrics and success reset, cooldown skips, max-actions-per-cycle cap,
  invalid action parameters, manual execution/approval/error paths.
- Phase 4 metrics (`tests/metrics_tests.rs`, 8 tests): volume/pool metric
  collection, query filters and unknown metrics, `GetMetrics` and node
  metrics RPCs, metric store replace/upsert/clear semantics, enhanced
  Prometheus families, HTTP provider `/status`, `/audit`, `/metrics`, missing
  provider `503` and provider error `500`.
- Phase 4 CLI (`tests/cli_tests.rs`, 10 tests): parameter parsing, byte and
  timestamp formatting, JSON/table rendering for status/metrics/autopilot,
  manual dry-run/approval execution, gRPC round-trip, auth enforcement, real
  `ksp` binary invocations and connection error handling.
- Phase 4 end-to-end (`tests/autopilot_e2e.rs`, 3 tests): auto-expand plus
  HTTP/CLI visibility, replica auto-add plus pool alert with real agents, and
  dry-run with no state change plus audit/status/metrics assertions.

## Known gaps and limitations

1. Pod I/O is local through the loop device by default and is not replicated.
   `KSP_DATA_PATH=nbd` implements the Phase 2 replicated NBD data path with
   leases, per-write sequences, committed-sequence quorum reads, CSI lease
   validation and device cleanup, but real kernel NBD attachment and Kind CSI
   validation are still not done. See `docs/PHASE2_IMPLEMENTATION.md`.
2. Snapshot, clone and group snapshot features are opt-in through
   `KSP_ENABLE_SNAPSHOTS` (default false) and return `UNIMPLEMENTED` or
   `FailedPrecondition` while disabled. Online resize is always available.
3. Single active control plane. No consensus metadata. Running two controllers
   against the same state file is unsafe.
4. No raw block volume support and no `ControllerModifyVolume`.
   `ControllerExpandVolume`/`NodeExpandVolume` work for online resize, but
   online expansion of an NBD-exported volume is rejected. Group snapshots use
   the maximum per-volume quorum committed sequence, not a cross-volume
   transaction; cleanup on failure is best effort.
5. Source volume deletion materializes and removes engine snapshots, but
   retained control-plane snapshot metadata can leave agent snapshot files
   behind because target resolution requires the source volume.
6. Operator polls the API server; it does not use a watch-based controller.
   It reconciles snapshot/group CRDs and exposes `reconcile_pvc_clone`, but does
   not watch PVCs or auto-provision clones. Deploy manifests do not include
   upstream CSI sidecars. Phase 3 CRDs/RBAC and CSI behavior were not exercised
   in Kind in this pass.
7. Loop-device mounting requires root, host `/dev`, and
   `KSP_ENABLE_LOOP_MOUNTS=true`. It was not exercised on a live node in Kind.
8. Real physical disks are discovered read-only. Automatic disk partitioning
   or formatting is not implemented by design.
9. Shared token auth only; no mTLS or per-node identity.
10. Autopilot rules, cooldowns, failure counters, audit history and metric
    samples are in memory; a controller restart loses them (the operator
    re-applies rules on the next poll). `expandPool` is logical control-plane
    capacity accounting, not physical device provisioning. Approval is a
    CLI/audit workflow with no admission webhook or approval service. There is
    no leader election, so multiple controllers can evaluate the same rules.
    Retries have no cross-restart idempotency key and use `tokio::time::sleep`
    in the evaluation loop. Kind/privileged validation was not run for
    autopilot actions or enhanced HTTP/metrics endpoints.
11. Pre-existing timing-sensitive tests (`controlplane_flow` offline rebuild
    and `replication_correctness` rebuild source selection) were observed to
    fail once under heavy parallel host load and passed standalone and in the
    final full run; Phase 4 does not share their code path.
