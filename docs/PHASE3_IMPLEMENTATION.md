# Phase 3 implementation report (Snapshots, Clones, Online Resize, Group Snapshots)

Status: implemented, formatted and tested on 2026-12-18.

Scope: Step 3.1 snapshots, Step 3.2 writable clones, Step 3.3 online resize
and Step 3.4 consistent group snapshots. Snapshot, clone and group snapshot
features are opt-in through `enable_snapshots` (`KSP_ENABLE_SNAPSHOTS`); online
resize is always available. The existing 272 tests are preserved and 95 new
Phase 3 tests were added, for 367 tests total.

## 0. Summary

What is implemented:

- Metadata-only copy-on-write (CoW) snapshots with lazy per-extent copies,
  reference counts, journal persistence and periodic scrub diagnostics.
- Two-phase replicated snapshots: quorum committed-sequence lookup, prepare on
  all replica targets, commit on all targets, best-effort abort on failure and
  control-plane metadata only after agent commit succeeds.
- Writable clones created from committed snapshots on the source volume's
  healthy replica nodes. Clones share extents initially and materialize
  extents lazily on reads/writes; deleting the source snapshot materializes
  clone extents first.
- Increase-only online resize at 4096-byte engine alignment (1 MiB at the
  control-plane/CSI boundary), serialized against in-flight writes, replicated
  in parallel across available replicas, with rollback of already-grown
  replicas on failure and allowed while a lease is active.
- Group snapshots of multiple volumes at one shared committed sequence using
  prepare-all then commit-all semantics, aborting and deleting all prepared
  snapshots if any volume fails.
- CSI Controller snapshot RPCs, snapshot-source CreateVolume clones, controller
  capabilities advertised only when snapshots are enabled, ControllerExpandVolume
  and NodeExpandVolume support.
- Operator CRD resources/reconcilers for `VolumeSnapshot` and
  `VolumeGroupSnapshot`, finalizers/status mirroring and a PVC clone helper.
- Prometheus metric names for snapshot operations and reference-count anomaly
  increments when the periodic scrub finds mismatches.

## 1. Files created or modified, with line counts and key lines

Line numbers are from the final formatted tree after this change.

### New files

| File | Lines | Contents |
| --- | ---: | --- |
| `src/engine/scrub.rs` | 16 | `scrub_pool_refcounts` wrapper over engine scrub (1-16). |
| `tests/snapshot_tests.rs` | 813 | 24 snapshot, CoW, refcount, replication, CSI and benchmark tests. |
| `tests/clone_tests.rs` | 693 | 24 clone, independence, snapshot-delete and CSI clone tests. |
| `tests/resize_tests.rs` | 769 | 25 engine/control-plane/CSI online resize tests. |
| `tests/group_snapshot_tests.rs` | 982 | 22 group snapshot, abort, persistence and operator tests. |
| `docs/PHASE3_IMPLEMENTATION.md` | 757 | Phase 3 report with decisions, tests, benchmark and full test output. |

### Modified files

| File | Lines | Phase 3 change |
| --- | ---: | --- |
| `src/core/config.rs` | 479 | `enable_snapshots` and `snapshot_scrub_interval_ms` fields (113-116), defaults (203-204), `KSP_ENABLE_SNAPSHOTS` / `KSP_SNAPSHOT_SCRUB_INTERVAL_MS` parsing (301-306), positive interval validation (344-348). |
| `src/engine/metadata.rs` | 987 | `VolumeMeta` clone fields (42-56), `SnapshotMeta` (59-76), `PoolMetadata.snapshots`/`refcounts` (102-117), `rebuild_refcounts`/`used_extents`/`free_extents` (127-163), journal records `ExpandVolume`/`RollbackExpand`/snapshot/clone variants (180-257), apply/replay logic (318-551). |
| `src/engine/pool.rs` | 2422 | Resize `RwLock` (204-211), `expand_volume`/`rollback_expand_volume` (566-684), CoW write planning/copies (854-1015), snapshot/clone methods (1284-1570), materialization (1750-1875), refcount scrub (1877-1925). |
| `src/engine/mod.rs` | 13 | Exports `scrub` and `RefcountScrubReport`. |
| `src/controlplane/state.rs` | 289 | Persistent `snapshots` (37), `snapshot_groups` (40), `clone_sources` (43), `SnapshotInfo`/`SnapshotGroup` types (47-78). |
| `src/controlplane/cluster.rs` | 1946 | `expand_volume` (453-612), snapshots enabled gate (618-625), `create_snapshot` (629-712), `delete_snapshot` (714-749), `list_snapshots` (751-760), `create_clone` (764-902), `create_group_snapshot` (907-1072), `delete_group_snapshot` (1074-1095), replica target resolution (1438). |
| `src/controlplane/api.rs` | 495 | `ControlApi` snapshot/clone/group defaults (56-103), control-plane implementations (188-240) and gRPC client forwarding (410-480). |
| `src/controlplane/server.rs` | 414 | gRPC handlers for snapshot create/delete/list, clone, group snapshot create/delete with auth (311-399), expand handler (127). |
| `src/controlplane/convert.rs` | 142 | `snapshot_to_proto` (80) and `snapshot_group_to_proto` (93). |
| `src/controlplane/mod.rs` | 14 | Re-exports snapshot state types. |
| `src/replication/coordinator.rs` | 1017 | `prepare_snapshot` (411-438), `commit_snapshot` (441-463), `delete_snapshot` (466-488), `read_snapshot` (491-515), `committed_sequence` quorum vote (642-698). |
| `src/agent/service.rs` | 1243 | Expand/rollback replica handlers (194-260), prepare/commit/delete/read snapshot and clone handlers (537-650). |
| `src/agent/api.rs` | 536 | `AgentApi` snapshot/expand/clone defaults (41-106), in-process implementations (157-270), gRPC client implementations (379-529). |
| `src/csi/controller.rs` | 1102 | Snapshot-source CreateVolume clone and expansion (197-258), conditional snapshot capabilities (533-570), `controller_expand_volume` (570-592), snapshot RPCs (622-733). |
| `src/operator/crds.rs` | 182 | `VolumeSnapshot` / `VolumeGroupSnapshot` resources (29-39), typed specs (43-78). |
| `src/operator/reconciler.rs` | 1005 | `reconcile_snapshot` (200-239), `reconcile_group_snapshot` (241-273), `reconcile_pvc_clone` (275-285), snapshot/group polling passes (354-360, 585-690). |
| `src/operator/mod.rs` | 11 | Re-exports new CRD types/resources. |
| `src/main.rs` | 524 | Periodic refcount scrub when `enable_snapshots` is true (178-207), control plane config forwarding (343). |
| `src/observability/http.rs` | 155 | `ksp_refcount_anomalies_total` and `ksp_snapshot_ops_total` metric names (105-106). |
| `proto/ksp.proto` | 541 | Snapshot agent RPCs (184-249), SnapshotInfo/SnapshotGroup messages and control-plane RPCs (463-539), ExpandVolume RPC (523). |
| `deploy/crds/crds.yaml` | 232 | Added `VolumeSnapshot` (163-189) and `VolumeGroupSnapshot` (190-232) CRDs. |
| `deploy/rbac.yaml` | 54 | RBAC for new CRDs and status subresources (18-28). |
| `tests/controlplane_flow.rs` | 422 | Renamed unused test binding to `_dir` to clear a warning without changing tests. |
| `docs/ARCHITECTURE.md` | 217 | Added Phase 3 data services, CSI flow updates and limits. |
| `docs/IMPLEMENTATION_STATUS.md` | 146 | Updated component status, Phase 3 tests, benchmark and gaps. |
| `docs/ROADMAP.md` | 85 | Added Phase 12 data services and refreshed CSI/operator/next steps. |
| `docs/DECISIONS.md` | 103 | Updated D9 and added D11-D14 for snapshots, clones and resize. |
| `README.md` | 76 | Added Phase 3 report link, snapshot env vars and limits. |

### Verified existing support without requiring Phase 3 changes

| File | Lines | Verification |
| --- | ---: | --- |
| `src/csi/node.rs` | 1075 | `do_expand` (406-435), `node_expand_volume` (546-559) and `EXPAND_VOLUME` node capability (576); rejects expansion of an exported NBD device (412-420). |
| `src/csi/node_mount.rs` | 586 | Filesystem growth via fixed-argument `resize2fs`/`xfs_growfs` (412-428, 519-530). |
| `src/core/domain.rs` | 519 | Existing volume spec validation (`size_bytes` MiB-aligned, replication factor bounds). |

## 2. Architecture decisions

### AD-1: Opt-in data services and no-overhead fast path

`enable_snapshots` defaults to `false`. Control-plane snapshot, clone and group
snapshot entry points call `ensure_snapshots_enabled`, and CSI maps the
disabled `FailedPrecondition` to `UNIMPLEMENTED` for compatibility. Online
resize does not depend on the flag.

The engine keeps a per-volume `VolumeSnapshotState` containing snapshot ids and
a `safe_extents` cache. When a volume has no snapshots, `write_locked` skips
CoW planning entirely and behaves like the Phase 2 fast path. Once snapshots
exist, only extents not marked safe are scanned, and snapshots whose extent
has already been copied are skipped.

### AD-2: Copy-on-write snapshots and atomic reference counts

A snapshot records the source volume's logical-to-physical extent map and size
in metadata (plus a sparse data file and CRC sidecar). On the first write to a
shared extent, the engine copies the extent's current contents into the
snapshot's own files, records `CopySnapshotExtent`, relocates the volume's
logical extent to a newly allocated physical extent, and records
`AllocateExtent`. Snapshot reads fall back to the source volume for extents not
yet copied. Reference counts are rebuilt from the authoritative extent maps on
each applied journal record and on reopen; scrub compares persisted counts with
derived counts and reports missing/unreferenced entries without mutating data.

### AD-3: Two-phase replicated snapshots

The control plane obtains the committed sequence by quorum vote of replica
status at the volume epoch, then runs `prepare_snapshot` on all replica targets.
Only after quorum prepare does it run `commit_snapshot`; on prepare or commit
quorum failure it attempts best-effort `delete_snapshot` on the targets and
returns `Unavailable`. Control-plane `SnapshotInfo` is persisted only after
commit succeeds; a persistence failure rolls back by deleting agent snapshots.
Prepared-but-uncommitted snapshots are not readable by the engine.

### AD-4: Lazy clone materialization

`create_clone` creates a volume on the source volume's available Ready replica
nodes with the snapshot's extent map and `source_snapshot` set. Reads/writes of
unmaterialized extents first copy the extent from the snapshot's effective
contents into the clone's own files and record `MaterializeCloneExtent`.
Deleting the source snapshot iterates all clones sourced from it and
materializes every snapshot extent first, so clones remain independent.
Deleting a volume materializes its snapshots before removing volume files. The
CSI controller can expand a clone when the request asks for a larger size.

### AD-5: Online resize serialization, replication and rollback

The engine wraps writes and versioned writes with a shared `RwLock` read guard
and resize/rollback with an exclusive write guard. Sizes must be positive
4096-byte multiples at the engine; the control plane and CSI require positive
1 MiB multiples (stricter than 4096) and reject shrink. The control plane
checks capacity on every replica node, allocates a new epoch, expands available
replicas in parallel, and if any replica fails, invokes
`rollback_expand_replica` on already-grown replicas, records the error/epoch and
returns failure. Expansion is allowed while a lease is active; advancing the
epoch fences future writes until the replica epoch is updated.

### AD-6: Consistent group snapshots

`create_group_snapshot` validates non-empty unique volume ids, checks
idempotency by group name, obtains each volume's quorum committed sequence,
and uses the maximum sequence as the shared `group_seq`. It prepares all
volumes first (aborting and deleting all prepared snapshots on any prepare
failure), then commits all volumes (deleting all snapshots on any commit
failure), and only then persists the group and per-volume `SnapshotInfo` with
the shared sequence and `group_id`. `delete_group_snapshot` deletes every member
snapshot and then removes the group.

### AD-7: CSI and operator integration

CSI `CreateVolume` accepts a snapshot content source, creates a clone, and
expands it if the requested capacity is larger. CSI snapshot RPCs implement
create/delete/list with pagination and map disabled snapshots to
`UNIMPLEMENTED`. Controller capabilities include `CREATE_DELETE_SNAPSHOT` and
`LIST_SNAPSHOTS` only when the snapshot probe succeeds. The operator CRDs and
polling loop now include `VolumeSnapshot` and `VolumeGroupSnapshot` with
finalizer handling and status mirroring; `reconcile_pvc_clone` remains a helper
that can be called by a provisioner or tests.

## 3. Tests

### Existing vs new breakdown

| Test binary | Existing | New Phase 3 | Total |
| --- | ---: | ---: | ---: |
| Library unit tests (`src/lib.rs`) | 185 | 0 | 185 |
| `tests/clone_tests.rs` | 0 | 24 | 24 |
| `tests/controlplane_flow.rs` | 3 | 0 | 3 |
| `tests/e2e_failure_recovery.rs` | 8 | 0 | 8 |
| `tests/failure_domain_placement.rs` | 14 | 0 | 14 |
| `tests/fencing_enforcement.rs` | 16 | 0 | 16 |
| `tests/group_snapshot_tests.rs` | 0 | 22 | 22 |
| `tests/nbd_data_path.rs` | 6 | 0 | 6 |
| `tests/replication_correctness.rs` | 40 | 0 | 40 |
| `tests/resize_tests.rs` | 0 | 25 | 25 |
| `tests/snapshot_tests.rs` | 0 | 24 | 24 |
| Binary unit tests (`src/main.rs`) | 0 | 0 | 0 |
| **Total** | **272** | **95** | **367** |

All 367 tests pass; 0 failed. `cargo fmt --check` exits 0 with no diff.
Compiler warnings are zero after removing the unused import/helpers and
renaming one unused test binding.

### Coverage summary

- `snapshot_tests.rs` (24): point-in-time capture, CoW after writes, repeated
  CoW idempotency, sparse extents, multiple snapshots/refcounts, delete frees
  extents and is idempotent, source volume delete survival, reopen recovery,
  prepare/commit visibility, idempotency/conflicts, corruption detection,
  scrub anomalies, replicated snapshot/delete, disabled feature rejection, CSI
  lifecycle/list pagination, control-plane restart, gRPC API round trip and
  write-latency benchmark.
- `clone_tests.rs` (24): clone reads, shared extents, independent writes,
  source snapshot deletion with unmodified/modified clones, clone deletion,
  multiple clones, sparse clone data, clone after source volume delete, reopen
  persistence, validation/idempotency, refcount cleanliness, replicated clone
  creation/independence/delete, capacity errors, duplicate-name conflict,
  disabled feature rejection, CSI snapshot-source create/expand/errors and
  failure isolation.
- `resize_tests.rs` (25): engine expansion data retention, shrink/alignment
  rejection, rollback, out-of-space atomicity, reopen, concurrent writes,
  snapshot preservation, scrub cleanliness, replicated expansion, capacity
  failure, single-replica failure rollback, active lease allowed, active
  replicated writes, snapshot+resize, CSI controller expand, persistence,
  missing volume, flag independence, sparse allocation, monotonic epochs and
  idempotent same-size resize.
- `group_snapshot_tests.rs` (22): multi-volume shared sequence, unchanged data
  after writes, per-volume isolation, delete-group cleanup, one prepare failure
  tolerated, prepare/commit failure abort, idempotency, disabled rejection,
  validation, single volume/delete missing, restart persistence, data after
  writes, clone after group delete, independent groups, active lease allowed,
  resized volume size, read bounds, operator create/delete/PVC clone, and
  replicated group sequence.

## 4. Performance analysis

Benchmark command:

```bash
cargo test --test snapshot_tests write_latency_benchmark_zero_one_ten_snapshots -- --nocapture
```

Observed result:

```text
write latency benchmark (minimum): baseline 49.6us, 1 snapshot 50.7us (1.02x), 10 snapshots 50.4us (1.02x)
```

Analysis:

- The benchmark runs 2500 interleaved writes per engine and takes the minimum
  observed per-write latency to reduce host scheduling noise.
- Zero snapshots takes the engine fast path: no snapshot-state CoW scan is
  performed.
- One and ten snapshots both measured about 1.02x the baseline (2% difference),
  within the required 5% ceiling. The first write to a newly shared extent does
  an actual extent copy; subsequent writes to the same extent hit the
  `safe_extents` cache, so steady-state overhead is limited to the cache check.
- These are debug-build, single-host measurements, not production throughput
  numbers. The first-write copy of a full 4 MiB extent is a synchronous spike
  that is amortized and intentionally not hidden by the benchmark.

## 5. Deviations, issues and limits

1. **Granularity:** The engine accepts 4096-byte-aligned expansion, but the
   control plane and CSI enforce 1 MiB multiples (existing validation and new
   tests reject non-MiB sizes). This is stricter than the 4096-byte minimum.
2. **Online expansion boundaries:** Expansion is increase-only and tested for
   the loop-backed path. `NodeExpandVolume` rejects expansion of an
   NBD-exported volume until NBD resize support is implemented. Control-plane
   expand only expands currently available replicas; rollback is best effort if
   an agent becomes unreachable during rollback.
3. **Group snapshot sequence:** There is no global distributed sequence across
   volumes. The group uses the maximum per-volume quorum committed sequence as
   its shared `committed_seq`; prepare/commit loops are sequential across
   volumes and failure cleanup is best effort, not a cross-node transaction.
4. **Scrub behavior:** Periodic scrub reports reference-count mismatches and
   increments `ksp_refcount_anomalies_total`; it does not mutate metadata to
   repair mismatches (reopen/replay rebuilds counts from the authoritative
   extent maps).
5. **First-write copy cost:** CoW copies whole 4 MiB extents synchronously on
   first write after a snapshot; this is correct but can produce latency
   spikes not represented by the steady-state minimum benchmark.
6. **Snapshot deletion after source volume deletion:** The control plane keeps
   snapshot metadata after a source volume is deleted (the engine materializes
   snapshots before removing volume files). Because target resolution requires
   the source volume, a later control-plane snapshot delete may remove metadata
   without reaching the agents, leaving agent snapshot files behind. This path
   is not covered by the Phase 3 tests and is a known cleanup gap.
7. **Operator scope:** The operator polls new snapshot/group CRDs and mirrors
   status, and exposes `reconcile_pvc_clone`; it does not watch PVCs or
   automatically provision clones. `ControllerModifyVolume` and raw block
   volumes remain `UNIMPLEMENTED`.
8. **Validation scope:** No live Kind validation was run for CRT snapshots,
   group snapshots, resize or CSI sidecars in this pass; validation is unit and
   integration tests with in-process/fake transports. NBD kernel attachment
   remains unvalidated from Phase 2.

## 6. Blockers

None for the implemented Phase 3 test scope. Remaining work is follow-up:
NBD online expansion, Kind/privileged CSI validation, PVC watch integration in
the operator, and cleanup semantics for snapshots after source volume deletion.

## 7. Commands run

```bash
# in WSL Ubuntu at /home/amir/kubernetes-storage
cargo fmt --check
cargo test --all-targets
cargo test --test snapshot_tests write_latency_benchmark_zero_one_ten_snapshots -- --nocapture
```

## 8. Full test output

```text
   Compiling kubernetes-storage v0.1.0 (/home/amir/kubernetes-storage)
    Finished `test` profile [unoptimized + debuginfo] target(s) in 3m 10s
     Running unittests src/lib.rs (target/debug/build/kubernetes-storage/d3815e94b09d8c8c/out/kubernetes_storage-d3815e94b09d8c8c)

running 185 tests
test agent::auth::tests::allows_pool_scoped_targets ... ok
test agent::auth::tests::destructive_classification ... ok
test agent::auth::tests::mount_operations_require_explicit_policy ... ok
test agent::auth::tests::token_authentication_is_enforced ... ok
test agent::auth::tests::rejects_raw_device_targets ... ok
test agent::service::tests::stale_epoch_writes_are_rejected ... ok
test agent::service::tests::checksum_errors_are_counted ... ok
test agent::auth::tests::rejects_paths_outside_pool_root_and_traversal ... ok
test agent::service::tests::expand_replica_grows_volume ... ok
test agent::service::tests::create_write_read_delete_replica ... ok
test controlplane::scheduler::tests::honours_allowed_and_excluded_nodes ... ok
test controlplane::scheduler::tests::falls_back_when_a_domain_cannot_be_satisfied ... ok
test controlplane::scheduler::tests::places_each_replica_on_a_distinct_node ... ok
test controlplane::scheduler::tests::skips_not_ready_and_insufficient_capacity_nodes ... ok
test controlplane::scheduler::tests::spreads_replicas_across_failure_domains ... ok
test controlplane::state::tests::epoch_counter_is_monotonic ... ok
test controlplane::scheduler::tests::prefers_nodes_with_more_free_space ... ok
test controlplane::state::tests::corrupt_state_is_rejected ... ok
test controlplane::state::tests::truncation_is_rejected ... ok
test controlplane::state::tests::state_round_trips ... ok
test core::config::tests::config_file_round_trips_with_defaults ... ok
test core::config::tests::missing_config_file_is_an_error ... ok
test core::config::tests::nbd_defaults_are_conservative ... ok
test core::config::tests::new_config_fields_deserialize_with_defaults ... ok
test core::config::tests::data_path_parsing_is_strict ... ok
test core::domain::tests::volume_fails_below_quorum ... ok
test agent::service::tests::rejects_invalid_volume_ids_and_raw_devices ... ok
test core::domain::tests::spec_validation_rejects_bad_sizes_and_factors ... ok
test core::config::tests::default_config_is_valid ... ok
test core::domain::tests::access_mode_parsing_is_strict ... ok
test controlplane::scheduler::tests::fails_when_not_enough_nodes ... ok
test core::domain::tests::volume_is_available_when_all_replicas_healthy ... ok
test core::domain::tests::volume_is_degraded_between_quorum_and_target ... ok
test core::domain::tests::volume_without_replicas_is_pending ... ok
test core::error::tests::error_message_is_correct ... ok
test core::health::tests::health_state_round_trips_through_string ... ok
test core::error::tests::errors_map_to_grpc_codes ... ok
test core::health::tests::condition_is_stamped_with_time ... ok
test core::ids::tests::dev_path_rejects_traversal_and_non_dev_paths ... ok
test core::ids::tests::accepts_valid_volume_id ... ok
test core::ids::tests::device_name_rejects_separators ... ok
test core::ids::tests::generated_volume_ids_are_valid_and_unique ... ok
test core::ids::tests::rejects_invalid_node_id ... ok
test core::ids::tests::rejects_path_traversal_in_volume_id ... ok
test csi::controller::tests::expand_rounds_up_and_reports_growth ... ok
test csi::controller::tests::create_volume_validates_inputs_and_creates_through_control_plane ... ok
test csi::controller::tests::capacity_range_rounding ... ok
test csi::controller::tests::rejects_block_capability_and_unknown_access_mode ... ok
test csi::identity::tests::reports_plugin_info_and_capabilities ... ok
test csi::controller::tests::delete_is_idempotent_and_list_volumes_paginates ... ok
test csi::controller::tests::snapshots_and_modify_are_unimplemented ... ok
test csi::controller::tests::identity_controller_capabilities ... ok
test csi::node::tests::export_failure_does_not_touch_the_mount_backend ... ok
test csi::controller::tests::capacity_range_limit_is_enforced ... ok
test csi::node::tests::expand_rounds_capacity_up_to_mib ... ok
test csi::controller::tests::publish_requires_local_replica_and_detach_is_idempotent ... ok
test csi::node::tests::exported_stage_failure_releases_the_device ... ok
test csi::node::tests::publish_requires_staged_volume_and_reports_failures ... ok
test csi::node::tests::sync_stage_rejects_the_exporter_path ... ok
test csi::node::tests::exported_device_stage_and_unstage_release_the_device ... ok
test csi::node::tests::stage_publish_stats_unpublish_unstage_flow ... ok
test csi::node_mount::tests::header_classification_detects_known_formats ... ok
test csi::node::tests::stage_requires_local_replica_and_valid_paths ... ok
test csi::node::tests::mount_operations_need_policy_enabled ... ok
test engine::metadata::tests::corrupt_snapshot_is_rejected ... ok
test engine::metadata::tests::rejects_double_allocated_physical_extent ... ok
test engine::metadata::tests::rejects_out_of_range_physical_extent ... ok
test csi::node_mount::tests::nbd_device_validation_is_strict ... ok
test engine::metadata::tests::compaction_truncates_journal ... ok
test engine::metadata::tests::journal_replays_records_and_stops_at_corruption ... ok
test csi::node_mount::tests::device_staging_rejects_non_nbd_before_touching_the_filesystem ... ok
test csi::node::tests::exported_volume_expansion_is_rejected ... ok
test engine::metadata::tests::truncated_snapshot_is_rejected ... ok
test engine::metadata::tests::snapshot_round_trips ... ok
test engine::pool::tests::create_rejects_invalid_geometry ... ok
test engine::metadata::tests::replayed_records_older_than_snapshot_are_skipped ... ok
test engine::pool::tests::create_volume_is_idempotent_for_same_size ... ok
test engine::pool::tests::cleans_orphan_files_on_open ... ok
test engine::pool::tests::detects_corrupted_data_on_read_and_scrub ... ok
test engine::pool::tests::capacity_exhaustion_fails_atomically ... ok
test engine::pool::tests::delete_releases_extents_and_is_idempotent ... ok
test engine::pool::tests::create_write_read_round_trip ... ok
test engine::pool::tests::detects_non_zero_data_in_unwritten_block ... ok
test engine::pool::tests::content_checksum_tracks_allocated_data ... ok
test engine::pool::tests::epoch_fencing_rejects_stale_writers ... ok
test engine::pool::tests::concurrent_writes_are_serialized_safely ... ok
test engine::pool::tests::opening_non_pool_directory_fails ... ok
test engine::pool::tests::open_fails_when_volume_data_file_is_missing ... ok
test engine::pool::tests::rejects_invalid_volume_paths ... ok
test engine::pool::tests::recovers_from_torn_journal_tail ... ok
test engine::pool::tests::rejects_volume_larger_than_pool ... ok
test engine::pool::tests::expand_volume_grows_data_and_checksum_files ... ok
test kubernetes::node::tests::node_without_name_is_rejected ... ok
test kubernetes::node::tests::node_without_ready_condition_is_not_ready ... ok
test engine::pool::tests::rejects_unaligned_and_out_of_bounds_io ... ok
test kubernetes::node::tests::ready_node_is_detected_correctly ... ok
test engine::pool::tests::survives_reopen_without_compaction ... ok
test nbd::backend::tests::flush_requires_a_quorum_of_healthy_agents ... ok
test nbd::backend::tests::range_and_alignment_are_checked ... ok
test nbd::device::tests::attach_configures_device_and_drop_releases_it ... ok
test nbd::device::tests::busy_device_falls_through_to_the_next_one ... ok
test engine::pool::tests::partial_failure_does_not_leak_extents ... ok
test engine::pool::tests::survives_reopen_after_compaction_and_new_writes ... ok
test nbd::backend::tests::newer_epoch_is_refreshed_and_write_retried ... ok
test nbd::device::tests::invalid_spec_is_rejected_before_any_device_is_opened ... ok
test nbd::device::tests::do_it_spawn_failure_clears_the_socket ... ok
test nbd::device::tests::no_devices_is_an_error ... ok
test nbd::device::tests::configuration_failure_never_installs_the_socket ... ok
test nbd::export::tests::attach_failure_leaves_no_export ... ok
test nbd::export::tests::shutdown_all_cancels_and_releases_exports ... ok
test nbd::protocol::tests::command_and_flags_are_split_from_type ... ok
test nbd::protocol::tests::reads_clean_eof_as_none_and_partial_header_as_error ... ok
test nbd::export::tests::invalid_volume_ids_are_rejected ... ok
test nbd::protocol::tests::reply_round_trips_and_rejects_bad_magic ... ok
test nbd::backend::tests::write_and_read_are_replicated ... ok
test nbd::protocol::tests::reads_and_writes_frames_over_a_stream ... ok
test nbd::backend::tests::write_below_quorum_fails ... ok
test nbd::backend::tests::quorum_timeout_returns_timeout ... ok
test nbd::export::tests::export_is_idempotent_and_unexport_releases_the_device ... ok
test nbd::protocol::tests::request_rejects_bad_magic ... ok
test nbd::protocol::tests::request_round_trips_with_fua ... ok
test nbd::route::tests::fresh_cache_does_not_refetch ... ok
test nbd::route::tests::refresh_bypasses_a_fresh_entry ... ok
test nbd::route::tests::invalidation_forces_refetch ... ok
test nbd::route::tests::epoch_invalidation_only_removes_matching_entry ... ok
test nbd::server::tests::abrupt_disconnect_ends_the_session_cleanly ... ok
test nbd::route::tests::fetch_timeout_is_reported ... ok
test nbd::route::tests::source_error_is_not_cached ... ok
test nbd::server::tests::backend_error_is_returned_as_eio ... ok
test nbd::route::tests::mismatched_volume_id_is_rejected ... ok
test nbd::route::tests::ttl_expiry_refetches ... ok
test nbd::server::tests::oversized_write_closes_the_connection ... ok
test nbd::server::tests::request_timeout_replies_eio_and_keeps_the_session ... ok
test observability::metrics::tests::escapes_label_values_and_sanitizes_names ... ok
test observability::metrics::tests::health_state_tracks_readiness ... ok
test operator::crds::tests::missing_spec_is_an_error ... ok
test observability::metrics::tests::histogram_buckets_are_cumulative ... ok
test operator::crds::tests::resource_gvks_are_correct ... ok
test observability::metrics::tests::renders_counter_gauge_and_histogram ... ok
test operator::crds::tests::spec_defaults_apply ... ok
test operator::reconciler::tests::cluster_node_and_pool_status_are_mirrored ... ok
test operator::crds::tests::spec_round_trips ... ok
test operator::reconciler::tests::creates_volume_once_and_is_idempotent ... ok
test operator::reconciler::tests::expands_when_spec_grows ... ok
test operator::reconciler::tests::reconcile_volume_reports_control_plane_errors ... ok
test replication::coordinator::tests::quorum_calculation ... ok
test operator::reconciler::tests::operator_interval_is_stored ... ok
test operator::reconciler::tests::deletion_removes_volume_and_allows_finalizer_removal ... ok
test nbd::server::tests::write_read_flush_round_trip ... ok
test nbd::server::tests::shutdown_waits_for_an_inflight_write ... ok
test observability::http::tests::serves_metrics_and_health ... ok
test replication::lease::tests::lease_expiry_is_inclusive_at_expiry_time ... ok
test replication::lease::tests::lease_round_trips_through_proto ... ok
test replication::coordinator::tests::write_tolerates_one_failed_replica_out_of_three ... ok
test storage::discovery::mount_resolver::tests::repeated_mounts_resolve_to_same_device ... ok
test replication::coordinator::tests::stale_epoch_write_is_reported_as_fenced ... ok
test storage::discovery::mount_resolver::tests::resolves_mount_to_block_device ... ok
test replication::coordinator::tests::sync_replica_fails_when_target_is_stale_or_missing ... ok
test replication::coordinator::tests::write_fails_below_quorum ... ok
test storage::discovery::sysfs::tests::marks_mounted_device_as_in_use ... ok
test storage::discovery::mount_resolver::tests::preserves_mount_without_block_device ... ok
test replication::coordinator::tests::write_requires_quorum_and_reads_back ... ok
test storage::discovery::sysfs::tests::parses_bool_values ... ok
test storage::discovery::sysfs::tests::scans_missing_block_directory_as_error ... ok
test storage::discovery::sysfs::tests::validates_major_minor ... ok
test storage::discovery::sysfs::tests::unknown_information_stays_unknown ... ok
test storage::discovery::sysfs::tests::resolver_follows_dev_block_symlink_and_rejects_escape ... ok
test storage::discovery::sysfs::tests::resolver_finds_device_via_dev_file ... ok
test storage::discovery::sysfs::tests::removable_device_is_not_usable ... ok
test storage::discovery::sysfs::tests::zero_sized_device_is_not_usable ... ok
test replication::coordinator::tests::sync_replica_copies_and_verifies_data ... ok
test storage::discovery::sysfs::tests::discovers_disks_partitions_and_virtual_devices ... ok
test storage::filesystem::tests::iso9660_is_read_only_image ... ok
test storage::filesystem::tests::decodes_backslashes ... ok
test storage::filesystem::tests::nfs_is_shared ... ok
test storage::filesystem::tests::parses_mountinfo_correctly ... ok
test storage::filesystem::tests::ext4_is_local_candidate ... ok
test storage::filesystem::tests::decodes_spaces_in_mount_paths ... ok
test storage::discovery::tests::same_device_mounted_twice_counts_once ... ok
test storage::filesystem::tests::parses_mountinfo_with_escaped_mount_point ... ok
test storage::filesystem::tests::rejects_invalid_mountinfo ... ok
test storage::filesystem::tests::unknown_filesystem_is_other ... ok
test storage::filesystem::tests::tmpfs_is_virtual ... ok
test storage::discovery::tests::collects_inventory_and_resolves_mounts ... ok
test agent::service::tests::health_and_inventory_work ... ok

test result: ok. 185 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 3.07s

     Running unittests src/main.rs (target/debug/build/kubernetes-storage/5ad0285b43c18014/out/ksp-5ad0285b43c18014)

running 0 tests

test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s

     Running tests/clone_tests.rs (target/debug/build/kubernetes-storage/5f0f25d716548986/out/clone_tests-5f0f25d716548986)

running 24 tests
test clone_creation_is_idempotent_and_validates_inputs ... ok
test clone_initially_shares_extents_with_snapshot ... ok
test clone_of_sparse_snapshot_reads_zeros ... ok
test clone_created_after_source_volume_delete ... ok
test clone_reads_snapshot_data ... ok
test clone_state_survives_reopen_after_writes_and_snapshot_delete ... ok
test csi_snapshot_clone_rejected_when_disabled ... ok
test clone_refcounts_are_consistent_after_writes_and_deletes ... ok
test csi_create_volume_rejects_unknown_snapshot_and_volume_source ... ok
test disabled_snapshot_feature_rejects_clone ... ok
test deleting_source_snapshot_keeps_modified_clone_data ... ok
test clone_rejects_missing_snapshot_and_insufficient_capacity ... ok
test deleting_source_snapshot_keeps_unmodified_clone_data ... ok
test deleting_clone_keeps_snapshot_data ... ok
test clone_rejects_duplicate_name_with_different_snapshot ... ok
test csi_create_volume_from_snapshot_can_expand_larger_request ... ok
test subsequent_clone_writes_modify_only_the_clone ... ok
test multiple_clones_are_independent ... ok
test write_to_clone_does_not_change_snapshot_or_source ... ok
test health_after_clone_failures_keeps_original_volume_readable ... ok
test csi_create_volume_from_snapshot_creates_clone ... ok
test replicated_clone_writes_are_independent_of_source_and_snapshot ... ok
test replicated_clone_survives_source_snapshot_delete ... ok
test replicated_clone_has_all_replicas_with_snapshot_data ... ok

test result: ok. 24 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.22s

     Running tests/controlplane_flow.rs (target/debug/build/kubernetes-storage/35cc3881d67252a3/out/controlplane_flow-35cc3881d67252a3)

running 3 tests
test create_is_atomic_when_a_node_agent_is_missing ... ok
test create_write_read_persist_delete_across_three_nodes ... ok
test offline_node_replica_is_rebuilt_with_data ... ok

test result: ok. 3 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.20s

     Running tests/e2e_failure_recovery.rs (target/debug/build/kubernetes-storage/0ce1631a755718f0/out/e2e_failure_recovery-0ce1631a755718f0)

running 8 tests
test quorum_read_after_failure_returns_committed_data_without_stale ... ok
test volume_creation_places_replicas_across_domains_and_nbd_replicates ... ok
test quorum_loss_returns_eio_for_writes_and_reads ... ok
test node_failure_is_detected_and_volume_stays_available ... ok
test node_return_is_detected_by_heartbeat ... ok
test lease_renewal_keeps_owner_writable_past_ttl ... ok
test lease_transfer_after_owner_failure_fences_old_owner ... ok
test failed_node_returns_and_replica_rebuilds_with_fence_and_sequence ... ok

test result: ok. 8 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.22s

     Running tests/failure_domain_placement.rs (target/debug/build/kubernetes-storage/c29b717413d91e2c/out/failure_domain_placement-c29b717413d91e2c)

running 14 tests
test empty_failure_domains_fall_back_to_node_id ... ok
test explicit_failure_domains_are_exposed ... ok
test placement_falls_back_when_racks_are_insufficient ... ok
test placement_falls_back_when_zones_are_insufficient ... ok
test placement_ignores_not_ready_nodes_in_domains ... ok
test placement_keeps_node_anti_affinity_when_domains_match ... ok
test placement_spreads_replicas_across_distinct_availability_zones ... ok
test placement_spreads_replicas_across_distinct_racks ... ok
test placement_honours_allowed_nodes_with_domains ... ok
test placement_spreads_replicas_across_distinct_hosts ... ok
test placement_prefers_free_space_within_zone_constraints ... ok
test register_node_persists_and_reports_failure_domains ... ok
test create_volume_places_replicas_across_availability_zones ... ok
test rebuild_places_replacement_in_a_different_failure_domain ... ok

test result: ok. 14 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.12s

     Running tests/fencing_enforcement.rs (target/debug/build/kubernetes-storage/adaa5fb7fabbd7ac/out/fencing_enforcement-adaa5fb7fabbd7ac)

running 16 tests
test agent_rejects_write_with_invalid_fencing_token ... ok
test agent_rejects_read_with_future_epoch ... ok
test agent_rejects_write_with_stale_epoch ... ok
test agent_rejects_write_with_wrong_lease_id ... ok
test agent_rejects_read_with_stale_epoch ... ok
test agent_rejects_read_with_invalid_fencing_token ... ok
test lease_release_fences_old_token_on_agent ... ok
test agent_accepts_read_with_valid_lease_and_epoch ... ok
test stage_without_validator_keeps_legacy_behavior ... ok
test node_stage_succeeds_with_valid_lease ... ok
test node_stage_requires_a_lease ... ok
test second_pod_target_on_the_same_node_is_rejected ... ok
test node_stage_rejects_lease_held_by_another_node ... ok
test lease_token_propagates_from_control_plane_to_agent ... ok
test two_nodes_cannot_stage_the_same_volume_simultaneously ... ok
test node_stage_rejects_expired_lease ... ok

test result: ok. 16 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.08s

     Running tests/group_snapshot_tests.rs (target/debug/build/kubernetes-storage/a89a69192228e1bb/out/group_snapshot_tests-a89a69192228e1bb)

running 22 tests
test group_snapshot_aborts_all_on_commit_failure ... ok
test group_snapshot_disabled_feature_rejects_creation ... ok
test group_snapshot_aborts_all_on_prepare_failure ... ok
test delete_group_snapshot_removes_all_snapshots_and_agent_files ... ok
test group_snapshot_after_data_writes_has_same_sequence_and_old_data ... ok
test group_snapshot_creates_snapshots_for_three_volumes_at_same_sequence ... ok
test group_snapshot_allowed_while_lease_is_active ... ok
test group_snapshot_data_is_unchanged_after_volume_writes ... ok
test group_snapshot_is_idempotent_by_name ... ok
test group_snapshot_single_volume_and_delete_missing_group ... ok
test group_snapshot_after_volume_expand_uses_new_size ... ok
test group_snapshot_persists_and_deletes_after_restart ... ok
test group_snapshot_validates_volume_list ... ok
test group_snapshot_isolation_between_volumes ... ok
test group_snapshot_requires_committed_snapshots_readable ... ok
test group_snapshot_then_clone_survives_group_delete ... ok
test group_snapshot_replicated_every_replica_holds_group_sequence ... ok
test operator_reconcile_pvc_clone_creates_independent_volume ... ok
test group_snapshot_succeeds_with_one_prepare_failure_on_replicated_volume ... ok
test operator_reconcile_group_snapshot_creates_and_deletes ... ok
test operator_reconcile_snapshot_creates_and_deletes ... ok
test multiple_group_snapshots_are_independent ... ok

test result: ok. 22 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 1.18s

     Running tests/nbd_data_path.rs (target/debug/build/kubernetes-storage/b2db725e0cf4657a/out/nbd_data_path-b2db725e0cf4657a)

running 6 tests
test nbd_abrupt_disconnect_cleans_up_the_session ... ok
test nbd_flush_below_quorum_returns_eio ... ok
test nbd_write_below_quorum_returns_eio ... ok
test nbd_uses_control_plane_route_and_replicates ... ok
test nbd_write_read_flush_replicates_to_all_nodes ... ok
test nbd_refreshes_route_after_epoch_change_and_retries ... ok

test result: ok. 6 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.08s

     Running tests/replication_correctness.rs (target/debug/build/kubernetes-storage/6bdcc0212e37dd4b/out/replication_correctness-6bdcc0212e37dd4b)

running 40 tests
test duplicate_sequence_with_same_request_is_idempotent ... ok
test duplicate_sequence_with_different_request_is_rejected ... ok
test conflicting_lease_identity_at_same_epoch_is_rejected ... ok
test lease_install_at_higher_epoch_fences_old_writer ... ok
test acquire_lease_grants_and_bumps_epoch ... ok
test acquire_lease_is_idempotent_for_same_request ... ok
test lease_renew_extends_expiry_and_checks_identity ... ok
test lease_install_requires_quorum ... ok
test expired_lease_cannot_be_renewed ... ok
test leased_nbd_backend_writes_sequences_and_reads_quorum ... ok
test out_of_order_sequence_is_rejected ... ok
test committed_sequence_requires_quorum_agreement ... ok
test lease_expiry_allows_new_owner_at_higher_epoch ... ok
test quorum_read_rejects_wrong_epoch ... ok
test quorum_read_returns_majority_data ... ok
test quorum_read_rejects_stale_applied_sequence ... ok
test rebuild_is_refused_while_lease_is_active ... ok
test leased_nbd_backend_returns_eio_after_lease_expiry ... ok
test quorum_read_rejects_divergent_data ... ok
test rebuild_aborts_without_committed_sequence_quorum ... ok
test release_lease_allows_new_owner_at_higher_epoch ... ok
test sequence_and_lease_survive_engine_reopen ... ok
test stale_epoch_versioned_write_is_rejected ... ok
test stale_lease_epoch_is_rejected ... ok
test versioned_read_rejects_stale_and_future_epochs ... ok
test set_lease_replicas_installs_on_all_targets ... ok
test versioned_read_returns_epoch_and_applied_sequence ... ok
test second_node_cannot_acquire_active_lease ... ok
test versioned_write_requires_an_installed_lease ... ok
test leased_nbd_backend_renews_lease_while_active ... ok
test versioned_write_below_quorum_fails ... ok
test wrong_fencing_token_is_rejected_on_write_and_read ... ok
test wrong_owner_or_lease_id_is_rejected ... ok
test rebuild_aborts_when_fence_quorum_fails ... ok
test old_owner_cannot_write_after_lease_transfer ... ok
test versioned_write_reports_out_of_order_replica ... ok
test versioned_writes_advance_sequence_in_order ... ok
test versioned_write_requires_quorum_and_advances_sequence ... ok
test versioned_write_reports_stale_epoch_replicas ... ok
test rebuild_sources_from_fence_acked_replica_at_committed_sequence ... ok

test result: ok. 40 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.47s

     Running tests/resize_tests.rs (target/debug/build/kubernetes-storage/177e780f0192023c/out/resize_tests-177e780f0192023c)

running 25 tests
test expand_engine_rejects_shrink_and_bad_sizes ... ok
test expand_engine_is_atomic_when_out_of_space ... ok
test csi_expand_unknown_volume_returns_not_found ... ok
test expand_engine_volume_keeps_data_and_allows_new_writes ... ok
test expand_sparse_volume_does_not_allocate_extents ... ok
test expand_volume_epoch_increases_monotonically ... ok
test expand_engine_rollback_restores_original_size_and_data ... ok
test csi_controller_expand_updates_replicated_volume ... ok
test expanded_volume_survives_reopen ... ok
test resize_does_not_require_or_drop_a_snapshot_feature_flag ... ok
test resize_missing_volume_is_not_found ... ok
test resize_fails_when_capacity_is_insufficient ... ok
test resize_keeps_existing_snapshots_at_original_size ... ok
test concurrent_writes_and_online_resize_do_not_lose_data ... ok
test expand_with_multiple_snapshots_preserves_all_snapshots ... ok
test resize_is_allowed_while_a_lease_is_active ... ok
test resize_persists_across_control_plane_restart ... ok
test resize_preserves_refcount_scrub_cleanliness ... ok
test resize_rejects_shrink_and_non_mib_sizes ... ok
test resize_same_size_is_idempotent_and_keeps_epoch ... ok
test rollback_expand_unknown_volume_errors ... ok
test replicated_resize_with_snapshot_preserves_snapshot ... ok
test resize_with_active_replicated_writes_keeps_data_intact ... ok
test resize_rolls_back_all_replicas_when_one_fails ... ok
test resize_volume_with_replication_grows_all_replicas ... ok

test result: ok. 25 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.20s

     Running tests/snapshot_tests.rs (target/debug/build/kubernetes-storage/3e0437d89e31837c/out/snapshot_tests-3e0437d89e31837c)

running 24 tests
test delete_snapshot_is_idempotent_and_read_fails_after_delete ... ok
test delete_snapshot_frees_unreferenced_extents ... ok
test cow_allocates_new_extent_and_keeps_snapshot_reference ... ok
test corrupt_snapshot_extent_is_detected_on_read ... ok
test prepared_snapshot_is_not_readable_until_committed ... ok
test disabled_snapshots_are_rejected_but_volume_io_keeps_working ... ok
test refcount_scrub_reports_clean_and_detects_injected_anomalies ... ok
test repeated_cow_writes_do_not_copy_the_same_extent_twice ... ok
test control_plane_snapshot_rejects_missing_volume ... ok
test snapshot_and_cow_state_survive_engine_reopen ... ok
test snapshot_creation_is_idempotent_and_rejects_conflicting_ids ... ok
test snapshot_captures_point_in_time_data ... ok
test multiple_snapshots_keep_separate_versions_and_refcounts ... ok
test csi_snapshot_create_list_delete_lifecycle ... ok
test sparse_extent_written_after_snapshot_reads_zero_in_snapshot ... ok
test grpc_control_plane_snapshot_round_trip_through_in_process_api ... ok
test write_after_snapshot_does_not_change_snapshot_data ... ok
test snapshot_survives_source_volume_delete ... ok
test snapshot_metadata_persists_across_control_plane_restart ... ok
test replicated_snapshot_exists_on_all_replicas_at_same_sequence ... ok
test snapshot_list_filters_by_volume_and_paginates ... ok
test snapshot_and_delete_are_replicated_to_all_replicas ... ok
test replicated_snapshot_keeps_old_data_after_copy_on_write ... ok
test write_latency_benchmark_zero_one_ten_snapshots ... ok

test result: ok. 24 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.99s



```
