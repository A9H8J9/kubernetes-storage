# Phase 2 implementation report (Steps 2.1-2.5)

> **Later update (Phase 14 LVM migration):** `KSP_DATA_PATH=nbd` is now the
> default (`src/core/config.rs`, `deploy/csi.yaml`) and the explicit
> `KSP_DATA_PATH=loop` path is the unreplicated compatibility fallback. The
> statements below about loop being the default describe the Phase 2 state when
> this report was written.

Status: implemented, formatted and tested on 2026-12-17.

Scope: Step 2.1 replicated NBD data path, Step 2.2 replication correctness,
Step 2.3 fencing enforcement, Step 2.4 failure-domain placement and Step 2.5
end-to-end failure recovery. The loop image path remains the default.
Sections 1-9 below are the Step 2.1 report. The Step 2.2-2.5 report starts at
section 10.

## 0. Plan provenance and one deviation up front

The Step 2.1 plan document was not present anywhere in the repository when this
implementation started. `docs/PHASE1_DESIGN.md` does contain the approved
Phase 2 design and its migration stages, including:

- Stage 2: "implement NBD exporter and protocol tests. Wire it behind an
  environment flag (`KSP_DATA_PATH=loop` default ... `KSP_DATA_PATH=nbd`
  opt-in). Keep loop path available for compatibility."
- Sections 4.2-4.6: durable acknowledgement, write ordering, read rules,
  quorum failure behavior and FLUSH/FUA semantics.
- Section 6: proposed interfaces.
- Section 8: test layers and the 137-test baseline.

The implementation was therefore reconstructed from that design plus the six
clarification requirements in the approval message. This is the only material
deviation from "follow the plan exactly as written": the plan artifact itself
was missing. No requirement was dropped; the mapping is recorded in section 6.

## 1. Summary

Step 2.1 adds an opt-in replicated block data path:

```
pod filesystem -> /dev/nbdN -> Linux NBD kernel client -> socketpair
      -> NBD server (ordered requests) -> ReplicatedBlockBackend
      -> ReplicationCoordinator -> quorum of node agents -> PoolEngine
```

The control plane is consulted only to resolve a volume route (epoch, size,
replication factor, healthy replica endpoints). It is not in the per-I/O path.

What is implemented:

- Linux NBD old-style protocol codec (request/reply framing, flags, errno).
- NBD server over a socket pair with per-request timeout, EIO mapping,
  request duration/result metrics and a FLUSH barrier.
- Replication-backed backend using the existing coordinator and quorum rule.
- Route cache with TTL, explicit refresh and epoch-aware invalidation.
- Control plane `GetVolumeRoute` RPC.
- Kernel NBD device lifecycle (`NBD_SET_*`, `NBD_DO_IT`, `NBD_DISCONNECT`,
  `NBD_CLEAR_SOCK`) with leak-free guards.
- Exporter tying server, backend and `/dev/nbdN` together.
- CSI node integration behind `KSP_DATA_PATH=nbd`.
- Graceful shutdown on SIGINT/SIGTERM.
- `tests/nbd_data_path.rs` with six end-to-end NBD wire tests.

What is not implemented (deliberately deferred):

- Lease/fencing tokens in CSI (Stage 3).
- Versioned per-block sequences and committed-sequence reads (Stage 1/3 work).
- Online expansion of an exported NBD device.
- Failure-domain placement and ublk.
- A real privileged kernel NBD test.

## 2. Files changed, with line numbers

Line numbers are from the final formatted tree.

### New files

| File | Lines | Contents |
| --- | ---: | --- |
| `src/nbd/mod.rs` | 1-22 | Module exports. |
| `src/nbd/protocol.rs` | 1-285 | NBD wire codec. Request at 55, reply at 142, FUA flag at 29, advertised flags at 40. |
| `src/nbd/route.rs` | 1-545 | Route model/cache. `VolumeRoute` 37, source trait 65, `RouteCache` 75, `route` 105, `refresh` 119, `invalidate_if_epoch` 132, in-process source 206, gRPC source 257. |
| `src/nbd/backend.rs` | 1-750 | `BlockBackend` 32, errno mapping 41, `ReplicatedBlockBackend` 57, write 158, flush 214. |
| `src/nbd/server.rs` | 1-670 | `NbdServerConfig` 30, `serve_connection` 79, read handler 247, write handler 301. |
| `src/nbd/device.rs` | 1-633 | `DeviceSpec` 39, backend trait 85, `AttachedDevice` 90, `DeviceLease` 122, `PendingDevice` guard 173, Linux backend 284, discovery 433. |
| `src/nbd/export.rs` | 1-488 | `ExportedDevice` 29, config 39, `BlockExporter` 62, `NbdExporter` 74, `shutdown_all` 107, `export_inner` 131. |
| `tests/nbd_data_path.rs` | 1-533 | Wire tests at 244, 300, 325, 353, 419 and 457. |
| `docs/PHASE2_IMPLEMENTATION.md` | this file | Step 2.1 report. |

### Modified files

| File | Lines | Change |
| --- | ---: | --- |
| `Cargo.toml` | 33 | `tokio-util` now enables `rt` for `CancellationToken`. |
| `src/lib.rs` | 7 | Registers `pub mod nbd`. |
| `proto/ksp.proto` | 298-331 | `VolumeRouteReplica`, `VolumeRoute`, `GetVolumeRoute*`, RPC. |
| `src/core/config.rs` | 14-62, 77-98, 220-257, 278-301 | `DataPath` enum; NBD fields; environment parsing; duration helpers. Tests from 320. |
| `src/core/error.rs` | 32-33, 49 | Adds `AppError::Timeout`, maps to gRPC `DeadlineExceeded`. |
| `src/core/domain.rs` | 316-337 | `VolumeRouteInfo` and `VolumeRouteReplicaInfo`. |
| `src/observability/http.rs` | 96-101 | NBD metric names. |
| `src/controlplane/cluster.rs` | 683-722 | `volume_route_info`: filters available replicas on Ready nodes. |
| `src/controlplane/convert.rs` | 91-107 | `route_to_proto`. |
| `src/controlplane/server.rs` | 221-236 | `GetVolumeRoute` RPC handler with token check. |
| `src/csi/node_mount.rs` | 54-81, 219-266, 451-537 | Exported-device trait methods, header/device validation, Linux stage/unstage/expand. Tests from 536. |
| `src/csi/node.rs` | 46, 70-79, 170-258, 314-318, 363-402 | Exporter field/builder, async exported stage/unstage, expansion guard, gRPC branching. Tests from 489. |
| `src/csi/server.rs` | 15-52 | `serve_csi_with_shutdown`. |
| `src/csi/mod.rs` | 13 | Re-export of the shutdown variant. |
| `src/main.rs` | 15-19, 369-418, 422-445 | NBD exporter construction, CSI shutdown wiring, signal handling. |
| `README.md` | 13, 47-64 | Documents the opt-in flag, configuration and limits. |
| `docs/ARCHITECTURE.md` | 86-110, 127-135 | Describes loop vs NBD data-path selection and limits. |
| `docs/IMPLEMENTATION_STATUS.md` | 19, 65-68, 70-76 | Records the opt-in NBD implementation and gaps. |
| `docs/ROADMAP.md` | 28-33, 58-65 | Moves pod I/O replication from planned to partial opt-in. |

## 3. Architecture decisions

### AD-1: Old-style NBD over a private socket pair

The kernel NBD client is configured with ioctls, so it does not perform a
newstyle handshake. `LinuxNbdDeviceBackend` creates an `AF_UNIX` socket pair,
passes the kernel end to `NBD_SET_SOCK`, and hands the userspace end to the
server. This avoids a filesystem socket, a socket path to secure and clean up,
and any external NBD client exposure. The design's "local Unix socket" is
satisfied by the socket pair.

### AD-2: One ordered request stream per device

The server reads and processes one request at a time. This gives:

- deterministic write ordering per volume owner;
- a natural FLUSH barrier: every earlier write has completed;
- simple shutdown semantics: the in-flight request finishes, then the loop
  stops.

The trade-off is lower queue depth and throughput. Pipelined execution can be
added later behind the same `BlockBackend` trait after versioned sequences
exist. The design's warning about queue depth is recorded as a known limit.

### AD-3: Control plane route metadata only

`GetVolumeRoute` returns volume id, epoch, size, replication factor and the
`(node_id, replica_id, endpoint)` for replicas that are available on Ready
nodes. The NBD process builds gRPC agent clients from those endpoints and talks
to agents directly. The control plane remains out of the data path.

### AD-4: Route cache TTL plus epoch-triggered refresh

- Default TTL: 5 s (`KSP_NBD_ROUTE_CACHE_TTL_MS`).
- Default fetch timeout: 5 s (`KSP_NBD_ROUTE_FETCH_TIMEOUT_MS`).
- A cache miss or expiry fetches under a single refresh lock; another waiter
  re-checks the cache after acquiring the lock.
- A write that fails below quorum triggers `refresh()`.
- The write is retried once only when the refreshed epoch is greater than the
  epoch used for the failed attempt. A same-epoch failure is returned to the
  block layer as EIO.
- `invalidate_if_epoch` compares the cached epoch before removing, so a slow
  failure handler cannot discard a newer route.

### AD-5: Write-through durability, FLUSH as a barrier

The existing engine writes data, fsyncs it, writes and fsyncs the CRC sidecar,
then appends and fsyncs the journal before `write_blocks` returns. A replica
therefore acknowledges only after durable local state exists. FUA is parsed and
uses the same durable path. FLUSH does not need another fsync while the engine
is write-through; it waits for earlier writes (guaranteed by AD-2) and verifies
that a quorum of agents is reachable. If a write-back cache is introduced, a
per-replica `FlushBlocks` RPC must be added.

### AD-6: Timeouts and error mapping

- Quorum operations are wrapped in `quorum_timeout` (default 30 s).
- The server adds a backstop `request_timeout` (default 35 s).
- Timeout or backend failure produces reply errno `EIO` (5).
- Invalid requests produce `EINVAL` (22); permission errors `EPERM` (1);
  missing replicas `ENOENT` (2); unsupported commands `EOPNOTSUPP` (95).
- A timed-out write is **not** retried inside the backend, because it may
  already exist on a minority. The block layer sees EIO and retries the same
  offset; data writes are idempotent by offset.

### AD-7: Leak-free device lifecycle

- `PendingDevice` owns an opened `/dev/nbdN` and knows whether
  `NBD_SET_SOCK` succeeded. Its `Drop` calls `NBD_CLEAR_SOCK` if needed, on
  every early return.
- A successful attach transfers ownership to `DeviceLease`.
- `DeviceLease::drop` calls `NBD_DISCONNECT`, joins the `NBD_DO_IT` thread and
  calls `NBD_CLEAR_SOCK`; closing the file releases the kernel reference.
- The exporter moves the lease into the session task. When the session ends for
  any reason, the lease is dropped in `spawn_blocking`, so the device is
  released even without a CSI unstage call.
- `attach` tries the next device on `EBUSY`/`EAGAIN` and only returns after a
  complete successful configuration.

### AD-8: Opt-in with a compatibility default

`DataPath::Loop` remains the default and the existing CSI loop path is
untouched when no exporter is configured. With `KSP_DATA_PATH=nbd`, the CSI
node uses the async exported-device path. `CsiNode::new` and the sync
`do_stage` / `do_unstage` / `do_expand` methods remain available for existing
tests and for the loop path.

### AD-9: Metrics at the protocol and quorum layers

The server records request results and durations. The backend records quorum
failures with a reason. The exporter records export lifecycle outcomes. Names
use the existing hand-written Prometheus registry.

### AD-10: Module placement

The NBD server runs inside the CSI node process, next to `LinuxMountBackend`.
It is not started by `ksp agent`. This keeps `/dev/nbdN` ownership in the
privileged node plugin that already performs mounts, and reuses the control
plane route RPC for replica discovery.

## 4. Answers to the six clarification points

### 4.1 Quorum timeout

Requirement: configurable timeout, default 30 s, return EIO.

Implementation:

- `AppConfig.quorum_timeout_ms`, default `30_000`, env
  `KSP_QUORUM_TIMEOUT_MS` (`src/core/config.rs:80`, `278-282`).
- `ReplicatedBlockBackend` wraps `coordinator.write`, `coordinator.read` and
  the flush reachability check in `tokio::time::timeout`
  (`src/nbd/backend.rs:120-220`).
- A timeout becomes `AppError::Timeout`, which `errno_for` maps to
  `NBD_ERR_EIO` (`src/nbd/backend.rs:41-55`).
- The server also has a backstop `nbd_request_timeout_ms`, default `35_000`,
  env `KSP_NBD_REQUEST_TIMEOUT_MS`. The effective backstop is
  `max(configured, quorum_timeout + 5 s)`, so raising the quorum timeout alone
  cannot make the server cut a legitimate quorum operation short.
- Metrics:
  `ksp_nbd_quorum_failures_total{reason="write_timeout"}`,
  `...{reason="read_timeout"}`, `...{reason="flush_timeout"}` and the server
  backstop `...{reason="request_timeout"}`.
- No internal retry after timeout. The block layer may retry; writes are
  idempotent by offset and bounded by the file size.

### 4.2 Connection cleanup on abrupt client disconnect

- `serve_connection` owns the stream and the `Arc<dyn BlockBackend>`.
- EOF before a header, a partial header, a socket error, or a malformed header
  ends the loop and returns a `SessionSummary` with `ClientDisconnect` or
  `ProtocolError`. All stream/buffer resources are dropped.
- The exporter task owns the `DeviceLease`. After the server future returns,
  the task drops the lease in `spawn_blocking`, which disconnects and clears
  the kernel device (`src/nbd/export.rs:202-224`).
- The exporter map entry is reaped by `export`/`exported` when the task is
  finished (`src/nbd/export.rs:135-160`, `306-320`).
- Tests: `nbd::server::abrupt_disconnect_ends_the_session_cleanly` and
  `tests/nbd_data_path.rs::nbd_abrupt_disconnect_cleans_up_the_session`.

### 4.3 Graceful shutdown

- `run_csi` installs a SIGINT/SIGTERM future and calls
  `serve_csi_with_shutdown` (`src/main.rs:412`, `422-445`).
- Tonic stops accepting new CSI calls and waits for in-flight RPCs.
- `NbdExporter::shutdown_all` cancels each session token and waits up to
  `nbd_shutdown_grace_ms` (default 30 s) for the tasks
  (`src/nbd/export.rs:107-128`).
- The server checks the token only between requests. If a write is already
  executing, it runs to completion and its reply is sent before the loop sees
  the token. Then the server performs a best-effort quorum flush, bounded by
  the shutdown grace, and returns (`src/nbd/server.rs:140-170`).
- `unexport` uses the same grace and only releases the device after the
  filesystem is unmounted.
- Test: `nbd::server::shutdown_waits_for_an_inflight_write` asserts the write
  completes, the reply succeeds, the flush runs and the session ends with
  `Shutdown`.

### 4.4 Metrics

Added in `src/observability/http.rs:97-101`:

| Metric | Type | Labels |
| --- | --- | --- |
| `ksp_nbd_requests_total` | counter | `op` = read/write/flush/disc/trim/write_zeroes/unknown; `result` = ok/error/timeout |
| `ksp_nbd_request_duration_seconds` | histogram | `op` |
| `ksp_nbd_quorum_failures_total` | counter | `reason` = write_timeout, write_below_quorum, read_timeout, read_failed, short_read, flush_timeout, flush_below_quorum, request_timeout |
| `ksp_nbd_exports_total` | counter | `op` = export/unexport; `result` = ok/error/timeout |
| `ksp_nbd_route_cache_entries` | gauge | none |

They are exposed on the existing `/metrics` endpoint at `metrics_bind`. The
request duration histogram uses the existing cumulative buckets. The
integration test asserts the request counters, quorum-failure counters and
histogram presence.

### 4.5 Route cache strategy and epoch invalidation

- Key: volume id.
- Value: `VolumeRoute` (volume id, epoch, size, replication factor, targets)
  plus the fetch `Instant`.
- Freshness: a route younger than the TTL is returned without a control-plane
  call. Default TTL 5 s.
- Refresh: on a miss or expiry; also explicitly after a write fails below
  quorum. A single refresh lock serializes fetches; waiters re-check the cache.
- Epoch invalidation: `invalidate_if_epoch(volume, epoch)` removes the entry
  only if the cached epoch still equals the failed epoch. This prevents a
  stale failure from deleting a newer route installed by a concurrent refresh.
- Automatic epoch handling in the write path:
  1. use the cached route epoch;
  2. on quorum failure, refresh the route;
  3. if the refreshed epoch is greater, check the size and retry once;
  4. otherwise return the original error as EIO.
- Source errors are not cached. `NotFound` removes the entry. A source that
  returns a route for the wrong volume is rejected as an internal error.
- No push-based invalidation exists. After an epoch change, the cache can be
  stale for at most the TTL (or until a write fails). This is stated in the
  known limits, together with the read-consistency caveat.

### 4.6 NBD device leak on partial failure

- `PendingDevice` (`src/nbd/device.rs:173-232`) is the partial-failure guard.
  It holds the device file and a `sock_set` flag. Every `?` early return drops
  it; if the socket was installed, it calls `NBD_CLEAR_SOCK`.
- `DeviceLease` (`src/nbd/device.rs:122-170`) owns the file, the kernel socket
  and the `NBD_DO_IT` thread. Drop calls `NBD_DISCONNECT`, joins the thread,
  calls `NBD_CLEAR_SOCK`, drops the file and logs release.
- The attach loop opens candidates in order, uses `flock(LOCK_EX|LOCK_NB)`,
  treats `EBUSY`/`EAGAIN` as "try the next device", and only constructs a
  lease after all configuration and thread start succeed.
- The exporter moves the lease into the session task, so an abrupt client
  disconnect or a server error releases the device.
- Exporter attach failure leaves no map entry; a failed first stage releases
  the newly created export; a pre-existing export is left alone.
- Tests: busy fallback, `NBD_DO_IT` spawn failure clears the socket,
  configuration failure never installs the socket, lease drop releases, and
  exporter attach failure leaves no export.

Residual risk: `NBD_DO_IT` is joined without a timeout. If the kernel thread is
wedged and `NBD_DISCONNECT` does not unblock it, release could block. The
device would still be closed when the process exits. A future change can move
the join behind a bounded channel.

## 5. Test results

Command run in WSL:

```bash
wsl.exe -d Ubuntu -- bash -lc 'cd ~/kubernetes-storage && cargo test'
```

Result:

- Library: **181 passed**, 0 failed. This is the 134 pre-existing library tests
  plus 47 new ones.
- Binary unit tests: 0.
- Existing integration `tests/controlplane_flow.rs`: **3 passed**, 0 failed
  (pre-existing, unchanged).
- New integration `tests/nbd_data_path.rs`: **6 passed**, 0 failed.
- Doc tests: 0.
- Total: **190 passed, 0 failed**. All **137 pre-existing tests still pass**.

Two pre-existing warnings remain and were not introduced by this step:

- `src/operator/reconciler.rs:512`: unused `FakeControl::with_volume`.
- `tests/controlplane_flow.rs:196`: unused `dir` local.

Full output:

```text
warning: associated function `with_volume` is never used
   --> src/operator/reconciler.rs:512:12
    |
511 |     impl FakeControl {
    |     ---------------- associated function in this implementation
512 |         fn with_volume(volume: VolumeDescriptor) -> Self {
    |            ^^^^^^^^^^^
    |
    = note: `#[warn(dead_code)]` (part of `#[warn(unused)]`) on by default

warning: `kubernetes-storage` (lib test) generated 1 warning
warning: unused variable: `dir`
   --> tests/controlplane_flow.rs:196:9
    |
196 |     let dir = tempfile::tempdir().unwrap();
    |         ^^^ help: if this is intentional, prefix it with an underscore: `_dir`
    |
    = note: `#[warn(unused_variables)]` (part of `#[warn(unused)]`) on by default

warning: `kubernetes-storage` (test "controlplane_flow") generated 1 warning (run `cargo fix --test "controlplane_flow" -p kubernetes-storage` to apply 1 suggestion)
    Finished `test` profile [unoptimized + debuginfo] target(s) in 0.66s
     Running unittests src/lib.rs (target/debug/build/kubernetes-storage/d3815e94b09d8c8c/out/kubernetes_storage-d3815e94b09d8c8c)

running 181 tests
test agent::auth::tests::destructive_classification ... ok
test agent::auth::tests::mount_operations_require_explicit_policy ... ok
test agent::auth::tests::allows_pool_scoped_targets ... ok
test agent::auth::tests::rejects_paths_outside_pool_root_and_traversal ... ok
test agent::auth::tests::rejects_raw_device_targets ... ok
test agent::auth::tests::token_authentication_is_enforced ... ok
test controlplane::scheduler::tests::fails_when_not_enough_nodes ... ok
test controlplane::scheduler::tests::honours_allowed_and_excluded_nodes ... ok
test agent::service::tests::stale_epoch_writes_are_rejected ... ok
test agent::service::tests::expand_replica_grows_volume ... ok
test controlplane::scheduler::tests::skips_not_ready_and_insufficient_capacity_nodes ... ok
test agent::service::tests::rejects_invalid_volume_ids_and_raw_devices ... ok
test controlplane::scheduler::tests::prefers_nodes_with_more_free_space ... ok
test controlplane::scheduler::tests::places_each_replica_on_a_distinct_node ... ok
test controlplane::state::tests::epoch_counter_is_monotonic ... ok
test agent::service::tests::create_write_read_delete_replica ... ok
test controlplane::state::tests::corrupt_state_is_rejected ... ok
test core::config::tests::data_path_parsing_is_strict ... ok
test controlplane::state::tests::truncation_is_rejected ... ok
test agent::service::tests::checksum_errors_are_counted ... ok
test core::config::tests::default_config_is_valid ... ok
test core::config::tests::missing_config_file_is_an_error ... ok
test core::config::tests::nbd_defaults_are_conservative ... ok
test core::config::tests::config_file_round_trips_with_defaults ... ok
test core::domain::tests::access_mode_parsing_is_strict ... ok
test core::domain::tests::spec_validation_rejects_bad_sizes_and_factors ... ok
test controlplane::state::tests::state_round_trips ... ok
test core::domain::tests::volume_is_available_when_all_replicas_healthy ... ok
test core::domain::tests::volume_fails_below_quorum ... ok
test core::domain::tests::volume_is_degraded_between_quorum_and_target ... ok
test core::domain::tests::volume_without_replicas_is_pending ... ok
test core::error::tests::error_message_is_correct ... ok
test core::health::tests::condition_is_stamped_with_time ... ok
test core::config::tests::new_config_fields_deserialize_with_defaults ... ok
test core::ids::tests::device_name_rejects_separators ... ok
test core::ids::tests::generated_volume_ids_are_valid_and_unique ... ok
test core::ids::tests::rejects_invalid_node_id ... ok
test core::health::tests::health_state_round_trips_through_string ... ok
test core::ids::tests::rejects_path_traversal_in_volume_id ... ok
test core::ids::tests::accepts_valid_volume_id ... ok
test core::ids::tests::dev_path_rejects_traversal_and_non_dev_paths ... ok
test csi::controller::tests::capacity_range_rounding ... ok
test core::error::tests::errors_map_to_grpc_codes ... ok
test csi::controller::tests::identity_controller_capabilities ... ok
test csi::controller::tests::capacity_range_limit_is_enforced ... ok
test csi::controller::tests::rejects_block_capability_and_unknown_access_mode ... ok
test csi::identity::tests::reports_plugin_info_and_capabilities ... ok
test csi::controller::tests::snapshots_and_modify_are_unimplemented ... ok
test csi::controller::tests::expand_rounds_up_and_reports_growth ... ok
test csi::controller::tests::publish_requires_local_replica_and_detach_is_idempotent ... ok
test csi::node::tests::expand_rounds_capacity_up_to_mib ... ok
test csi::controller::tests::create_volume_validates_inputs_and_creates_through_control_plane ... ok
test csi::node::tests::export_failure_does_not_touch_the_mount_backend ... ok
test csi::controller::tests::delete_is_idempotent_and_list_volumes_paginates ... ok
test csi::node::tests::mount_operations_need_policy_enabled ... ok
test csi::node::tests::publish_requires_staged_volume_and_reports_failures ... ok
test csi::node::tests::exported_volume_expansion_is_rejected ... ok
test csi::node::tests::sync_stage_rejects_the_exporter_path ... ok
test csi::node_mount::tests::header_classification_detects_known_formats ... ok
test csi::node_mount::tests::device_staging_rejects_non_nbd_before_touching_the_filesystem ... ok
test csi::node::tests::stage_publish_stats_unpublish_unstage_flow ... ok
test csi::node_mount::tests::nbd_device_validation_is_strict ... ok
test csi::node::tests::stage_requires_local_replica_and_valid_paths ... ok
test engine::metadata::tests::corrupt_snapshot_is_rejected ... ok
test engine::metadata::tests::compaction_truncates_journal ... ok
test csi::node::tests::exported_device_stage_and_unstage_release_the_device ... ok
test engine::metadata::tests::rejects_out_of_range_physical_extent ... ok
test engine::metadata::tests::journal_replays_records_and_stops_at_corruption ... ok
test csi::node::tests::exported_stage_failure_releases_the_device ... ok
test engine::metadata::tests::snapshot_round_trips ... ok
test engine::metadata::tests::rejects_double_allocated_physical_extent ... ok
test engine::metadata::tests::replayed_records_older_than_snapshot_are_skipped ... ok
test engine::metadata::tests::truncated_snapshot_is_rejected ... ok
test engine::pool::tests::create_rejects_invalid_geometry ... ok
test engine::pool::tests::cleans_orphan_files_on_open ... ok
test engine::pool::tests::create_volume_is_idempotent_for_same_size ... ok
test engine::pool::tests::content_checksum_tracks_allocated_data ... ok
test engine::pool::tests::detects_corrupted_data_on_read_and_scrub ... ok
test engine::pool::tests::detects_non_zero_data_in_unwritten_block ... ok
test engine::pool::tests::epoch_fencing_rejects_stale_writers ... ok
test engine::pool::tests::create_write_read_round_trip ... ok
test engine::pool::tests::concurrent_writes_are_serialized_safely ... ok
test engine::pool::tests::capacity_exhaustion_fails_atomically ... ok
test engine::pool::tests::opening_non_pool_directory_fails ... ok
test engine::pool::tests::rejects_unaligned_and_out_of_bounds_io ... ok
test engine::pool::tests::delete_releases_extents_and_is_idempotent ... ok
test engine::pool::tests::recovers_from_torn_journal_tail ... ok
test engine::pool::tests::open_fails_when_volume_data_file_is_missing ... ok
test engine::pool::tests::expand_volume_grows_data_and_checksum_files ... ok
test engine::pool::tests::rejects_volume_larger_than_pool ... ok
test engine::pool::tests::rejects_invalid_volume_paths ... ok
test kubernetes::node::tests::node_without_name_is_rejected ... ok
test kubernetes::node::tests::ready_node_is_detected_correctly ... ok
test kubernetes::node::tests::node_without_ready_condition_is_not_ready ... ok
test engine::pool::tests::survives_reopen_without_compaction ... ok
test engine::pool::tests::survives_reopen_after_compaction_and_new_writes ... ok
test engine::pool::tests::partial_failure_does_not_leak_extents ... ok
test nbd::device::tests::attach_configures_device_and_drop_releases_it ... ok
test nbd::backend::tests::range_and_alignment_are_checked ... ok
test nbd::device::tests::busy_device_falls_through_to_the_next_one ... ok
test nbd::backend::tests::flush_requires_a_quorum_of_healthy_agents ... ok
test nbd::backend::tests::write_below_quorum_fails ... ok
test nbd::device::tests::configuration_failure_never_installs_the_socket ... ok
test nbd::device::tests::do_it_spawn_failure_clears_the_socket ... ok
test nbd::device::tests::invalid_spec_is_rejected_before_any_device_is_opened ... ok
test nbd::device::tests::no_devices_is_an_error ... ok
test nbd::export::tests::invalid_volume_ids_are_rejected ... ok
test nbd::protocol::tests::command_and_flags_are_split_from_type ... ok
test nbd::protocol::tests::reads_and_writes_frames_over_a_stream ... ok
test nbd::protocol::tests::reads_clean_eof_as_none_and_partial_header_as_error ... ok
test nbd::export::tests::attach_failure_leaves_no_export ... ok
test nbd::protocol::tests::reply_round_trips_and_rejects_bad_magic ... ok
test nbd::protocol::tests::request_rejects_bad_magic ... ok
test nbd::export::tests::export_is_idempotent_and_unexport_releases_the_device ... ok
test nbd::protocol::tests::request_round_trips_with_fua ... ok
test nbd::backend::tests::write_and_read_are_replicated ... ok
test nbd::export::tests::shutdown_all_cancels_and_releases_exports ... ok
test nbd::route::tests::epoch_invalidation_only_removes_matching_entry ... ok
test nbd::backend::tests::newer_epoch_is_refreshed_and_write_retried ... ok
test nbd::route::tests::fresh_cache_does_not_refetch ... ok
test nbd::route::tests::mismatched_volume_id_is_rejected ... ok
test nbd::route::tests::invalidation_forces_refetch ... ok
test nbd::route::tests::refresh_bypasses_a_fresh_entry ... ok
test nbd::route::tests::source_error_is_not_cached ... ok
test nbd::server::tests::oversized_write_closes_the_connection ... ok
test nbd::server::tests::abrupt_disconnect_ends_the_session_cleanly ... ok
test nbd::server::tests::backend_error_is_returned_as_eio ... ok
test nbd::server::tests::write_read_flush_round_trip ... ok
test observability::metrics::tests::escapes_label_values_and_sanitizes_names ... ok
test nbd::route::tests::ttl_expiry_refetches ... ok
test nbd::route::tests::fetch_timeout_is_reported ... ok
test observability::metrics::tests::health_state_tracks_readiness ... ok
test nbd::backend::tests::quorum_timeout_returns_timeout ... ok
test observability::metrics::tests::histogram_buckets_are_cumulative ... ok
test operator::crds::tests::spec_defaults_apply ... ok
test nbd::server::tests::request_timeout_replies_eio_and_keeps_the_session ... ok
test operator::crds::tests::resource_gvks_are_correct ... ok
test observability::metrics::tests::renders_counter_gauge_and_histogram ... ok
test operator::crds::tests::missing_spec_is_an_error ... ok
test operator::crds::tests::spec_round_trips ... ok
test operator::reconciler::tests::creates_volume_once_and_is_idempotent ... ok
test operator::reconciler::tests::cluster_node_and_pool_status_are_mirrored ... ok
test operator::reconciler::tests::reconcile_volume_reports_control_plane_errors ... ok
test replication::coordinator::tests::quorum_calculation ... ok
test operator::reconciler::tests::deletion_removes_volume_and_allows_finalizer_removal ... ok
test operator::reconciler::tests::expands_when_spec_grows ... ok
test observability::http::tests::serves_metrics_and_health ... ok
test operator::reconciler::tests::operator_interval_is_stored ... ok
test replication::coordinator::tests::write_fails_below_quorum ... ok
test replication::coordinator::tests::sync_replica_fails_when_target_is_stale_or_missing ... ok
test storage::discovery::mount_resolver::tests::preserves_mount_without_block_device ... ok
test replication::coordinator::tests::stale_epoch_write_is_reported_as_fenced ... ok
test replication::coordinator::tests::write_tolerates_one_failed_replica_out_of_three ... ok
test storage::discovery::mount_resolver::tests::repeated_mounts_resolve_to_same_device ... ok
test replication::coordinator::tests::write_requires_quorum_and_reads_back ... ok
test storage::discovery::sysfs::tests::parses_bool_values ... ok
test storage::discovery::mount_resolver::tests::resolves_mount_to_block_device ... ok
test storage::discovery::sysfs::tests::marks_mounted_device_as_in_use ... ok
test storage::discovery::sysfs::tests::removable_device_is_not_usable ... ok
test replication::coordinator::tests::sync_replica_copies_and_verifies_data ... ok
test storage::discovery::sysfs::tests::discovers_disks_partitions_and_virtual_devices ... ok
test storage::discovery::sysfs::tests::scans_missing_block_directory_as_error ... ok
test storage::discovery::sysfs::tests::resolver_finds_device_via_dev_file ... ok
test storage::discovery::sysfs::tests::validates_major_minor ... ok
test storage::filesystem::tests::decodes_backslashes ... ok
test storage::discovery::sysfs::tests::resolver_follows_dev_block_symlink_and_rejects_escape ... ok
test storage::filesystem::tests::decodes_spaces_in_mount_paths ... ok
test storage::discovery::tests::same_device_mounted_twice_counts_once ... ok
test storage::discovery::sysfs::tests::unknown_information_stays_unknown ... ok
test storage::filesystem::tests::ext4_is_local_candidate ... ok
test storage::filesystem::tests::nfs_is_shared ... ok
test storage::filesystem::tests::parses_mountinfo_with_escaped_mount_point ... ok
test storage::filesystem::tests::iso9660_is_read_only_image ... ok
test storage::filesystem::tests::parses_mountinfo_correctly ... ok
test storage::filesystem::tests::rejects_invalid_mountinfo ... ok
test storage::filesystem::tests::tmpfs_is_virtual ... ok
test storage::filesystem::tests::unknown_filesystem_is_other ... ok
test storage::discovery::tests::collects_inventory_and_resolves_mounts ... ok
test storage::discovery::sysfs::tests::zero_sized_device_is_not_usable ... ok
test nbd::server::tests::shutdown_waits_for_an_inflight_write ... ok
test agent::service::tests::health_and_inventory_work ... ok

test result: ok. 181 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.93s

     Running unittests src/main.rs (target/debug/build/kubernetes-storage/5ad0285b43c18014/out/ksp-5ad0285b43c18014)

running 0 tests

test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s

     Running tests/controlplane_flow.rs (target/debug/build/kubernetes-storage/35cc3881d67252a3/out/controlplane_flow-35cc3881d67252a3)

running 3 tests
test create_is_atomic_when_a_node_agent_is_missing ... ok
test create_write_read_persist_delete_across_three_nodes ... ok
test offline_node_replica_is_rebuilt_with_data ... ok

test result: ok. 3 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.09s

     Running tests/nbd_data_path.rs (target/debug/build/kubernetes-storage/b2db725e0cf4657a/out/nbd_data_path-b2db725e0cf4657a)

running 6 tests
test nbd_abrupt_disconnect_cleans_up_the_session ... ok
test nbd_flush_below_quorum_returns_eio ... ok
test nbd_uses_control_plane_route_and_replicates ... ok
test nbd_write_read_flush_replicates_to_all_nodes ... ok
test nbd_write_below_quorum_returns_eio ... ok
test nbd_refreshes_route_after_epoch_change_and_retries ... ok

test result: ok. 6 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.02s

   Doc-tests kubernetes_storage

running 0 tests

test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s

```

### New tests added

Library (47):

- Config: `data_path_parsing_is_strict`, `nbd_defaults_are_conservative`,
  `new_config_fields_deserialize_with_defaults`.
- Protocol: six framing/flag/EOF tests.
- Route cache: eight TTL/invalidation/error tests.
- Backend: six quorum/range/epoch/timeout tests.
- Server: six request/lifecycle tests.
- Device: six attach/leak tests.
- Exporter: four lifecycle tests.
- CSI node: `exported_device_stage_and_unstage_release_the_device`,
  `exported_stage_failure_releases_the_device`,
  `export_failure_does_not_touch_the_mount_backend`,
  `sync_stage_rejects_the_exporter_path`, `exported_volume_expansion_is_rejected`.
- CSI mount: `nbd_device_validation_is_strict`,
  `header_classification_detects_known_formats`,
  `device_staging_rejects_non_nbd_before_touching_the_filesystem`.

Integration (6), in `tests/nbd_data_path.rs`:

1. `nbd_write_read_flush_replicates_to_all_nodes`
2. `nbd_write_below_quorum_returns_eio`
3. `nbd_flush_below_quorum_returns_eio`
4. `nbd_refreshes_route_after_epoch_change_and_retries`
5. `nbd_abrupt_disconnect_cleans_up_the_session`
6. `nbd_uses_control_plane_route_and_replicates`

## 6. Requirement-to-code map

| Requirement | Code |
| --- | --- |
| NBD over Unix socket, opt-in | `src/nbd/device.rs`, `src/main.rs:369-418` |
| Old-style wire protocol | `src/nbd/protocol.rs` |
| Quorum writes through replication | `src/nbd/backend.rs:158-212` |
| FLUSH/FUA | `src/nbd/server.rs:301-360`, `src/nbd/backend.rs:214-250` |
| Control-plane route metadata | `proto/ksp.proto:298-331`, `src/controlplane/cluster.rs:683-722` |
| Route cache and epoch refresh | `src/nbd/route.rs`, `src/nbd/backend.rs:158-212` |
| CSI stage/publish/unstage | `src/csi/node.rs:170-258`, `src/csi/node_mount.rs:451-537` |
| Metrics | `src/observability/http.rs:96-101`, `src/nbd/server.rs`, `src/nbd/backend.rs` |
| Graceful shutdown | `src/main.rs:412-445`, `src/nbd/export.rs:107-128` |
| Device leak prevention | `src/nbd/device.rs:173-232`, `src/nbd/export.rs:202-224` |

## 7. Known limits and deviations

1. **Missing plan artifact.** The Step 2.1 plan file was absent; the scope was
   reconstructed from `docs/PHASE1_DESIGN.md` Stage 2 and the six requirements
   in the approval message. This is the principal process deviation.
2. **No privileged kernel test.** Device configuration is tested through an
   injected syscall fake. No test loaded the `nbd` module, attached a real
   `/dev/nbdN`, ran `mkfs`, mounted it, or exercised `NBD_DO_IT` against the
   real kernel. That requires a disposable privileged host/VM and is a
   separate test layer from `docs/PHASE1_DESIGN.md` §8.2 item 7.
3. **Read consistency is not at Phase 2 final level.** Reads still use the
   coordinator's "first healthy target" behavior. A cached route can point at
   a reachable but stale replica for up to the route TTL after a membership
   change, and reads do not carry a committed sequence. Writes are fenced by
   epoch, so stale reads are the exposure. Versioned per-block sequences and
   committed-sequence reads remain future work.
4. **No CSI lease/fencing token.** `NodeStageVolume` still authorizes only the
   mount operation and volume id, as before. Stage 3 of the design adds lease
   validation. The data path itself uses the control-plane epoch for writes.
5. **Online expansion of an exported NBD volume is rejected** with
   `FailedPrecondition`. The device size is fixed at export. Expansion works
   on the loop path and on a later restage.
6. **RF 4 and 5 are still accepted** by `validate_volume_spec`; the design
   restricts Phase 2 to RF 1/2/3 and that validation change was not part of
   this step.
7. **FLUSH is a reachability barrier**, not an extra per-replica fsync RPC.
   This is correct for the current write-through engine: every acknowledged
   write already fsynced data, CRC and journal. A future write-back cache must
   add `FlushBlocks`.
8. **One request at a time per device.** Queue depth and throughput are lower
   than a pipelined server. Ordering and FLUSH are simpler and verified first.
9. **Package-level connection per route refresh.** `GrpcRouteSource` opens a
   new control-plane channel for each fetch. With a 5 s TTL and explicit
   failure refresh, this is acceptable for the correctness phase; a cached
   channel is a later optimization.
10. **NBD mode still requires `KSP_ENABLE_LOOP_MOUNTS=true`.** That existing
    policy flag gates all CSI mount operations, including exported-device
    mounts, because the agent authorizer uses it for `MountReplica`.
11. **Kernel device release can block on a wedged `NBD_DO_IT`.** Disconnect
    then join is not bounded. Process exit closes the file and releases the
    kernel reference, but a hung kernel thread can delay an unexport until the
    shutdown grace expires.
12. **No TRIM/WRITE_ZEROES.** They are not advertised; if received they return
    `EOPNOTSUPP`. The engine has no deallocate operation.
13. **No read-only device enforcement.** CSI `readonly` is a bind-mount
    remount; the exported NBD device itself is not advertised read-only.
14. **Maximum request size is 4 MiB** (`nbd_max_request_bytes`). Larger writes
    close the connection. This is above the kernel's usual per-request size
    but is a hard bound.
15. **Single active control plane and shared-token auth** are unchanged.
    `GetVolumeRoute` is protected by the same token check as other RPCs.
16. **Route source has no push invalidation.** Epoch changes are discovered by
    TTL expiry or a failed write, not by a control-plane event stream.
17. **The server uses a socket pair, not a named Unix socket.** This is safer
    for the kernel path but means an external NBD client cannot connect to it.

## 8. How to run

```bash
# Default: unchanged loop path
ksp csi --socket /var/lib/ksp/csi.sock --config /etc/ksp/config.json

# Opt-in replicated NBD path (requires nbd module, /dev/nbd*, root and
# KSP_ENABLE_LOOP_MOUNTS=true)
KSP_DATA_PATH=nbd \
KSP_ENABLE_LOOP_MOUNTS=true \
KSP_QUORUM_TIMEOUT_MS=30000 \
KSP_NBD_ROUTE_CACHE_TTL_MS=5000 \
KSP_NBD_SHUTDOWN_GRACE_MS=30000 \
ksp csi --socket /var/lib/ksp/csi.sock --config /etc/ksp/config.json
```

## 9. Recommendation for Step 2.2

Before advancing:

1. Run the privileged kernel test layer from `docs/PHASE1_DESIGN.md` §8.2
   item 7 on a disposable host: load `nbd`, create a blank image, attach
   `/dev/nbdN`, `mkfs`, mount, write/read, unmount, disconnect, and verify the
   device is free afterwards.
2. Add the versioned per-block sequence and committed-sequence read rules so
   cached-route reads cannot return stale data.
3. Restrict RF validation to 1/2/3 as approved in the design.
4. Add the lease/fencing token to CSI stage/publish (Stage 3).
---

# Phase 2, Steps 2.2-2.5 implementation report

Status: implemented, formatted and tested on 2026-12-17.

## 10. Step 2.2: Replication correctness

### Files changed and created

New files:

| File | Lines | Contents |
| --- | ---: | --- |
| `src/replication/lease.rs` | 350 | `VolumeLease` (31), `LeaseProvider` (76), `InProcessLeaseProvider` (99), `GrpcLeaseProvider` (147), `LeaseReader` (269), `GrpcLeaseReader` (281), proto conversion and unit tests. |
| `tests/replication_correctness.rs` | 1630 | 40 tests for sequences, idempotency, out-of-order rejection, quorum reads, leases, rebuild fencing and the lease-aware NBD backend. |

Modified files (key lines in the final formatted tree):

| File | Key lines | Change |
| --- | --- | --- |
| `src/engine/metadata.rs` | 59-84, 142-160, 271-340 | `VolumeSequence`, `LeaseMeta`, `PoolMetadata.sequences/leases`, `WriteCommitted` and `SetLease` journal records. A higher epoch replaces the previous lease (fencing); a same-epoch conflicting lease is rejected. |
| `src/engine/pool.rs` | 548, 760, 805, 812, 878 | `write_versioned`, `set_lease`, `lease_state`, `commit_state`, `read_versioned`. Versioned writes validate epoch, lease identity and fencing token, enforce `seq == applied_seq + 1`, make duplicate `(seq, request_id)` idempotent, and persist `WriteCommitted` after data/CRC/allocation are durable. |
| `src/replication/coordinator.rs` | 175, 274, 372, 531 | `write_versioned`, `read_quorum`, `set_lease_replicas`, `committed_sequence`. |
| `src/controlplane/state.rs` | 34 | `ClusterState.leases` persisted with the control-plane state file. |
| `src/controlplane/cluster.rs` | 629, 738, 777, 821, 839, 1048, 1098, 1167 | Lease acquire/renew/release/get/validate; rebuild refuses active leases, computes committed sequence by quorum, fences healthy replicas and aborts when fence quorum fails, and sources only from fence-acked replicas that held the committed sequence. |
| `src/controlplane/server.rs` | 239-300 | gRPC handlers for `AcquireLease`, `RenewLease`, `ReleaseLease`, `GetLease`. |
| `src/agent/service.rs` | 230-470 | Versioned write/read dispatch, lease install, out-of-order metric, applied sequence and lease id in replica status. |
| `src/nbd/backend.rs` | 114, 181, 267, 514 | `with_lease_provider`, `write_leased`, `read_leased`, background renewal task with `Weak` reference, local fencing on expiry/renewal failure, EIO mapping. |
| `src/nbd/export.rs` | 116, 198 | `with_leases` wiring for exported volumes. |
| `src/observability/http.rs` | 96-104 | `ksp_engine_out_of_order_writes_total`, `ksp_lease_operations_total`, `ksp_replication_divergent_reads_total`. |
| `proto/ksp.proto` | 360-412 | Lease RPCs and `GetLease`; sequence/lease fields on block requests and responses. |
| `src/replication/mod.rs` | 29-37 | Exports lease types and providers. |
| `src/core/config.rs` | 77-84, 158, 181-184 | Failure-domain config fields and lease TTL/renewal defaults (10 s TTL, 3 s renewal). |
| `src/main.rs` | 309, 387-418 | Control-plane lease TTL from config; CSI NBD mode wires `GrpcLeaseProvider` and `GrpcLeaseValidator`. |

### Architecture decisions

- **Per-write sequence numbers.** Every versioned write carries `(epoch, seq, request_id, owner_node, lease_id, fencing_token)`. Replicas accept only `seq == applied_seq + 1`. A duplicate `seq` with the same request identity is idempotent; a duplicate with a different identity is rejected; a gap is rejected as out of order. The applied sequence and last request identity are persisted in the journal and snapshot.
- **Quorum reads at a committed sequence.** `read_quorum` sends versioned reads to all targets, keeps only replies whose epoch equals the requested epoch and whose `applied_seq` equals the requested committed sequence, groups identical payloads, and requires a majority of the replication factor. Insufficient current replicas or divergent groups return an error; stale data is never returned.
- **Per-volume leases.** The control plane is the single lease issuer. A lease has `lease_id`, `fencing_token`, `epoch`, `expires_at_ms` and `ttl_ms`. Acquiring a lease always advances the volume epoch, persists the state, and installs the lease on a quorum of replicas. Renewal extends the expiry only for the current holder. Release removes the lease and fences replicas at a new epoch. Expired leases cannot be renewed and allow a new owner at a higher epoch.
- **Lease-aware NBD backend.** When a lease provider is configured, the backend acquires a lease lazily, refreshes the route to the lease epoch, assigns increasing sequence numbers, and renews in the background. Expiry or renewal failure fences the local writer; writes and reads then return EIO. A replica rejection of the lease identity also fences the local writer. The Step 2.1 no-lease backend path is kept for compatibility with existing callers and tests.
- **Rebuild fencing.** Rebuild refuses to run while an unexpired lease exists. It computes the committed sequence by quorum, fences healthy replicas at a new epoch, aborts if the fence does not reach quorum, and selects a source only from fence-acked replicas that held the committed sequence. The new epoch resets the sequence space on all replicas, so the rebuilt replica starts at sequence 0 with the same data.

### Deviations and limits

- **Degraded singleton rebuild fallback.** When fewer healthy replicas exist than quorum (for example RF 2 with one healthy replica), rebuild keeps the pre-existing best-effort behavior from a sole source so the existing `offline_node_replica_is_rebuilt_with_data` test and data availability are preserved. Strict committed-sequence and fence-quorum checks apply whenever healthy replicas reach quorum.
- **Legacy no-lease path retained.** `ReplicatedBlockBackend::new` without `with_lease_provider` keeps Step 2.1 behavior. Production NBD mode in `main.rs` always wires leases.
- **Lease release fencing is best effort.** Release advances the control-plane epoch and fences replicas; if the fence fails below quorum, a later acquire at a higher epoch still fences on quorum.
- **Wall-clock expiry.** Lease expiry uses `now_ms()` on the control plane and a local monotonic `Instant` in the backend. Clock skew between nodes is not compensated.

### Tests

`tests/replication_correctness.rs` has 40 tests:

- Engine: lease required, in-order sequence, idempotent duplicate, conflicting duplicate, out-of-order rejection, stale epoch, wrong token/owner/lease id, higher-epoch fencing, same-epoch conflict, stale lease epoch, reopen persistence, versioned read epoch checks and applied sequence.
- Coordinator: versioned quorum write, below-quorum failure, out-of-order and stale-epoch reporting, majority quorum read, divergent data rejection, stale sequence rejection, wrong epoch rejection, committed sequence quorum, lease install on all targets.
- Control plane: acquire bumps epoch, idempotent acquire, second owner rejected, renew extends and checks identity, expired renew fails, expiry allows new owner, release allows new owner, lease install requires quorum.
- Rebuild: refused while lease active, aborts on fence quorum failure, aborts without committed sequence quorum, sources from fence-acked replica at committed sequence.
- NBD backend: leased write/read sequences, EIO after lease expiry, old owner fenced after transfer, renewal keeps lease alive.

## 11. Step 2.3: Fencing enforcement

### Files changed

| File | Key lines | Change |
| --- | --- | --- |
| `src/agent/service.rs` | 330-470 | Versioned reads validate epoch and lease/fencing token through `engine.read_versioned`; stale or future epochs and invalid tokens are rejected. Versioned writes validate the same identity. |
| `src/csi/node.rs` | 45-120, 148, 330-370 | `AttachmentLeaseValidator`, `InProcessLeaseValidator`, `GrpcLeaseValidator`; `with_lease_validator`; `stage_exported` validates the lease before export; `do_publish` rejects a second pod target for the same volume on the same node. |
| `src/replication/lease.rs` | 269-330 | `LeaseReader` and `GrpcLeaseReader` used by CSI validation. |
| `proto/ksp.proto` | 389-412 | `GetLease` RPC for the gRPC validator. |
| `src/main.rs` | 413-418 | CSI NBD mode wires `GrpcLeaseValidator`. |
| `tests/fencing_enforcement.rs` | 751 | 16 tests. |

### Architecture decisions

- **Epoch check on reads.** Agent reads with an epoch or lease identity go through `read_versioned`. A stale epoch, a future epoch, or a mismatched lease/fencing token returns a failed response with the current epoch and applied sequence; it never returns data.
- **Attachment lease in CSI.** `NodeStageVolume` on the exported-device path validates that the node holds an unexpired lease for the volume. Missing, expired, or other-owner leases are rejected before any device is exported. Two nodes cannot stage the same volume at once because only one node can hold the lease. On one node, a volume can be published to only one pod target at a time; unpublish releases the target.
- **Fencing token propagation.** The lease's fencing token is sent on every versioned write, versioned read and `SetLease` call. Agents reject operations with an invalid token.
- **Compatibility.** The validator is optional on `CsiNode`. Without it, the legacy loop and Step 2.1 stage behavior is unchanged, so all existing tests pass. Production NBD mode always installs the validator.

### Tests

`tests/fencing_enforcement.rs` has 16 tests:

- Agent reads reject stale epoch, future epoch and invalid fencing token; valid lease/epoch reads succeed.
- Agent writes reject invalid fencing token, wrong lease id and stale epoch.
- Lease token from the control plane works on the agent; release fences the old token.
- CSI stage requires a lease, rejects expired leases, rejects a lease held by another node, succeeds with a valid lease, and prevents two nodes from staging the same volume.
- A second pod target on the same node is rejected; unpublish allows a new target.
- Stage without a validator keeps legacy behavior.

## 12. Step 2.4: Failure-domain placement

### Files changed

| File | Key lines | Change |
| --- | --- | --- |
| `src/core/domain.rs` | 51-55, 63-83 | `StorageNode.host`, `rack`, `availability_zone` with `host_key`, `rack_key`, `availability_zone_key` fallbacks to node id. |
| `src/controlplane/scheduler.rs` | 27-150 | Topology-aware placement: distinct nodes always; distinct hosts, racks and AZs when the remaining candidate pool has enough distinct values; capacity-first ordering; deterministic tie break. |
| `src/controlplane/convert.rs` | 78-90 | `NodeSummary` carries host, rack and availability zone. |
| `src/controlplane/cluster.rs` | 180-205 | `register_node` stores failure-domain fields. |
| `proto/ksp.proto` | 200-202 | Failure-domain fields on `RegisterNodeRequest` and `NodeSummary`. |
| `src/core/config.rs` | 77-81, 181-183 | `node_host`, `node_rack`, `node_availability_zone` config and env parsing (`KSP_NODE_HOST`, `KSP_NODE_RACK`, `KSP_NODE_AZ`). |
| `src/main.rs` | 235-237 | Agent registration sends configured failure domains. |
| `tests/failure_domain_placement.rs` | 420 | 14 tests. |

### Architecture decisions

- **Failure-domain identity.** Empty fields fall back to the node id, so clusters without topology labels keep the old distinct-node behavior.
- **Placement constraints.** Placement is deterministic and capacity-first. For each replica slot, a dimension (host, rack, AZ) is enforced only when the remaining candidate pool has enough distinct values to fill the remaining slots. If a dimension cannot be satisfied, it is relaxed while node anti-affinity and the other feasible dimensions remain enforced.
- **Rebuild placement.** Rebuild candidates exclude nodes that hold healthy replicas and use the same placement engine, so a replacement is placed in a failure domain distinct from the healthy replicas when one is available.

### Tests

`tests/failure_domain_placement.rs` has 14 tests:

- Domain fallback and explicit domain keys.
- Placement across distinct hosts, racks and AZs; free-space preference within domain constraints; fallback when zones or racks are insufficient; node anti-affinity when domains match; allowed nodes; not-ready nodes.
- Registration persists and reports failure domains; volume creation places replicas across AZs; rebuild places a replacement in a different failure domain from healthy replicas.

## 13. Step 2.5: End-to-end failure recovery

### Files changed

| File | Lines | Contents |
| --- | ---: | --- |
| `tests/e2e_failure_recovery.rs` | 872 | 8 end-to-end tests using in-process agents, the real control plane, the lease-aware NBD backend and the real NBD wire protocol. |

### Test coverage

1. `volume_creation_places_replicas_across_domains_and_nbd_replicates`: RF 3 volume, replicas in three distinct AZs, NBD write/read/flush, data on all replicas.
2. `node_failure_is_detected_and_volume_stays_available`: one replica node agent fails and stops heartbeats; heartbeat timeout marks node and replica offline; volume is Degraded with two healthy replicas; NBD reads and writes still succeed on the surviving quorum.
3. `quorum_read_after_failure_returns_committed_data_without_stale`: one replica is made stale; quorum read returns committed data; after killing the stale replica the two healthy replicas still return committed data.
4. `failed_node_returns_and_replica_rebuilds_with_fence_and_sequence`: lease released and old writer fenced; node fails and is marked offline; node returns and heartbeat marks it Ready; reconcile rebuilds the replica on the returned node from a healthy source at a new epoch with sequence reset; old lease token is rejected.
5. `lease_transfer_after_owner_failure_fences_old_owner`: owner stops renewing; lease expires; new owner acquires at a higher epoch and writes through NBD; old owner write returns EIO; new data is intact.
6. `lease_renewal_keeps_owner_writable_past_ttl`: background renewal keeps the lease alive past the original TTL and writes continue.
7. `quorum_loss_returns_eio_for_writes_and_reads`: two of three replicas fail; NBD write, read and flush return EIO.
8. `node_return_is_detected_by_heartbeat`: offline node becomes Ready again after a heartbeat.

### Test structure

- Failures are simulated by switching an in-process agent transport to fail and stopping its heartbeats. This is a simulated node failure, not a physical host failure.
- No kernel NBD device, loop device, real disk or Kind cluster is used.

## 14. Complete test results

Commands run in WSL Ubuntu at `~/kubernetes-storage`:

```bash
cargo fmt --check
cargo test
```

`cargo fmt --check` passed.

`cargo test` result: **272 passed, 0 failed, 0 ignored**.

Breakdown:

| Target | Tests |
| --- | ---: |
| Library (`src/lib.rs`) | 185 |
| `tests/controlplane_flow.rs` | 3 |
| `tests/nbd_data_path.rs` | 6 |
| `tests/replication_correctness.rs` | 40 |
| `tests/fencing_enforcement.rs` | 16 |
| `tests/failure_domain_placement.rs` | 14 |
| `tests/e2e_failure_recovery.rs` | 8 |
| Binary and doc tests | 0 |

All 190 pre-existing tests still pass. The only warnings are the two pre-existing warnings in `src/operator/reconciler.rs` (`with_volume` unused) and `tests/controlplane_flow.rs` (`dir` unused).

### Full `cargo test` output

```text
   Compiling kubernetes-storage v0.1.0 (/home/amir/kubernetes-storage)
warning: associated function `with_volume` is never used
   --> src/operator/reconciler.rs:512:12
    |
511 |     impl FakeControl {
    |     ---------------- associated function in this implementation
512 |         fn with_volume(volume: VolumeDescriptor) -> Self {
    |            ^^^^^^^^^^^
    |
    = note: `#[warn(dead_code)]` (part of `#[warn(unused)]`) on by default

warning: unused variable: `dir`
   --> tests/controlplane_flow.rs:199:9
    |
199 |     let dir = tempfile::tempdir().unwrap();
    |         ^^^ help: if this is intentional, prefix it with an underscore: `_dir`
    |
    = note: `#[warn(unused_variables)]` (part of `#[warn(unused)]`) on by default

warning: `kubernetes-storage` (lib test) generated 1 warning
warning: `kubernetes-storage` (test "controlplane_flow") generated 1 warning (run `cargo fix --test "controlplane_flow" -p kubernetes-storage` to apply 1 suggestion)
    Finished `test` profile [unoptimized + debuginfo] target(s) in 49.07s
     Running unittests src/lib.rs (target/debug/build/kubernetes-storage/d3815e94b09d8c8c/out/kubernetes_storage-d3815e94b09d8c8c)

running 185 tests
test agent::auth::tests::destructive_classification ... ok
test agent::auth::tests::allows_pool_scoped_targets ... ok
test agent::auth::tests::mount_operations_require_explicit_policy ... ok
test agent::auth::tests::rejects_raw_device_targets ... ok
test agent::auth::tests::rejects_paths_outside_pool_root_and_traversal ... ok
test agent::auth::tests::token_authentication_is_enforced ... ok
test controlplane::scheduler::tests::fails_when_not_enough_nodes ... ok
test agent::service::tests::rejects_invalid_volume_ids_and_raw_devices ... ok
test controlplane::scheduler::tests::honours_allowed_and_excluded_nodes ... ok
test agent::service::tests::stale_epoch_writes_are_rejected ... ok
test controlplane::scheduler::tests::falls_back_when_a_domain_cannot_be_satisfied ... ok
test agent::service::tests::expand_replica_grows_volume ... ok
test controlplane::scheduler::tests::places_each_replica_on_a_distinct_node ... ok
test controlplane::scheduler::tests::prefers_nodes_with_more_free_space ... ok
test agent::service::tests::create_write_read_delete_replica ... ok
test controlplane::scheduler::tests::skips_not_ready_and_insufficient_capacity_nodes ... ok
test controlplane::state::tests::epoch_counter_is_monotonic ... ok
test controlplane::state::tests::corrupt_state_is_rejected ... ok
test controlplane::scheduler::tests::spreads_replicas_across_failure_domains ... ok
test controlplane::state::tests::truncation_is_rejected ... ok
test core::config::tests::data_path_parsing_is_strict ... ok
test core::config::tests::config_file_round_trips_with_defaults ... ok
test core::config::tests::missing_config_file_is_an_error ... ok
test controlplane::state::tests::state_round_trips ... ok
test core::config::tests::nbd_defaults_are_conservative ... ok
test core::domain::tests::access_mode_parsing_is_strict ... ok
test core::domain::tests::spec_validation_rejects_bad_sizes_and_factors ... ok
test core::config::tests::default_config_is_valid ... ok
test core::config::tests::new_config_fields_deserialize_with_defaults ... ok
test core::domain::tests::volume_fails_below_quorum ... ok
test core::domain::tests::volume_is_available_when_all_replicas_healthy ... ok
test core::domain::tests::volume_is_degraded_between_quorum_and_target ... ok
test core::domain::tests::volume_without_replicas_is_pending ... ok
test core::error::tests::error_message_is_correct ... ok
test agent::service::tests::checksum_errors_are_counted ... ok
test core::health::tests::condition_is_stamped_with_time ... ok
test core::error::tests::errors_map_to_grpc_codes ... ok
test core::health::tests::health_state_round_trips_through_string ... ok
test core::ids::tests::accepts_valid_volume_id ... ok
test core::ids::tests::dev_path_rejects_traversal_and_non_dev_paths ... ok
test core::ids::tests::device_name_rejects_separators ... ok
test core::ids::tests::generated_volume_ids_are_valid_and_unique ... ok
test core::ids::tests::rejects_invalid_node_id ... ok
test core::ids::tests::rejects_path_traversal_in_volume_id ... ok
test csi::controller::tests::capacity_range_rounding ... ok
test csi::controller::tests::capacity_range_limit_is_enforced ... ok
test csi::controller::tests::identity_controller_capabilities ... ok
test csi::controller::tests::create_volume_validates_inputs_and_creates_through_control_plane ... ok
test csi::controller::tests::snapshots_and_modify_are_unimplemented ... ok
test csi::identity::tests::reports_plugin_info_and_capabilities ... ok
test csi::controller::tests::expand_rounds_up_and_reports_growth ... ok
test csi::controller::tests::delete_is_idempotent_and_list_volumes_paginates ... ok
test csi::controller::tests::rejects_block_capability_and_unknown_access_mode ... ok
test csi::controller::tests::publish_requires_local_replica_and_detach_is_idempotent ... ok
test csi::node::tests::expand_rounds_capacity_up_to_mib ... ok
test csi::node::tests::export_failure_does_not_touch_the_mount_backend ... ok
test csi::node::tests::mount_operations_need_policy_enabled ... ok
test csi::node::tests::publish_requires_staged_volume_and_reports_failures ... ok
test csi::node::tests::exported_device_stage_and_unstage_release_the_device ... ok
test csi::node::tests::exported_stage_failure_releases_the_device ... ok
test csi::node::tests::stage_publish_stats_unpublish_unstage_flow ... ok
test csi::node_mount::tests::device_staging_rejects_non_nbd_before_touching_the_filesystem ... ok
test csi::node_mount::tests::header_classification_detects_known_formats ... ok
test csi::node_mount::tests::nbd_device_validation_is_strict ... ok
test csi::node::tests::exported_volume_expansion_is_rejected ... ok
test engine::metadata::tests::compaction_truncates_journal ... ok
test csi::node::tests::stage_requires_local_replica_and_valid_paths ... ok
test engine::metadata::tests::corrupt_snapshot_is_rejected ... ok
test engine::metadata::tests::journal_replays_records_and_stops_at_corruption ... ok
test engine::metadata::tests::rejects_double_allocated_physical_extent ... ok
test engine::metadata::tests::truncated_snapshot_is_rejected ... ok
test engine::metadata::tests::rejects_out_of_range_physical_extent ... ok
test engine::metadata::tests::replayed_records_older_than_snapshot_are_skipped ... ok
test engine::pool::tests::create_rejects_invalid_geometry ... ok
test engine::pool::tests::cleans_orphan_files_on_open ... ok
test engine::metadata::tests::snapshot_round_trips ... ok
test engine::pool::tests::content_checksum_tracks_allocated_data ... ok
test engine::pool::tests::create_volume_is_idempotent_for_same_size ... ok
test engine::pool::tests::create_write_read_round_trip ... ok
test engine::pool::tests::concurrent_writes_are_serialized_safely ... ok
test engine::pool::tests::delete_releases_extents_and_is_idempotent ... ok
test engine::pool::tests::capacity_exhaustion_fails_atomically ... ok
test engine::pool::tests::detects_corrupted_data_on_read_and_scrub ... ok
test csi::node::tests::sync_stage_rejects_the_exporter_path ... ok
test engine::pool::tests::opening_non_pool_directory_fails ... ok
test engine::pool::tests::epoch_fencing_rejects_stale_writers ... ok
test engine::pool::tests::rejects_invalid_volume_paths ... ok
test engine::pool::tests::detects_non_zero_data_in_unwritten_block ... ok
test engine::pool::tests::open_fails_when_volume_data_file_is_missing ... ok
test engine::pool::tests::recovers_from_torn_journal_tail ... ok
test engine::pool::tests::expand_volume_grows_data_and_checksum_files ... ok
test engine::pool::tests::rejects_volume_larger_than_pool ... ok
test engine::pool::tests::rejects_unaligned_and_out_of_bounds_io ... ok
test kubernetes::node::tests::ready_node_is_detected_correctly ... ok
test kubernetes::node::tests::node_without_name_is_rejected ... ok
test kubernetes::node::tests::node_without_ready_condition_is_not_ready ... ok
test engine::pool::tests::survives_reopen_without_compaction ... ok
test nbd::backend::tests::flush_requires_a_quorum_of_healthy_agents ... ok
test engine::pool::tests::survives_reopen_after_compaction_and_new_writes ... ok
test nbd::backend::tests::range_and_alignment_are_checked ... ok
test nbd::device::tests::busy_device_falls_through_to_the_next_one ... ok
test nbd::device::tests::attach_configures_device_and_drop_releases_it ... ok
test nbd::backend::tests::newer_epoch_is_refreshed_and_write_retried ... ok
test nbd::device::tests::configuration_failure_never_installs_the_socket ... ok
test nbd::device::tests::do_it_spawn_failure_clears_the_socket ... ok
test nbd::device::tests::invalid_spec_is_rejected_before_any_device_is_opened ... ok
test engine::pool::tests::partial_failure_does_not_leak_extents ... ok
test nbd::device::tests::no_devices_is_an_error ... ok
test nbd::export::tests::invalid_volume_ids_are_rejected ... ok
test nbd::protocol::tests::command_and_flags_are_split_from_type ... ok
test nbd::backend::tests::write_and_read_are_replicated ... ok
test nbd::export::tests::attach_failure_leaves_no_export ... ok
test nbd::export::tests::export_is_idempotent_and_unexport_releases_the_device ... ok
test nbd::protocol::tests::reply_round_trips_and_rejects_bad_magic ... ok
test nbd::backend::tests::write_below_quorum_fails ... ok
test nbd::protocol::tests::request_rejects_bad_magic ... ok
test nbd::protocol::tests::reads_clean_eof_as_none_and_partial_header_as_error ... ok
test nbd::protocol::tests::request_round_trips_with_fua ... ok
test nbd::export::tests::shutdown_all_cancels_and_releases_exports ... ok
test nbd::route::tests::epoch_invalidation_only_removes_matching_entry ... ok
test nbd::route::tests::fresh_cache_does_not_refetch ... ok
test nbd::route::tests::invalidation_forces_refetch ... ok
test nbd::route::tests::mismatched_volume_id_is_rejected ... ok
test nbd::route::tests::refresh_bypasses_a_fresh_entry ... ok
test nbd::route::tests::source_error_is_not_cached ... ok
test nbd::protocol::tests::reads_and_writes_frames_over_a_stream ... ok
test nbd::server::tests::backend_error_is_returned_as_eio ... ok
test nbd::server::tests::abrupt_disconnect_ends_the_session_cleanly ... ok
test nbd::server::tests::oversized_write_closes_the_connection ... ok
test nbd::server::tests::write_read_flush_round_trip ... ok
test observability::metrics::tests::escapes_label_values_and_sanitizes_names ... ok
test observability::metrics::tests::health_state_tracks_readiness ... ok
test observability::metrics::tests::histogram_buckets_are_cumulative ... ok
test observability::metrics::tests::renders_counter_gauge_and_histogram ... ok
test operator::crds::tests::missing_spec_is_an_error ... ok
test operator::crds::tests::resource_gvks_are_correct ... ok
test operator::crds::tests::spec_defaults_apply ... ok
test operator::crds::tests::spec_round_trips ... ok
test nbd::route::tests::fetch_timeout_is_reported ... ok
test operator::reconciler::tests::cluster_node_and_pool_status_are_mirrored ... ok
test observability::http::tests::serves_metrics_and_health ... ok
test operator::reconciler::tests::creates_volume_once_and_is_idempotent ... ok
test operator::reconciler::tests::deletion_removes_volume_and_allows_finalizer_removal ... ok
test operator::reconciler::tests::expands_when_spec_grows ... ok
test operator::reconciler::tests::operator_interval_is_stored ... ok
test nbd::route::tests::ttl_expiry_refetches ... ok
test replication::coordinator::tests::quorum_calculation ... ok
test operator::reconciler::tests::reconcile_volume_reports_control_plane_errors ... ok
test replication::coordinator::tests::stale_epoch_write_is_reported_as_fenced ... ok
test replication::coordinator::tests::sync_replica_fails_when_target_is_stale_or_missing ... ok
test replication::coordinator::tests::write_fails_below_quorum ... ok
test replication::lease::tests::lease_expiry_is_inclusive_at_expiry_time ... ok
test replication::lease::tests::lease_round_trips_through_proto ... ok
test storage::discovery::mount_resolver::tests::preserves_mount_without_block_device ... ok
test replication::coordinator::tests::sync_replica_copies_and_verifies_data ... ok
test nbd::server::tests::request_timeout_replies_eio_and_keeps_the_session ... ok
test replication::coordinator::tests::write_tolerates_one_failed_replica_out_of_three ... ok
test storage::discovery::mount_resolver::tests::repeated_mounts_resolve_to_same_device ... ok
test storage::discovery::sysfs::tests::parses_bool_values ... ok
test storage::discovery::mount_resolver::tests::resolves_mount_to_block_device ... ok
test storage::discovery::sysfs::tests::removable_device_is_not_usable ... ok
test storage::discovery::sysfs::tests::marks_mounted_device_as_in_use ... ok
test storage::discovery::sysfs::tests::resolver_finds_device_via_dev_file ... ok
test storage::discovery::sysfs::tests::scans_missing_block_directory_as_error ... ok
test storage::discovery::sysfs::tests::validates_major_minor ... ok
test storage::discovery::sysfs::tests::discovers_disks_partitions_and_virtual_devices ... ok
test storage::discovery::sysfs::tests::unknown_information_stays_unknown ... ok
test storage::discovery::sysfs::tests::zero_sized_device_is_not_usable ... ok
test storage::discovery::sysfs::tests::resolver_follows_dev_block_symlink_and_rejects_escape ... ok
test storage::filesystem::tests::decodes_backslashes ... ok
test storage::filesystem::tests::decodes_spaces_in_mount_paths ... ok
test nbd::backend::tests::quorum_timeout_returns_timeout ... ok
test storage::filesystem::tests::ext4_is_local_candidate ... ok
test storage::filesystem::tests::iso9660_is_read_only_image ... ok
test storage::filesystem::tests::nfs_is_shared ... ok
test storage::filesystem::tests::parses_mountinfo_correctly ... ok
test storage::discovery::tests::collects_inventory_and_resolves_mounts ... ok
test storage::filesystem::tests::parses_mountinfo_with_escaped_mount_point ... ok
test storage::filesystem::tests::rejects_invalid_mountinfo ... ok
test storage::discovery::tests::same_device_mounted_twice_counts_once ... ok
test storage::filesystem::tests::tmpfs_is_virtual ... ok
test storage::filesystem::tests::unknown_filesystem_is_other ... ok
test replication::coordinator::tests::write_requires_quorum_and_reads_back ... ok
test nbd::server::tests::shutdown_waits_for_an_inflight_write ... ok
test agent::service::tests::health_and_inventory_work ... ok

test result: ok. 185 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.59s

     Running unittests src/main.rs (target/debug/build/kubernetes-storage/5ad0285b43c18014/out/ksp-5ad0285b43c18014)

running 0 tests

test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s

     Running tests/controlplane_flow.rs (target/debug/build/kubernetes-storage/35cc3881d67252a3/out/controlplane_flow-35cc3881d67252a3)

running 3 tests
test create_is_atomic_when_a_node_agent_is_missing ... ok
test create_write_read_persist_delete_across_three_nodes ... ok
test offline_node_replica_is_rebuilt_with_data ... ok

test result: ok. 3 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.07s

     Running tests/e2e_failure_recovery.rs (target/debug/build/kubernetes-storage/0ce1631a755718f0/out/e2e_failure_recovery-0ce1631a755718f0)

running 8 tests
test volume_creation_places_replicas_across_domains_and_nbd_replicates ... ok
test quorum_loss_returns_eio_for_writes_and_reads ... ok
test quorum_read_after_failure_returns_committed_data_without_stale ... ok
test node_failure_is_detected_and_volume_stays_available ... ok
test node_return_is_detected_by_heartbeat ... ok
test lease_transfer_after_owner_failure_fences_old_owner ... ok
test failed_node_returns_and_replica_rebuilds_with_fence_and_sequence ... ok
test lease_renewal_keeps_owner_writable_past_ttl ... ok

test result: ok. 8 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.17s

     Running tests/failure_domain_placement.rs (target/debug/build/kubernetes-storage/c29b717413d91e2c/out/failure_domain_placement-c29b717413d91e2c)

running 14 tests
test empty_failure_domains_fall_back_to_node_id ... ok
test placement_falls_back_when_racks_are_insufficient ... ok
test placement_falls_back_when_zones_are_insufficient ... ok
test placement_keeps_node_anti_affinity_when_domains_match ... ok
test placement_honours_allowed_nodes_with_domains ... ok
test explicit_failure_domains_are_exposed ... ok
test placement_ignores_not_ready_nodes_in_domains ... ok
test placement_prefers_free_space_within_zone_constraints ... ok
test placement_spreads_replicas_across_distinct_availability_zones ... ok
test placement_spreads_replicas_across_distinct_hosts ... ok
test placement_spreads_replicas_across_distinct_racks ... ok
test register_node_persists_and_reports_failure_domains ... ok
test create_volume_places_replicas_across_availability_zones ... ok
test rebuild_places_replacement_in_a_different_failure_domain ... ok

test result: ok. 14 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.07s

     Running tests/fencing_enforcement.rs (target/debug/build/kubernetes-storage/adaa5fb7fabbd7ac/out/fencing_enforcement-adaa5fb7fabbd7ac)

running 16 tests
test agent_rejects_write_with_invalid_fencing_token ... ok
test agent_rejects_read_with_stale_epoch ... ok
test agent_rejects_read_with_future_epoch ... ok
test agent_rejects_read_with_invalid_fencing_token ... ok
test agent_accepts_read_with_valid_lease_and_epoch ... ok
test agent_rejects_write_with_stale_epoch ... ok
test lease_release_fences_old_token_on_agent ... ok
test agent_rejects_write_with_wrong_lease_id ... ok
test node_stage_requires_a_lease ... ok
test node_stage_rejects_lease_held_by_another_node ... ok
test lease_token_propagates_from_control_plane_to_agent ... ok
test node_stage_succeeds_with_valid_lease ... ok
test stage_without_validator_keeps_legacy_behavior ... ok
test second_pod_target_on_the_same_node_is_rejected ... ok
test two_nodes_cannot_stage_the_same_volume_simultaneously ... ok
test node_stage_rejects_expired_lease ... ok

test result: ok. 16 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.07s

     Running tests/nbd_data_path.rs (target/debug/build/kubernetes-storage/b2db725e0cf4657a/out/nbd_data_path-b2db725e0cf4657a)

running 6 tests
test nbd_abrupt_disconnect_cleans_up_the_session ... ok
test nbd_flush_below_quorum_returns_eio ... ok
test nbd_refreshes_route_after_epoch_change_and_retries ... ok
test nbd_write_read_flush_replicates_to_all_nodes ... ok
test nbd_uses_control_plane_route_and_replicates ... ok
test nbd_write_below_quorum_returns_eio ... ok

test result: ok. 6 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s

     Running tests/replication_correctness.rs (target/debug/build/kubernetes-storage/6bdcc0212e37dd4b/out/replication_correctness-6bdcc0212e37dd4b)

running 40 tests
test conflicting_lease_identity_at_same_epoch_is_rejected ... ok
test duplicate_sequence_with_different_request_is_rejected ... ok
test lease_install_at_higher_epoch_fences_old_writer ... ok
test duplicate_sequence_with_same_request_is_idempotent ... ok
test acquire_lease_grants_and_bumps_epoch ... ok
test acquire_lease_is_idempotent_for_same_request ... ok
test lease_install_requires_quorum ... ok
test lease_renew_extends_expiry_and_checks_identity ... ok
test out_of_order_sequence_is_rejected ... ok
test leased_nbd_backend_writes_sequences_and_reads_quorum ... ok
test committed_sequence_requires_quorum_agreement ... ok
test quorum_read_rejects_stale_applied_sequence ... ok
test quorum_read_rejects_wrong_epoch ... ok
test quorum_read_rejects_divergent_data ... ok
test quorum_read_returns_majority_data ... ok
test expired_lease_cannot_be_renewed ... ok
test rebuild_is_refused_while_lease_is_active ... ok
test rebuild_aborts_without_committed_sequence_quorum ... ok
test release_lease_allows_new_owner_at_higher_epoch ... ok
test sequence_and_lease_survive_engine_reopen ... ok
test second_node_cannot_acquire_active_lease ... ok
test stale_epoch_versioned_write_is_rejected ... ok
test set_lease_replicas_installs_on_all_targets ... ok
test stale_lease_epoch_is_rejected ... ok
test lease_expiry_allows_new_owner_at_higher_epoch ... ok
test versioned_read_returns_epoch_and_applied_sequence ... ok
test versioned_read_rejects_stale_and_future_epochs ... ok
test versioned_write_below_quorum_fails ... ok
test versioned_write_reports_stale_epoch_replicas ... ok
test versioned_write_reports_out_of_order_replica ... ok
test versioned_write_requires_an_installed_lease ... ok
test wrong_fencing_token_is_rejected_on_write_and_read ... ok
test wrong_owner_or_lease_id_is_rejected ... ok
test versioned_writes_advance_sequence_in_order ... ok
test rebuild_aborts_when_fence_quorum_fails ... ok
test leased_nbd_backend_returns_eio_after_lease_expiry ... ok
test versioned_write_requires_quorum_and_advances_sequence ... ok
test old_owner_cannot_write_after_lease_transfer ... ok
test leased_nbd_backend_renews_lease_while_active ... ok
test rebuild_sources_from_fence_acked_replica_at_committed_sequence ... ok

test result: ok. 40 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.22s

   Doc-tests kubernetes_storage

running 0 tests

test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s

```

## 15. Known limits and deviations (Phase 2)

1. **No privileged kernel NBD test.** Kernel NBD attach, `mkfs`, mount and
   `NBD_DO_IT` are still tested only through injected syscall fakes. A
   disposable privileged host or VM is required for the kernel test layer.
2. **No Kind validation of CSI pods.** Kind validation still covers CRDs,
   operator reconciliation and the control-plane volume path only.
3. **Single active control plane.** Metadata has no consensus. Two controllers
   against the same state file are unsafe.
4. **Lease expiry uses wall-clock time** on the control plane and a local
   monotonic `Instant` in the NBD backend. Clock skew between nodes is not
   compensated.
5. **Degraded singleton rebuild fallback.** When healthy replicas are below
   quorum (for example RF 2 with one healthy replica), rebuild still copies
   from the sole healthy source to preserve availability and the existing
   test. Strict committed-sequence and fence-quorum checks apply when healthy
   replicas reach quorum.
6. **Legacy no-lease NBD path retained.** `ReplicatedBlockBackend::new`
   without `with_lease_provider` keeps Step 2.1 behavior. Production NBD mode
   always wires leases and the CSI lease validator.
7. **CSI lease validation is on the exported-device path.** The loop path is
   unchanged and still unreplicated. Without a configured validator, stage
   behavior is unchanged for compatibility.
8. **Single pod target per volume per node.** `NodePublishVolume` rejects a
   second distinct target for the same volume on the same node. Multi-node
   read-write access modes are not implemented for the NBD path.
9. **Rebuild sync uses full-image legacy writes at the new epoch.** Fencing at
   the new epoch resets the sequence space to 0 on all replicas, so the
   rebuilt replica matches the committed state at the new epoch.
10. **Lease release fencing is best effort.** Release advances the epoch and
    fences replicas; a later acquire at a higher epoch still fences on quorum.
11. **RF 4 and 5 are still accepted** by `validate_volume_spec`; the design
    restricts Phase 2 to RF 1/2/3 and that validation change was not part of
    these steps.
12. **Route cache has no push invalidation.** Epoch changes are discovered by
    TTL expiry or a failed write.
13. **FLUSH remains a reachability barrier** for the write-through engine, not
    an extra per-replica fsync RPC.
14. **NBD mode still requires `KSP_ENABLE_LOOP_MOUNTS=true`** for the CSI
    mount policy gate.
15. **No TRIM/WRITE_ZEROES, no online expansion of exported devices, no raw
    block volumes, snapshots or clones.**
