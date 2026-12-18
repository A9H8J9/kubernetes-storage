# Phase 4 implementation report (Autopilot and enhanced observability)

Status: implemented, formatted and tested on 2026-12-18.

Scope: Step 4.1 autopilot rule CRD, Step 4.2 rule engine and safety,
Step 4.3 metric collection and storage, Step 4.4 CLI visibility and
Step 4.5 HTTP monitoring/observability. Autopilot is opt-in through
`enable_autopilot` (`KSP_ENABLE_AUTOPILOT`, default `false`). The existing 367
tests are preserved and 50 new Phase 4 tests were added, for 417 tests total.

## 0. Summary

What is implemented:

- `autopilot.ksp.io/v1` `AutopilotRule` CRD with selectors, conditions,
  actions, cooldown and dry-run/approval flags, plus an operator reconciliation
  loop, finalizer and status mirror.
- An in-memory autopilot engine that evaluates rules against volume and pool
  snapshots, plans `expandVolume`, `addReplica`, `expandPool` and `alert`
  actions, and executes them through the control plane.
- Safety controls: opt-in enablement, cooldown per rule/resource/action,
  global and per-rule size limits, replication-factor limits, an actions-per-
  cycle cap, dry-run, approval mode, retries with exponential backoff,
  repeated-failure alert metrics, bounded audit history and explicit errors.
- A control-plane metric store and collectors for `volume_used_percent`,
  `volume_used_bytes`, `volume_capacity_bytes`, `pool_used_percent`,
  `pool_available_bytes`, `replica_health` and `replication_factor`, plus node
  pool/volume metrics fetched from the agent `GetNodeMetrics` RPC.
- New gRPC messages/RPCs for metrics, cluster status, autopilot rules, history,
  manual execution and rule apply/delete.
- `ksp status`, `ksp metrics` and `ksp autopilot` (`rules`, `history`,
  `execute`) CLI commands using the existing `clap` parser plus `colored` and
  `tabled`, connected over gRPC.
- Enhanced HTTP endpoints: `/status` JSON summary, `/audit` recent action JSON,
  provider-refreshed `/metrics` with node/volume/pool/replica/autopilot
  families, and the existing `/healthz`, `/readyz` and `/`.
- Five example `AutopilotRule` manifests, CRD schema, RBAC and documentation.

## 1. Files created or modified, with line counts and key lines

Line numbers are from the final formatted tree after this change.

### New files

| File | Lines | Contents |
| --- | ---: | --- |
| `src/autopilot/mod.rs` | 23 | Public module surface and re-exports (1-23). |
| `src/autopilot/rule.rs` | 418 | `AutopilotRuleSpec` aliases/validation (73-139), rule model and CRD/proto conversion (141-255), operators (257-315), selectors (317-388), unit test (391-416). |
| `src/autopilot/metrics.rs` | 313 | Supported metric vocabulary (13-35), snapshots and metric maps (48-179), Prometheus-style samples (182-226), query filters and node metrics (228-313). |
| `src/autopilot/actions.rs` | 409 | Action type parsing (12-45), parameter validation (84-138), expansion/replica planners (205-264), action plans (266-377), executor trait (379-409). |
| `src/autopilot/cooldown.rs` | 73 | Per-rule/resource/action cooldown tracker (7-73). |
| `src/autopilot/audit.rs` | 182 | Bounded audit history, filtering, upsert/status updates and JSON (10-182). |
| `src/autopilot/safety.rs` | 164 | Safety policy defaults (10-39), plan limits (64-138) and policy validation (140-164). |
| `src/autopilot/engine.rs` | 750 | Settings/report/engine (24-60), rule CRUD (88-127), evaluation (131-232), action execution (234-383), failure tracking (385-472), retry/backoff (474-535), manual execution (539-750). |
| `src/controlplane/metrics.rs` | 295 | In-memory `MetricStore` (19-111), state collectors (114-137), Prometheus gauge sync (139-228), unit test (230-295). |
| `src/cli/mod.rs` | 56 | CLI parameter parsing and byte/timestamp formatting (17-56). |
| `src/cli/status.rs` | 146 | `ksp status` JSON and table rendering (23-146). |
| `src/cli/metrics.rs` | 167 | `ksp metrics` query, node metrics and JSON/table rendering (39-167). |
| `src/cli/autopilot.rs` | 258 | Rule/history/overview rendering and manual execution (40-258). |
| `tests/autopilot_tests.rs` | 802 | 14 rule, selector, metric, action, cooldown, audit and engine tests. |
| `tests/autopilot_safety_tests.rs` | 899 | 13 safety, dry-run, approval, retry, failure-alert, cooldown and manual execution tests. |
| `tests/metrics_tests.rs` | 566 | 8 metric collection/query, node metrics, Prometheus and HTTP provider tests. |
| `tests/cli_tests.rs` | 647 | 10 CLI rendering, gRPC round-trip, binary invocation and auth tests. |
| `tests/autopilot_e2e.rs` | 493 | 3 end-to-end auto-expand, replica/pool-alert and dry-run visibility tests. |
| `deploy/examples/autopilot-auto-expand-volume.yaml` | 19 | Volume used-percent auto-expansion example. |
| `deploy/examples/autopilot-add-replica.yaml` | 20 | Under-replication auto-add example. |
| `deploy/examples/autopilot-expand-pool.yaml` | 20 | Pool expansion example with a rule-level cap. |
| `deploy/examples/autopilot-pool-alert.yaml` | 19 | Pool pressure alert example. |
| `deploy/examples/autopilot-dry-run-approval.yaml` | 19 | Dry-run plus approval example. |
| `docs/PHASE4_IMPLEMENTATION.md` | - | This report, including the full test output. |

### Modified files

| File | Lines | Phase 4 change |
| --- | ---: | --- |
| `Cargo.toml` | 41 | Added `colored = "3.1.1"` (34) and `tabled = "0.22.0"` (35); `Cargo.lock` updated. |
| `src/lib.rs` | 16 | Added `pub mod autopilot` (2) and `pub mod cli` (3). |
| `src/core/config.rs` | 598 | Autopilot fields (119-146), defaults (203-265), env overrides `KSP_ENABLE_AUTOPILOT` through `KSP_AUTOPILOT_FAILURE_ALERT_THRESHOLD` (369-397), validation (440-468). |
| `src/controlplane/cluster.rs` | 2611 | Autopilot/metric config and engine (61-179), metric accessors (199-201), `add_replica` (2022-2187), `expand_pool` (2189-2223), metric collection/query/node metrics (2225-2278), rule CRUD/history (2280-2336), evaluation/manual execution/status (2338-2478), executor trait (2489-2583), HTTP provider (2586-2611). |
| `src/controlplane/metrics.rs` | 295 | New metric store and collectors. |
| `src/controlplane/mod.rs` | 16 | Added `pub mod metrics` (6) and `MetricStore` export (13). |
| `src/controlplane/api.rs` | 698 | `ControlApi` metric/autopilot defaults (109-164), in-process forwarding (303-353), gRPC client wrappers (597-689). |
| `src/controlplane/server.rs` | 498 | Cluster status handler (216), metrics/node metrics handlers (405-430), autopilot rule/history/execute/apply/delete handlers (432-490). |
| `src/observability/http.rs` | 283 | `HttpProvider` (24-34), provider-aware servers (42-89), `/status` and `/audit` handlers (118-156), provider-refreshed `/metrics` (92-99), metric names (224-234). |
| `src/agent/api.rs` | 569 | `get_node_metrics` trait default (111-115), in-process implementation (284-290), gRPC client (552-563). |
| `src/agent/service.rs` | 1329 | `do_get_node_metrics` (124-183) and gRPC handler (1057-1072). |
| `src/operator/crds.rs` | 193 | Autopilot group/version/finalizer (12-14) and `autopilot_rule_resource` (44-50). |
| `src/operator/reconciler.rs` | 1120 | `reconcile_autopilot_rule` (320-359), polling call (395-403), autopilot CRD list/finalizer/status loop (718-785). |
| `src/operator/mod.rs` | 12 | Autopilot constants/resource re-exports (7-11). |
| `src/main.rs` | 794 | CLI subcommands (53-153), command handlers (205-285), provider-aware metrics server (331-350), controller autopilot loop (617-646), CLI/gRPC client wiring (163-165, 226-285). |
| `proto/ksp.proto` | 678 | Agent `GetNodeMetrics` (236), metric/status/autopilot messages (383-519), control-plane RPCs (658-676). |
| `deploy/crds/crds.yaml` | 313 | `AutopilotRule` CRD (237-313). |
| `deploy/rbac.yaml` | 62 | Autopilot rules and status RBAC (30-38). |
| `docs/ARCHITECTURE.md` | 273 | Phase 4 autopilot, metrics, CLI, HTTP and operator updates. |
| `docs/IMPLEMENTATION_STATUS.md` | 192 | Updated status, 417-test breakdown, Phase 4 coverage and limits. |
| `docs/ROADMAP.md` | 104 | Added Phase 13 autopilot/observability and refreshed next steps. |

### Verified existing support without Phase 4 changes

| File | Lines | Verification |
| --- | ---: | --- |
| `src/controlplane/cluster.rs` | 2611 | Existing `expand_volume` quorum/rollback, replica placement and persistence are reused by autopilot executors; `add_replica` and `expand_pool` add explicit control-plane entry points. |
| `src/observability/metrics.rs` | 218 | Existing registry supports counters, gauges, histograms, label escaping and Prometheus rendering used by the new families. |
| `src/controlplane/state.rs` | 289 | Existing durable cluster state is the source of volume/node metric snapshots; autopilot rules/history are intentionally in memory. |
| `src/engine/pool.rs` | 2422 | Existing replica expand/create/delete paths execute autopilot volume actions without new engine code. |

## 2. Architecture decisions

### AD-1: Opt-in autopilot with explicit failure

`enable_autopilot` defaults to `false` in `AppConfig`, `ControlPlaneConfig` and
`ControlPlane`. `evaluate_autopilot` and `execute_autopilot_action` return
`FailedPrecondition("autopilot is disabled; set enable_autopilot=true")` while
disabled. The controller only starts the background evaluation loop when the
flag is true; rule application and metrics remain available for inspection.
The default evaluation interval is 30 seconds and is validated as positive.

### AD-2: Strict rule model with CRD aliases

The CRD uses camelCase (`cooldownSeconds`, `dryRun`, `approvalRequired`) and
the Rust parser accepts snake_case aliases for compatibility. Rule validation
rejects unknown metrics, invalid operators, non-finite thresholds, unknown
actions, invalid action parameters, empty conditions/actions, bad selectors
and invalid names before a rule reaches the engine. Selectors are `*`,
`volume:<id|name>`, `pool:<node>` and `node:<node>`; `volumes` is accepted as
an alias for `volume`.

### AD-3: In-memory metric store and pure metric helpers

`MetricStore` keeps the latest sample per `(metric, resource_type, resource_id,
node_name)` key. `replace` is used for full cluster collections, `upsert` for
agent node samples, and `query` filters every non-empty query field and sorts
results deterministically. Volume usage is the average used bytes of healthy
replicas divided by the volume capacity. Pool usage comes from control-plane
node accounting (`capacity_bytes`, `used_bytes`). The same values are pushed to
Prometheus gauges by `sync_state_metrics`, so gRPC/CLI and `/metrics` agree.

### AD-4: Deterministic engine and executor abstraction

`AutopilotEngine::evaluate_at(resources, executor, metrics, timestamp_ms)`
takes an explicit clock for tests; `evaluate` uses the wall clock. The engine
is independent of the control plane through the `AutopilotActionExecutor`
trait. `ControlPlane` implements it by calling its own `expand_volume`,
`add_replica`, `expand_pool` and alert path. `add_replica` rolls back replicas
created earlier in the operation if a later replica creation or sync fails, so
autopilot inherits the existing atomicity guarantees.

### AD-5: Safety before execution

Every matching action is planned first (`expandVolume`, `addReplica`,
`expandPool`, `alert`), then checked against the safety policy and any
rule-level parameters (`max_size_bytes`, `max_capacity_bytes`,
`max_replication_factor`). Defaults are 1 TiB maximum volume expansion, 16 TiB
maximum pool capacity, replication factor at most the platform maximum (5),
32 actions per evaluation cycle, 3 attempts per action and a 100 ms base
backoff. Cooldowns are keyed by rule, resource type, resource id and action
type. Dry-run is active when the engine setting, the rule or the action
parameter requests it. Approval-required rules record `PendingApproval` and do
not execute; a later manual request with the action id and `approved=true`
executes and updates the same audit entry.

### AD-6: Retries, failure alerts and bounded audit

Transient executor errors are retried up to the configured attempt count with
exponential backoff (`base * 2^(attempt-1)`, capped at a 1024 factor). Each
failed attempt increments `ksp_autopilot_action_errors_total` with the attempt
label. Consecutive failures are tracked per rule/resource/action; reaching the
threshold increments `ksp_autopilot_failure_alerts_total` and emits a warning.
A success clears the counter. Audit history is a bounded ring (default 1000
entries) with recent/filter/get/upsert/status APIs and JSON serialization used
by gRPC, CLI and `/audit`.

### AD-7: Provider-based HTTP without breaking existing services

`serve`, `serve_with_provider` and `serve_listener_with_provider` keep the
existing agent/CSI call sites working. A provider supplies `/status`,
`/audit` and a metric refresh hook. The control plane implements
`HttpProvider`; services without a provider return `503` for `/status` and
`/audit` while `/metrics`, `/healthz`, `/readyz` and `/` continue to work.
`/audit` defaults to 100 entries; an explicit `limit=0` returns an empty list.
Provider failures return `500` JSON errors and do not break `/metrics`.

### AD-8: CLI over the existing gRPC client

`ksp status`, `ksp metrics` and `ksp autopilot` use `GrpcControlClient` and the
`ControlApi` trait, so they work against a running controller without adding a
new transport. Defaults are `127.0.0.1:7000`, `KSP_CONTROL_PLANE_ENDPOINT` and
`KSP_AUTH_TOKEN`. `--json` is available for scripting. `ksp autopilot execute`
supports `--dry-run`, `--approval-required`, `--approved`, `--param key=value`
and `--action-id` for approving a pending action.

### AD-9: Operator CRD and finalizer

The operator lists `AutopilotRule` dynamic objects on each poll, adds the
`autopilot.ksp.io/rule-protection` finalizer, parses/validates the spec,
applies it through `ApplyAutopilotRule`, patches status and removes the
finalizer after a successful `DeleteAutopilotRule`. Invalid specs patch an
error status and are not sent to the control plane. Rules and history are
control-plane memory state; a controller restart requires re-applying CRDs.

## 3. AutopilotRule CRD and examples

The CRD is `autopilot.ksp.io/v1`, namespaced, plural `autopilotrules`, kind
`AutopilotRule`, short name `kspar`. `spec` requires `conditions` and
`actions`; supported metrics, operators, action types and parameter maps are
enumerated in `deploy/crds/crds.yaml` (237-313). Status is preserved as an
open object and written by the operator.

Five complete examples are provided:

| File | Purpose |
| --- | --- |
| `deploy/examples/autopilot-auto-expand-volume.yaml` | Expand volumes above 80% used by 20%. |
| `deploy/examples/autopilot-add-replica.yaml` | Add a replica when the replication factor is below 2. |
| `deploy/examples/autopilot-expand-pool.yaml` | Expand pools above 75% by 25% with a 32 GiB rule cap. |
| `deploy/examples/autopilot-pool-alert.yaml` | Emit an alert when a pool is above 85%. |
| `deploy/examples/autopilot-dry-run-approval.yaml` | Dry-run plus approval for volumes above 90%. |

Representative example:

```yaml
apiVersion: autopilot.ksp.io/v1
kind: AutopilotRule
metadata:
  name: auto-expand-volumes
  namespace: default
spec:
  selector: "volume:*"
  conditions:
    - metric: volume_used_percent
      operator: ">"
      threshold: 80
  actions:
    - type: expandVolume
      parameters:
        increment_percent: "20"
  cooldownSeconds: 300
  enabled: true
  dryRun: false
  approvalRequired: false
```

Dry-run plus approval:

```yaml
apiVersion: autopilot.ksp.io/v1
kind: AutopilotRule
metadata:
  name: dry-run-approval-expand
  namespace: default
spec:
  selector: "volume:*"
  conditions:
    - metric: volume_used_percent
      operator: ">"
      threshold: 90
  actions:
    - type: expandVolume
      parameters:
        increment_percent: "25"
  cooldownSeconds: 600
  enabled: true
  dryRun: true
  approvalRequired: true
```

Apply the CRD and examples:

```bash
kubectl apply -f deploy/crds/crds.yaml
kubectl apply -f deploy/rbac.yaml
kubectl apply -f deploy/examples/
kubectl get autopilotrules.autopilot.ksp.io
```

## 4. CLI output examples

All commands accept `--endpoint` and `--token` (or the
`KSP_CONTROL_PLANE_ENDPOINT` / `KSP_AUTH_TOKEN` environment variables) and
`--json`.

### `ksp status`

```text
$ ksp status
Kubernetes Storage Platform
nodes: 3 (3 ready), volumes: 4, capacity: 12.00 GiB used / 48.00 GiB total
autopilot: 2 rule(s), 7 history entr(ies), 0 pending approval(s)

┌────────┬────────┬───────────┬─────────┬──────────┬─────────┐
│ node   │ status │ capacity  │ used    │ free     │ devices │
├────────┼────────┼───────────┼─────────┼──────────┼─────────┤
│ node-a │ Ready  │ 16.00 GiB │ 4.00 GiB│ 12.00 GiB│ 1       │
│ node-b │ Ready  │ 16.00 GiB │ 4.00 GiB│ 12.00 GiB│ 1       │
│ node-c │ Ready  │ 16.00 GiB │ 4.00 GiB│ 12.00 GiB│ 1       │
└────────┴────────┴───────────┴─────────┴──────────┴─────────┘

last autopilot action: auto-expand-volumes expandVolume volume:vol-... -> Success (1766...)
status: Success
```

`ksp status --json` returns the same data as a `cluster` object plus an
`autopilot` object with rule/history/pending counts.

### `ksp metrics`

```text
$ ksp metrics --metric volume_used_percent
┌──────────────────────┬───────────────┬──────────────────────┬───────────┬────────┐
│ metric               │ resource_type │ resource_id          │ node_name │ value  │
├──────────────────────┼───────────────┼──────────────────────┼───────────┼────────┤
│ volume_used_percent  │ volume        │ vol-...              │ -         │ 83.2500│
└──────────────────────┴───────────────┴──────────────────────┴───────────┴────────┘
```

```text
$ ksp metrics --node-metrics node-a
Node node-a
pool: 4.00 GiB used / 16.00 GiB total (12.00 GiB free, 25.00% used)

┌──────────────┬────────────┬───────────────┬─────────────┬───────┐
│ volume       │ size       │ allocated     │ used_percent│ epoch │
├──────────────┼────────────┼───────────────┼─────────────┼───────┤
│ vol-...      │ 4.00 GiB   │ 4.00 GiB      │ 100.00%     │ 12    │
└──────────────┴────────────┴───────────────┴─────────────┴───────┘
```

### `ksp autopilot`

```text
$ ksp autopilot rules
┌─────────────────────┬────────────┬──────────────────────────────────┬──────────────┬──────────┬─────────┬─────────┬──────────┐
│ name                │ selector   │ conditions                       │ actions      │ cooldown │ enabled │ dry_run │ approval │
├─────────────────────┼────────────┼──────────────────────────────────┼──────────────┼──────────┼─────────┼─────────┼──────────┤
│ auto-expand-volumes │ volume:*   │ volume_used_percent > 80         │ expandVolume │ 300      │ true    │ false   │ false    │
│ pool-pressure-alert │ pool:*     │ pool_used_percent > 85           │ alert        │ 60       │ true    │ false   │ false    │
└─────────────────────┴────────────┴──────────────────────────────────┴──────────────┴──────────┴─────────┴─────────┴──────────┘
```

```text
$ ksp autopilot history --limit 5
┌──────────────┬─────────────────────┬──────────────┬──────────────────┬─────────┬─────────┬──────────────────────────┐
│ timestamp_ms │ rule                │ action       │ target           │ status  │ dry_run │ message                  │
├──────────────┼─────────────────────┼──────────────┼──────────────────┼─────────┼─────────┼──────────────────────────┤
│ 1766...      │ auto-expand-volumes │ expandVolume │ volume:vol-...   │ Success │ false   │ expanded volume ...      │
│ 1766...      │ pool-pressure-alert │ alert        │ pool:node-a      │ Success │ false   │ alert emitted ...        │
└──────────────┴─────────────────────┴──────────────┴──────────────────┴─────────┴─────────┴──────────────────────────┘
```

Manual execution and approval:

```bash
ksp autopilot execute --action alert --target-type pool --target-id node-a \
  --rule manual-alert --param message="maintenance" --dry-run
ksp autopilot execute --action-id act-... --action alert --target-type pool \
  --target-id node-a --rule manual-alert --approved
```

`execute` prints `status`, `executed`, `dry-run`, `message`, optional `error`
and the action's previous/new state; `--json` returns the full response.

## 5. HTTP examples

The controller serves metrics/health plus the provider-backed endpoints on
`metrics_bind` (default `127.0.0.1:9100`; the CLI/control-plane endpoint is
separate).

### `GET /status`

```bash
curl -s http://127.0.0.1:9100/status | jq
```

```json
{
  "status": "ok",
  "version": "0.1.0",
  "timestamp_ms": 1766000000000,
  "nodes": { "total": 1, "ready": 1, "offline": 0 },
  "volumes": { "total": 1, "healthy": 1, "degraded": 0, "failed": 0 },
  "capacity": {
    "total_bytes": 16777216,
    "used_bytes": 4194304,
    "available_bytes": 12582912,
    "used_percent": 25.0
  },
  "autopilot": {
    "enabled": true,
    "dry_run": false,
    "approval_required": false,
    "evaluation_interval_ms": 30000,
    "rules": 1,
    "history_count": 1,
    "pending_approvals": 0,
    "last_action": {
      "action_id": "act-...",
      "rule_name": "auto-expand",
      "action_type": "expandVolume",
      "target_type": "volume",
      "target_id": "vol-...",
      "status": "Success",
      "dry_run": false,
      "approval_required": false,
      "message": "expanded volume ...",
      "parameters": { "increment_percent": "50" },
      "timestamp_ms": 1766000000000,
      "error": "",
      "previous_state": "4194304",
      "new_state": "6291456"
    }
  }
}
```

### `GET /audit`

```bash
curl -s 'http://127.0.0.1:9100/audit?limit=10' | jq
```

```json
{
  "actions": [
    {
      "action_id": "act-...",
      "rule_name": "auto-expand",
      "action_type": "expandVolume",
      "target_type": "volume",
      "target_id": "vol-...",
      "status": "Success",
      "dry_run": false,
      "approval_required": false,
      "message": "expanded volume ...",
      "parameters": { "increment_percent": "50" },
      "timestamp_ms": 1766000000000,
      "error": "",
      "previous_state": "4194304",
      "new_state": "6291456"
    }
  ],
  "count": 1,
  "limit": 10
}
```

`/audit` returns `503` without a provider, `500` on provider errors and an
empty `actions` list for an explicit `limit=0`.

### `GET /metrics`

```bash
curl -s http://127.0.0.1:9100/metrics | grep -E 'ksp_(node|volume|pool|replica|autopilot)'
```

```text
ksp_node_healthy{node="node-a"} 1
ksp_node_last_heartbeat_age_seconds{node="node-a"} 0.42
ksp_pool_capacity_bytes{node="node-a"} 16777216
ksp_pool_used_bytes{node="node-a"} 4194304
ksp_pool_free_bytes{node="node-a"} 12582912
ksp_pool_used_percent{node="node-a"} 25
ksp_pool_available_bytes{node="node-a"} 12582912
ksp_volume_capacity_bytes{volume="vol-..."} 6291456
ksp_volume_used_bytes{volume="vol-..."} 4194304
ksp_volume_used_percent{volume="vol-..."} 66.6667
ksp_volume_healthy_replicas{volume="vol-..."} 1
ksp_volume_replication_factor{volume="vol-..."} 1
ksp_replica_health{volume="vol-..."} 1
ksp_autopilot_rules 1
ksp_autopilot_evaluations_total 1
ksp_autopilot_actions_total{action="expandVolume",rule="auto-expand",status="success"} 1
ksp_autopilot_alerts_total{rule="pool-pressure",target="pool:node-a"} 1
ksp_autopilot_pending_approvals 0
```

Dry-run, approval, cooldown, skip and failure families
(`ksp_autopilot_dry_run_total`, `ksp_autopilot_pending_approvals_total`,
`ksp_autopilot_cooldown_skips_total`, `ksp_autopilot_skipped_total`,
`ksp_autopilot_action_errors_total`, `ksp_autopilot_failure_alerts_total`)
appear after the corresponding event occurs.

## 6. Tests

### Existing vs new breakdown

| Test binary | Existing | New Phase 4 | Total |
| --- | ---: | ---: | ---: |
| Library unit tests (`src/lib.rs`) | 185 | 2 | 187 |
| `tests/autopilot_e2e.rs` | 0 | 3 | 3 |
| `tests/autopilot_safety_tests.rs` | 0 | 13 | 13 |
| `tests/autopilot_tests.rs` | 0 | 14 | 14 |
| `tests/cli_tests.rs` | 0 | 10 | 10 |
| `tests/clone_tests.rs` | 24 | 0 | 24 |
| `tests/controlplane_flow.rs` | 3 | 0 | 3 |
| `tests/e2e_failure_recovery.rs` | 8 | 0 | 8 |
| `tests/failure_domain_placement.rs` | 14 | 0 | 14 |
| `tests/fencing_enforcement.rs` | 16 | 0 | 16 |
| `tests/group_snapshot_tests.rs` | 22 | 0 | 22 |
| `tests/metrics_tests.rs` | 0 | 8 | 8 |
| `tests/nbd_data_path.rs` | 6 | 0 | 6 |
| `tests/replication_correctness.rs` | 40 | 0 | 40 |
| `tests/resize_tests.rs` | 25 | 0 | 25 |
| `tests/snapshot_tests.rs` | 24 | 0 | 24 |
| Binary unit tests (`src/main.rs`) | 0 | 0 | 0 |
| **Total** | **367** | **50** | **417** |

All 417 tests pass; 0 failed. `cargo fmt --check` exits 0 with no diff.
Compiler warnings are zero.

### Coverage summary

- `tests/autopilot_tests.rs` (14): CRD camelCase/snake_case parsing and
  defaults, missing/unknown fields, metric/operator/action validation,
  selector matching, condition boundaries, volume/pool snapshots and metric
  maps, supported metric registry, action planning/validation, cooldown
  tracking, bounded audit history and filtering, rule evaluation for
  expand/addReplica/expandPool/alert, disabled rules and unmatched conditions.
- `tests/autopilot_safety_tests.rs` (13): config defaults and opt-in flag,
  safety policy defaults/validation, global and rule-level size/replica limits,
  dry-run rule and engine overrides, approval pending state, retry/backoff and
  exhausted retries, repeated-failure alert metrics and reset on success,
  cooldown windows, max-actions-per-cycle cap, invalid parameter rejection,
  manual execution/approval/error paths.
- `tests/metrics_tests.rs` (8): volume/pool metric collection with reported
  usage, query filtering and unknown metrics, `GetMetrics` RPC, node metrics
  RPC and agent samples, metric store replace/upsert/clear semantics, enhanced
  Prometheus families, `/status` + `/audit` + `/metrics` provider routes,
  missing-provider 503s and provider-error 500s.
- `tests/cli_tests.rs` (10): parameter parsing, byte/timestamp formatting,
  status JSON/table, metric query/node metric JSON/table, autopilot
  rules/history/overview rendering, manual dry-run/approval execution, gRPC
  round-trip, auth enforcement, real `ksp` binary subcommands and connection
  error handling.
- `tests/autopilot_e2e.rs` (3): real control-plane auto-expand plus HTTP and
  CLI visibility, replica auto-add plus pool alert with real agent replicas,
  and dry-run with no state change plus audit/status/metrics assertions.

## 7. Deviations, issues and limits

1. **Autopilot state is in memory.** Rules, cooldowns, consecutive-failure
   counters and audit history live in `AutopilotEngine` and are lost on
   controller restart. The operator re-applies CRDs on the next poll, but
   history and cooldown state do not survive. There is no persistence for the
   metric store either; it holds the latest samples only.
2. **Single controller assumption.** Like the rest of the control plane,
   autopilot has no leader election or consensus. Running multiple controllers
   against the same cluster can evaluate rules more than once.
3. **`expandPool` is logical capacity accounting.** The control-plane
   `expand_pool` updates `StorageNode.capacity_bytes` and validates it against
   used bytes; it does not provision or format physical capacity on the agent.
   Real pool growth still depends on the underlying device/pool expansion.
4. **No approval UI.** Approval is an audit/CLI workflow: a pending action is
   recorded and must be approved with `ksp autopilot execute --action-id ...
   --approved`. There is no Kubernetes admission webhook or external approval
   service.
5. **Retry semantics.** Retries cover executor errors for one planned action;
   there is no idempotency key across controller restarts, and the backoff uses
   `tokio::time::sleep` inside the evaluation loop. A very large retry/backoff
   configuration can delay a cycle.
6. **Metric freshness.** `/metrics` refreshes from durable state on each
   scrape when a provider is present; node samples come from the agent RPC and
   may be older than the scrape. There is no Prometheus server or time-series
   database in this repository.
7. **CRD operator polling.** The operator polls every 5 seconds and does not
   watch; status/finalizer updates can lag. Invalid rules are reported in
   status and are not applied.
8. **Rule scope.** Conditions are ANDed; there are no OR groups, rate windows,
   historical trends or cross-resource predicates. Actions are limited to
   expandVolume, addReplica, expandPool and alert. Shrink is rejected, and
   there is no cross-volume transaction.
9. **HTTP compatibility.** `/status` and `/audit` are only meaningful when a
   provider is configured (the controller); agents and CSI return `503` for
   those paths. `/metrics` and health endpoints remain available everywhere.
10. **Validation scope.** No Kind/privileged validation was run for autopilot
    actions against real devices. Tests use in-process agents, temporary pool
    directories and real control-plane state/persistence paths.
11. **Pre-existing timing sensitivity.** During full parallel test runs, two
    existing timing-sensitive tests (`controlplane_flow` offline rebuild and
    `replication_correctness` rebuild source selection) were observed to fail
    once under host load; each passed standalone and the final full run was
    green. No Phase 4 code path is shared with those tests.

## 8. Blockers

None for the implemented Phase 4 scope. Follow-up work is listed above:
persistent autopilot state/history, leader election, physical pool growth,
watch-based operator reconciliation and privileged/Kind validation.

## 9. Commands run

```bash
# in WSL Ubuntu at /home/amir/kubernetes-storage
cargo fmt --check
cargo check --all-targets
cargo test --all-targets
```

## 10. Full test output

```text
    Finished `test` profile [unoptimized + debuginfo] target(s) in 1.16s
     Running unittests src/lib.rs (target/debug/build/kubernetes-storage/76eba9bad6db0911/out/kubernetes_storage-76eba9bad6db0911)

running 187 tests
test agent::auth::tests::allows_pool_scoped_targets ... ok
test agent::auth::tests::mount_operations_require_explicit_policy ... ok
test agent::auth::tests::rejects_paths_outside_pool_root_and_traversal ... ok
test agent::auth::tests::destructive_classification ... ok
test agent::auth::tests::rejects_raw_device_targets ... ok
test agent::auth::tests::token_authentication_is_enforced ... ok
test controlplane::metrics::tests::store_replaces_and_filters_metrics ... ok
test controlplane::scheduler::tests::fails_when_not_enough_nodes ... ok
test agent::service::tests::rejects_invalid_volume_ids_and_raw_devices ... ok
test agent::service::tests::create_write_read_delete_replica ... ok
test controlplane::scheduler::tests::falls_back_when_a_domain_cannot_be_satisfied ... ok
test autopilot::rule::tests::proto_round_trip_preserves_rule ... ok
test controlplane::scheduler::tests::honours_allowed_and_excluded_nodes ... ok
test agent::service::tests::stale_epoch_writes_are_rejected ... ok
test controlplane::scheduler::tests::places_each_replica_on_a_distinct_node ... ok
test controlplane::scheduler::tests::prefers_nodes_with_more_free_space ... ok
test controlplane::scheduler::tests::skips_not_ready_and_insufficient_capacity_nodes ... ok
test controlplane::scheduler::tests::spreads_replicas_across_failure_domains ... ok
test controlplane::state::tests::epoch_counter_is_monotonic ... ok
test agent::service::tests::checksum_errors_are_counted ... ok
test controlplane::state::tests::corrupt_state_is_rejected ... ok
test controlplane::state::tests::truncation_is_rejected ... ok
test controlplane::state::tests::state_round_trips ... ok
test agent::service::tests::expand_replica_grows_volume ... ok
test core::config::tests::data_path_parsing_is_strict ... ok
test core::config::tests::config_file_round_trips_with_defaults ... ok
test core::config::tests::default_config_is_valid ... ok
test core::config::tests::missing_config_file_is_an_error ... ok
test core::config::tests::nbd_defaults_are_conservative ... ok
test core::domain::tests::access_mode_parsing_is_strict ... ok
test core::config::tests::new_config_fields_deserialize_with_defaults ... ok
test core::domain::tests::spec_validation_rejects_bad_sizes_and_factors ... ok
test core::domain::tests::volume_fails_below_quorum ... ok
test core::domain::tests::volume_is_available_when_all_replicas_healthy ... ok
test core::domain::tests::volume_is_degraded_between_quorum_and_target ... ok
test core::domain::tests::volume_without_replicas_is_pending ... ok
test core::error::tests::error_message_is_correct ... ok
test core::error::tests::errors_map_to_grpc_codes ... ok
test core::health::tests::condition_is_stamped_with_time ... ok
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
test csi::controller::tests::rejects_block_capability_and_unknown_access_mode ... ok
test csi::controller::tests::expand_rounds_up_and_reports_growth ... ok
test csi::identity::tests::reports_plugin_info_and_capabilities ... ok
test csi::controller::tests::snapshots_and_modify_are_unimplemented ... ok
test csi::controller::tests::create_volume_validates_inputs_and_creates_through_control_plane ... ok
test csi::controller::tests::publish_requires_local_replica_and_detach_is_idempotent ... ok
test csi::node::tests::export_failure_does_not_touch_the_mount_backend ... ok
test csi::controller::tests::delete_is_idempotent_and_list_volumes_paginates ... ok
test csi::node::tests::expand_rounds_capacity_up_to_mib ... ok
test csi::node::tests::mount_operations_need_policy_enabled ... ok
test csi::node::tests::publish_requires_staged_volume_and_reports_failures ... ok
test csi::node::tests::exported_volume_expansion_is_rejected ... ok
test csi::node_mount::tests::device_staging_rejects_non_nbd_before_touching_the_filesystem ... ok
test csi::node_mount::tests::header_classification_detects_known_formats ... ok
test csi::node::tests::stage_publish_stats_unpublish_unstage_flow ... ok
test csi::node_mount::tests::nbd_device_validation_is_strict ... ok
test csi::node::tests::stage_requires_local_replica_and_valid_paths ... ok
test csi::node::tests::exported_device_stage_and_unstage_release_the_device ... ok
test csi::node::tests::sync_stage_rejects_the_exporter_path ... ok
test csi::node::tests::exported_stage_failure_releases_the_device ... ok
test engine::metadata::tests::corrupt_snapshot_is_rejected ... ok
test engine::metadata::tests::journal_replays_records_and_stops_at_corruption ... ok
test engine::metadata::tests::rejects_double_allocated_physical_extent ... ok
test engine::metadata::tests::compaction_truncates_journal ... ok
test engine::metadata::tests::rejects_out_of_range_physical_extent ... ok
test engine::metadata::tests::snapshot_round_trips ... ok
test engine::metadata::tests::replayed_records_older_than_snapshot_are_skipped ... ok
test engine::metadata::tests::truncated_snapshot_is_rejected ... ok
test engine::pool::tests::create_rejects_invalid_geometry ... ok
test engine::pool::tests::create_volume_is_idempotent_for_same_size ... ok
test engine::pool::tests::content_checksum_tracks_allocated_data ... ok
test engine::pool::tests::cleans_orphan_files_on_open ... ok
test engine::pool::tests::concurrent_writes_are_serialized_safely ... ok
test engine::pool::tests::create_write_read_round_trip ... ok
test engine::pool::tests::detects_corrupted_data_on_read_and_scrub ... ok
test engine::pool::tests::detects_non_zero_data_in_unwritten_block ... ok
test engine::pool::tests::opening_non_pool_directory_fails ... ok
test engine::pool::tests::capacity_exhaustion_fails_atomically ... ok
test engine::pool::tests::open_fails_when_volume_data_file_is_missing ... ok
test engine::pool::tests::epoch_fencing_rejects_stale_writers ... ok
test engine::pool::tests::rejects_invalid_volume_paths ... ok
test engine::pool::tests::expand_volume_grows_data_and_checksum_files ... ok
test engine::pool::tests::recovers_from_torn_journal_tail ... ok
test engine::pool::tests::delete_releases_extents_and_is_idempotent ... ok
test engine::pool::tests::rejects_volume_larger_than_pool ... ok
test engine::pool::tests::rejects_unaligned_and_out_of_bounds_io ... ok
test kubernetes::node::tests::node_without_ready_condition_is_not_ready ... ok
test kubernetes::node::tests::node_without_name_is_rejected ... ok
test kubernetes::node::tests::ready_node_is_detected_correctly ... ok
test engine::pool::tests::survives_reopen_without_compaction ... ok
test nbd::backend::tests::range_and_alignment_are_checked ... ok
test engine::pool::tests::survives_reopen_after_compaction_and_new_writes ... ok
test nbd::device::tests::attach_configures_device_and_drop_releases_it ... ok
test nbd::device::tests::busy_device_falls_through_to_the_next_one ... ok
test nbd::device::tests::configuration_failure_never_installs_the_socket ... ok
test nbd::backend::tests::write_below_quorum_fails ... ok
test nbd::device::tests::do_it_spawn_failure_clears_the_socket ... ok
test nbd::device::tests::invalid_spec_is_rejected_before_any_device_is_opened ... ok
test nbd::device::tests::no_devices_is_an_error ... ok
test nbd::backend::tests::write_and_read_are_replicated ... ok
test nbd::export::tests::attach_failure_leaves_no_export ... ok
test engine::pool::tests::partial_failure_does_not_leak_extents ... ok
test nbd::export::tests::invalid_volume_ids_are_rejected ... ok
test nbd::backend::tests::newer_epoch_is_refreshed_and_write_retried ... ok
test nbd::protocol::tests::command_and_flags_are_split_from_type ... ok
test nbd::protocol::tests::reads_and_writes_frames_over_a_stream ... ok
test nbd::protocol::tests::reply_round_trips_and_rejects_bad_magic ... ok
test nbd::protocol::tests::request_rejects_bad_magic ... ok
test nbd::protocol::tests::request_round_trips_with_fua ... ok
test nbd::protocol::tests::reads_clean_eof_as_none_and_partial_header_as_error ... ok
test nbd::export::tests::export_is_idempotent_and_unexport_releases_the_device ... ok
test nbd::route::tests::epoch_invalidation_only_removes_matching_entry ... ok
test nbd::backend::tests::flush_requires_a_quorum_of_healthy_agents ... ok
test nbd::route::tests::invalidation_forces_refetch ... ok
test nbd::route::tests::fresh_cache_does_not_refetch ... ok
test nbd::export::tests::shutdown_all_cancels_and_releases_exports ... ok
test nbd::route::tests::mismatched_volume_id_is_rejected ... ok
test nbd::route::tests::refresh_bypasses_a_fresh_entry ... ok
test nbd::route::tests::source_error_is_not_cached ... ok
test nbd::server::tests::abrupt_disconnect_ends_the_session_cleanly ... ok
test nbd::server::tests::backend_error_is_returned_as_eio ... ok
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
test operator::reconciler::tests::cluster_node_and_pool_status_are_mirrored ... ok
test observability::http::tests::serves_metrics_and_health ... ok
test operator::reconciler::tests::creates_volume_once_and_is_idempotent ... ok
test nbd::route::tests::fetch_timeout_is_reported ... ok
test operator::reconciler::tests::deletion_removes_volume_and_allows_finalizer_removal ... ok
test operator::reconciler::tests::expands_when_spec_grows ... ok
test nbd::route::tests::ttl_expiry_refetches ... ok
test operator::reconciler::tests::operator_interval_is_stored ... ok
test operator::reconciler::tests::reconcile_volume_reports_control_plane_errors ... ok
test replication::coordinator::tests::quorum_calculation ... ok
test replication::coordinator::tests::sync_replica_fails_when_target_is_stale_or_missing ... ok
test replication::coordinator::tests::stale_epoch_write_is_reported_as_fenced ... ok
test replication::coordinator::tests::write_fails_below_quorum ... ok
test replication::lease::tests::lease_expiry_is_inclusive_at_expiry_time ... ok
test replication::lease::tests::lease_round_trips_through_proto ... ok
test nbd::server::tests::request_timeout_replies_eio_and_keeps_the_session ... ok
test replication::coordinator::tests::sync_replica_copies_and_verifies_data ... ok
test nbd::backend::tests::quorum_timeout_returns_timeout ... ok
test storage::discovery::mount_resolver::tests::preserves_mount_without_block_device ... ok
test replication::coordinator::tests::write_tolerates_one_failed_replica_out_of_three ... ok
test replication::coordinator::tests::write_requires_quorum_and_reads_back ... ok
test storage::discovery::mount_resolver::tests::repeated_mounts_resolve_to_same_device ... ok
test storage::discovery::mount_resolver::tests::resolves_mount_to_block_device ... ok
test storage::discovery::sysfs::tests::marks_mounted_device_as_in_use ... ok
test storage::discovery::sysfs::tests::parses_bool_values ... ok
test storage::discovery::sysfs::tests::scans_missing_block_directory_as_error ... ok
test storage::discovery::sysfs::tests::unknown_information_stays_unknown ... ok
test storage::discovery::sysfs::tests::discovers_disks_partitions_and_virtual_devices ... ok
test storage::discovery::sysfs::tests::resolver_follows_dev_block_symlink_and_rejects_escape ... ok
test storage::discovery::sysfs::tests::validates_major_minor ... ok
test storage::discovery::sysfs::tests::zero_sized_device_is_not_usable ... ok
test storage::discovery::sysfs::tests::resolver_finds_device_via_dev_file ... ok
test storage::discovery::sysfs::tests::removable_device_is_not_usable ... ok
test storage::filesystem::tests::decodes_backslashes ... ok
test storage::discovery::tests::collects_inventory_and_resolves_mounts ... ok
test storage::discovery::tests::same_device_mounted_twice_counts_once ... ok
test storage::filesystem::tests::decodes_spaces_in_mount_paths ... ok
test storage::filesystem::tests::ext4_is_local_candidate ... ok
test storage::filesystem::tests::iso9660_is_read_only_image ... ok
test storage::filesystem::tests::nfs_is_shared ... ok
test storage::filesystem::tests::parses_mountinfo_correctly ... ok
test storage::filesystem::tests::parses_mountinfo_with_escaped_mount_point ... ok
test storage::filesystem::tests::rejects_invalid_mountinfo ... ok
test storage::filesystem::tests::tmpfs_is_virtual ... ok
test storage::filesystem::tests::unknown_filesystem_is_other ... ok
test nbd::server::tests::shutdown_waits_for_an_inflight_write ... ok
test agent::service::tests::health_and_inventory_work ... ok

test result: ok. 187 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.35s

     Running unittests src/main.rs (target/debug/build/kubernetes-storage/7c8f52d4be76d48c/out/ksp-7c8f52d4be76d48c)

running 0 tests

test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s

     Running tests/autopilot_e2e.rs (target/debug/build/kubernetes-storage/2370d6a956acc929/out/autopilot_e2e-2370d6a956acc929)

running 3 tests
test dry_run_rule_prevents_changes_and_records_audit ... ok
test replica_auto_add_and_pool_alert_run_end_to_end ... ok
test auto_expand_action_is_visible_via_http_and_cli ... ok

test result: ok. 3 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.06s

     Running tests/autopilot_safety_tests.rs (target/debug/build/kubernetes-storage/d29e60dc4b551a75/out/autopilot_safety_tests-d29e60dc4b551a75)

running 13 tests
test dry_run_engine_setting_overrides_rule_flag ... ok
test engine_fails_after_exhausting_retries ... ok
test dry_run_rule_records_action_without_executing ... ok
test cooldown_skips_repeated_actions_until_window_expires ... ok
test safety_policy_defaults_and_validation ... ok
test approval_required_rule_records_pending_approval ... ok
test max_actions_per_cycle_caps_multi_resource_actions ... ok
test safety_policy_enforces_global_protocol_limits ... ok
test invalid_action_parameters_are_rejected_without_calling_executor ... ok
test manual_execution_supports_approval_and_validates_requests ... ok
test safety_policy_enforces_rule_specific_parameter_limits ... ok
test repeated_failures_emit_alert_metric_and_success_resets_counter ... ok
test engine_retries_transient_failures_with_backoff_then_succeeds ... ok

test result: ok. 13 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s

     Running tests/autopilot_tests.rs (target/debug/build/kubernetes-storage/93e55a2a0dc1739c/out/autopilot_tests-93e55a2a0dc1739c)

running 14 tests
test action_plans_compute_targets_and_validate_inputs ... ok
test audit_log_is_bounded_filters_and_updates_actions ... ok
test condition_operators_handle_boundaries ... ok
test cooldown_tracker_blocks_until_window_expires ... ok
test engine_evaluates_matching_rule_and_executes_action ... ok
test engine_skips_disabled_rules_and_unmatched_conditions ... ok
test pool_snapshot_metrics_and_supported_metric_registry ... ok
test rule_spec_accepts_snake_case_aliases ... ok
test rule_spec_parses_camel_case_crd_with_defaults ... ok
test rule_spec_rejects_missing_conditions_or_actions ... ok
test rule_spec_rejects_unknown_metrics_operators_and_bad_action_parameters ... ok
test selector_parses_and_matches_resources ... ok
test volume_snapshot_and_metric_map_use_healthy_replica_average ... ok
test engine_executes_add_replica_expand_pool_and_alert_actions ... ok

test result: ok. 14 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s

     Running tests/cli_tests.rs (target/debug/build/kubernetes-storage/6fbd9e4d11690490/out/cli_tests-6fbd9e4d11690490)

running 10 tests
test format_helpers_render_units_and_timestamps ... ok
test parse_parameters_parses_and_rejects_invalid_items ... ok
test cli_reports_connection_errors_without_panicking ... ok
test status_render_supports_json_and_table ... ok
test autopilot_execute_renders_dry_run_and_approval_results ... ok
test autopilot_render_overview_rules_and_history ... ok
test metrics_render_supports_filters_node_metrics_and_json ... ok
test grpc_server_enforces_configured_auth_token ... ok
test grpc_cli_round_trip_exposes_status_metrics_and_autopilot ... ok
test binary_cli_subcommands_query_running_control_plane ... ok

test result: ok. 10 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.21s

     Running tests/clone_tests.rs (target/debug/build/kubernetes-storage/cd8f24293fdc6db3/out/clone_tests-cd8f24293fdc6db3)

running 24 tests
test clone_creation_is_idempotent_and_validates_inputs ... ok
test clone_initially_shares_extents_with_snapshot ... ok
test clone_of_sparse_snapshot_reads_zeros ... ok
test clone_reads_snapshot_data ... ok
test clone_state_survives_reopen_after_writes_and_snapshot_delete ... ok
test csi_create_volume_rejects_unknown_snapshot_and_volume_source ... ok
test clone_refcounts_are_consistent_after_writes_and_deletes ... ok
test csi_snapshot_clone_rejected_when_disabled ... ok
test clone_created_after_source_volume_delete ... ok
test deleting_clone_keeps_snapshot_data ... ok
test deleting_source_snapshot_keeps_modified_clone_data ... ok
test disabled_snapshot_feature_rejects_clone ... ok
test deleting_source_snapshot_keeps_unmodified_clone_data ... ok
test clone_rejects_missing_snapshot_and_insufficient_capacity ... ok
test multiple_clones_are_independent ... ok
test clone_rejects_duplicate_name_with_different_snapshot ... ok
test csi_create_volume_from_snapshot_can_expand_larger_request ... ok
test subsequent_clone_writes_modify_only_the_clone ... ok
test csi_create_volume_from_snapshot_creates_clone ... ok
test write_to_clone_does_not_change_snapshot_or_source ... ok
test health_after_clone_failures_keeps_original_volume_readable ... ok
test replicated_clone_survives_source_snapshot_delete ... ok
test replicated_clone_writes_are_independent_of_source_and_snapshot ... ok
test replicated_clone_has_all_replicas_with_snapshot_data ... ok

test result: ok. 24 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.09s

     Running tests/controlplane_flow.rs (target/debug/build/kubernetes-storage/51b88e90758541f4/out/controlplane_flow-51b88e90758541f4)

running 3 tests
test create_is_atomic_when_a_node_agent_is_missing ... ok
test create_write_read_persist_delete_across_three_nodes ... ok
test offline_node_replica_is_rebuilt_with_data ... ok

test result: ok. 3 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.07s

     Running tests/e2e_failure_recovery.rs (target/debug/build/kubernetes-storage/b3d5c41fa28bb071/out/e2e_failure_recovery-b3d5c41fa28bb071)

running 8 tests
test quorum_read_after_failure_returns_committed_data_without_stale ... ok
test quorum_loss_returns_eio_for_writes_and_reads ... ok
test volume_creation_places_replicas_across_domains_and_nbd_replicates ... ok
test node_failure_is_detected_and_volume_stays_available ... ok
test node_return_is_detected_by_heartbeat ... ok
test failed_node_returns_and_replica_rebuilds_with_fence_and_sequence ... ok
test lease_transfer_after_owner_failure_fences_old_owner ... ok
test lease_renewal_keeps_owner_writable_past_ttl ... ok

test result: ok. 8 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.16s

     Running tests/failure_domain_placement.rs (target/debug/build/kubernetes-storage/92bac2e2b5e25e53/out/failure_domain_placement-92bac2e2b5e25e53)

running 14 tests
test empty_failure_domains_fall_back_to_node_id ... ok
test explicit_failure_domains_are_exposed ... ok
test placement_falls_back_when_racks_are_insufficient ... ok
test placement_honours_allowed_nodes_with_domains ... ok
test placement_falls_back_when_zones_are_insufficient ... ok
test placement_keeps_node_anti_affinity_when_domains_match ... ok
test placement_spreads_replicas_across_distinct_racks ... ok
test placement_spreads_replicas_across_distinct_hosts ... ok
test placement_spreads_replicas_across_distinct_availability_zones ... ok
test placement_ignores_not_ready_nodes_in_domains ... ok
test placement_prefers_free_space_within_zone_constraints ... ok
test register_node_persists_and_reports_failure_domains ... ok
test create_volume_places_replicas_across_availability_zones ... ok
test rebuild_places_replacement_in_a_different_failure_domain ... ok

test result: ok. 14 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.06s

     Running tests/fencing_enforcement.rs (target/debug/build/kubernetes-storage/93cee62c51388561/out/fencing_enforcement-93cee62c51388561)

running 16 tests
test agent_accepts_read_with_valid_lease_and_epoch ... ok
test lease_release_fences_old_token_on_agent ... ok
test agent_rejects_read_with_future_epoch ... ok
test agent_rejects_write_with_invalid_fencing_token ... ok
test agent_rejects_read_with_invalid_fencing_token ... ok
test node_stage_requires_a_lease ... ok
test agent_rejects_write_with_stale_epoch ... ok
test agent_rejects_read_with_stale_epoch ... ok
test agent_rejects_write_with_wrong_lease_id ... ok
test lease_token_propagates_from_control_plane_to_agent ... ok
test stage_without_validator_keeps_legacy_behavior ... ok
test node_stage_rejects_lease_held_by_another_node ... ok
test node_stage_succeeds_with_valid_lease ... ok
test two_nodes_cannot_stage_the_same_volume_simultaneously ... ok
test second_pod_target_on_the_same_node_is_rejected ... ok
test node_stage_rejects_expired_lease ... ok

test result: ok. 16 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.07s

     Running tests/group_snapshot_tests.rs (target/debug/build/kubernetes-storage/4ed5e780b0173011/out/group_snapshot_tests-4ed5e780b0173011)

running 22 tests
test group_snapshot_aborts_all_on_prepare_failure ... ok
test group_snapshot_disabled_feature_rejects_creation ... ok
test group_snapshot_aborts_all_on_commit_failure ... ok
test group_snapshot_creates_snapshots_for_three_volumes_at_same_sequence ... ok
test delete_group_snapshot_removes_all_snapshots_and_agent_files ... ok
test group_snapshot_after_data_writes_has_same_sequence_and_old_data ... ok
test group_snapshot_persists_and_deletes_after_restart ... ok
test group_snapshot_is_idempotent_by_name ... ok
test group_snapshot_after_volume_expand_uses_new_size ... ok
test group_snapshot_data_is_unchanged_after_volume_writes ... ok
test group_snapshot_allowed_while_lease_is_active ... ok
test group_snapshot_single_volume_and_delete_missing_group ... ok
test group_snapshot_validates_volume_list ... ok
test group_snapshot_isolation_between_volumes ... ok
test operator_reconcile_pvc_clone_creates_independent_volume ... ok
test group_snapshot_replicated_every_replica_holds_group_sequence ... ok
test group_snapshot_requires_committed_snapshots_readable ... ok
test operator_reconcile_snapshot_creates_and_deletes ... ok
test operator_reconcile_group_snapshot_creates_and_deletes ... ok
test group_snapshot_succeeds_with_one_prepare_failure_on_replicated_volume ... ok
test group_snapshot_then_clone_survives_group_delete ... ok
test multiple_group_snapshots_are_independent ... ok

test result: ok. 22 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.20s

     Running tests/metrics_tests.rs (target/debug/build/kubernetes-storage/4e4cb89d331bc279/out/metrics_tests-4e4cb89d331bc279)

running 8 tests
test metric_store_replace_upsert_and_clear_semantics ... ok
test collects_volume_and_pool_metrics_with_reported_usage ... ok
test control_plane_refresh_exposes_enhanced_prometheus_families ... ok
test node_metrics_rpc_collects_agent_pool_and_volume_stats ... ok
test metric_queries_filter_and_return_empty_for_unknown_metrics ... ok
test http_status_and_audit_are_unavailable_without_provider ... ok
test http_provider_errors_return_500_and_metrics_still_serves ... ok
test http_status_audit_and_metrics_use_control_plane_provider ... ok

test result: ok. 8 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.03s

     Running tests/nbd_data_path.rs (target/debug/build/kubernetes-storage/68985c738cba1a56/out/nbd_data_path-68985c738cba1a56)

running 6 tests
test nbd_abrupt_disconnect_cleans_up_the_session ... ok
test nbd_flush_below_quorum_returns_eio ... ok
test nbd_write_below_quorum_returns_eio ... ok
test nbd_uses_control_plane_route_and_replicates ... ok
test nbd_write_read_flush_replicates_to_all_nodes ... ok
test nbd_refreshes_route_after_epoch_change_and_retries ... ok

test result: ok. 6 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.02s

     Running tests/replication_correctness.rs (target/debug/build/kubernetes-storage/41f33bfeea2b2c75/out/replication_correctness-41f33bfeea2b2c75)

running 40 tests
test conflicting_lease_identity_at_same_epoch_is_rejected ... ok
test duplicate_sequence_with_different_request_is_rejected ... ok
test duplicate_sequence_with_same_request_is_idempotent ... ok
test lease_install_at_higher_epoch_fences_old_writer ... ok
test lease_install_requires_quorum ... ok
test acquire_lease_is_idempotent_for_same_request ... ok
test acquire_lease_grants_and_bumps_epoch ... ok
test lease_renew_extends_expiry_and_checks_identity ... ok
test out_of_order_sequence_is_rejected ... ok
test committed_sequence_requires_quorum_agreement ... ok
test leased_nbd_backend_writes_sequences_and_reads_quorum ... ok
test quorum_read_rejects_stale_applied_sequence ... ok
test quorum_read_rejects_wrong_epoch ... ok
test quorum_read_rejects_divergent_data ... ok
test quorum_read_returns_majority_data ... ok
test rebuild_is_refused_while_lease_is_active ... ok
test rebuild_aborts_without_committed_sequence_quorum ... ok
test rebuild_aborts_when_fence_quorum_fails ... ok
test expired_lease_cannot_be_renewed ... ok
test lease_expiry_allows_new_owner_at_higher_epoch ... ok
test release_lease_allows_new_owner_at_higher_epoch ... ok
test stale_epoch_versioned_write_is_rejected ... ok
test sequence_and_lease_survive_engine_reopen ... ok
test versioned_read_rejects_stale_and_future_epochs ... ok
test stale_lease_epoch_is_rejected ... ok
test versioned_read_returns_epoch_and_applied_sequence ... ok
test second_node_cannot_acquire_active_lease ... ok
test set_lease_replicas_installs_on_all_targets ... ok
test versioned_write_requires_an_installed_lease ... ok
test versioned_write_below_quorum_fails ... ok
test versioned_writes_advance_sequence_in_order ... ok
test versioned_write_reports_out_of_order_replica ... ok
test versioned_write_reports_stale_epoch_replicas ... ok
test wrong_fencing_token_is_rejected_on_write_and_read ... ok
test wrong_owner_or_lease_id_is_rejected ... ok
test versioned_write_requires_quorum_and_advances_sequence ... ok
test leased_nbd_backend_returns_eio_after_lease_expiry ... ok
test old_owner_cannot_write_after_lease_transfer ... ok
test leased_nbd_backend_renews_lease_while_active ... ok
test rebuild_sources_from_fence_acked_replica_at_committed_sequence ... ok

test result: ok. 40 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.23s

     Running tests/resize_tests.rs (target/debug/build/kubernetes-storage/4218f1dba04cc061/out/resize_tests-4218f1dba04cc061)

running 25 tests
test csi_expand_unknown_volume_returns_not_found ... ok
test expand_sparse_volume_does_not_allocate_extents ... ok
test expand_engine_rollback_restores_original_size_and_data ... ok
test expand_engine_is_atomic_when_out_of_space ... ok
test expand_engine_rejects_shrink_and_bad_sizes ... ok
test expand_volume_epoch_increases_monotonically ... ok
test expand_engine_volume_keeps_data_and_allows_new_writes ... ok
test expanded_volume_survives_reopen ... ok
test csi_controller_expand_updates_replicated_volume ... ok
test concurrent_writes_and_online_resize_do_not_lose_data ... ok
test resize_missing_volume_is_not_found ... ok
test expand_with_multiple_snapshots_preserves_all_snapshots ... ok
test resize_fails_when_capacity_is_insufficient ... ok
test resize_keeps_existing_snapshots_at_original_size ... ok
test resize_preserves_refcount_scrub_cleanliness ... ok
test resize_rejects_shrink_and_non_mib_sizes ... ok
test resize_does_not_require_or_drop_a_snapshot_feature_flag ... ok
test rollback_expand_unknown_volume_errors ... ok
test resize_persists_across_control_plane_restart ... ok
test resize_same_size_is_idempotent_and_keeps_epoch ... ok
test resize_is_allowed_while_a_lease_is_active ... ok
test replicated_resize_with_snapshot_preserves_snapshot ... ok
test resize_with_active_replicated_writes_keeps_data_intact ... ok
test resize_rolls_back_all_replicas_when_one_fails ... ok
test resize_volume_with_replication_grows_all_replicas ... ok

test result: ok. 25 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.07s

     Running tests/snapshot_tests.rs (target/debug/build/kubernetes-storage/d2f42be1c85ab224/out/snapshot_tests-d2f42be1c85ab224)

running 24 tests
test delete_snapshot_is_idempotent_and_read_fails_after_delete ... ok
test cow_allocates_new_extent_and_keeps_snapshot_reference ... ok
test corrupt_snapshot_extent_is_detected_on_read ... ok
test delete_snapshot_frees_unreferenced_extents ... ok
test refcount_scrub_reports_clean_and_detects_injected_anomalies ... ok
test prepared_snapshot_is_not_readable_until_committed ... ok
test disabled_snapshots_are_rejected_but_volume_io_keeps_working ... ok
test repeated_cow_writes_do_not_copy_the_same_extent_twice ... ok
test snapshot_and_cow_state_survive_engine_reopen ... ok
test multiple_snapshots_keep_separate_versions_and_refcounts ... ok
test snapshot_creation_is_idempotent_and_rejects_conflicting_ids ... ok
test control_plane_snapshot_rejects_missing_volume ... ok
test snapshot_captures_point_in_time_data ... ok
test csi_snapshot_create_list_delete_lifecycle ... ok
test grpc_control_plane_snapshot_round_trip_through_in_process_api ... ok
test sparse_extent_written_after_snapshot_reads_zero_in_snapshot ... ok
test snapshot_survives_source_volume_delete ... ok
test snapshot_metadata_persists_across_control_plane_restart ... ok
test write_after_snapshot_does_not_change_snapshot_data ... ok
test snapshot_and_delete_are_replicated_to_all_replicas ... ok
test replicated_snapshot_keeps_old_data_after_copy_on_write ... ok
test replicated_snapshot_exists_on_all_replicas_at_same_sequence ... ok
test snapshot_list_filters_by_volume_and_paginates ... ok
test write_latency_benchmark_zero_one_ten_snapshots ... ok

test result: ok. 24 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.31s
```
