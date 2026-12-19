#!/usr/bin/env bash
# Kind validation for the operator and control-plane CRD mirror.
#
# Runs the controller, three local agents and the operator as local processes,
# then creates a StorageVolume in the Kind cluster and checks that:
# 1. The operator creates the volume in the control plane.
# 2. Replicas appear as real LVM logical volumes in the configured VG
#    (requires root, lvm2 and an existing KSP_LVM_VG).
# 3. Status is mirrored back into the Kubernetes object.
# 4. Deleting the object deletes the LVM volume and removes the finalizer.
#
# This does NOT validate CSI pod mounts, NBD devices or NBD data-path I/O.
set -euo pipefail

BIN="${KSP_BIN:-./target/debug/ksp}"
NS="${KSP_NAMESPACE:-ksp-system}"
BASE="${KSP_TEST_DIR:-/tmp/ksp-kind-test}"
LVM_VG="${KSP_LVM_VG:-ksp}"
LV_PREFIX="${KSP_LVM_LV_PREFIX:-ksp}"
if ! command -v lvs >/dev/null 2>&1; then
  echo "FAIL: kind validation requires lvm2 (lvs not found)"
  exit 1
fi
if ! lvs --noheadings -o lv_name "$LVM_VG" >/dev/null 2>&1; then
  echo "FAIL: LVM volume group $LVM_VG not found; set KSP_LVM_VG to an existing VG created with root/lvm2"
  exit 1
fi
PIDS=()

cleanup() {
  for pid in "${PIDS[@]:-}"; do
    kill "$pid" 2>/dev/null || true
  done
  wait 2>/dev/null || true
  kubectl delete storagevolume --all -n "$NS" --ignore-not-found --wait=false --request-timeout=5s >/dev/null 2>&1 || true
  kubectl delete -f deploy/crds/crds.yaml --ignore-not-found --wait=false --request-timeout=5s >/dev/null 2>&1 || true
  kubectl delete namespace "$NS" --ignore-not-found --wait=false --request-timeout=5s >/dev/null 2>&1 || true
  rm -rf "$BASE"
}
trap cleanup EXIT

rm -rf "$BASE"
mkdir -p "$BASE"

echo "== version =="
"$BIN" version

echo "== apply CRDs =="
kubectl apply -f deploy/crds/crds.yaml

echo "== start controller =="
KSP_NODE_NAME=controller \
KSP_DATA_DIR="$BASE/controller" \
KSP_CONTROL_PLANE_BIND=127.0.0.1:37000 \
KSP_METRICS_BIND=127.0.0.1:39100 \
  "$BIN" controller >"$BASE/controller.log" 2>&1 &
PIDS+=($!)

for i in 0 1 2; do
  node="worker-$i"
  KSP_NODE_NAME="$node" \
  KSP_LVM_VG="$LVM_VG" \
  KSP_LVM_LV_PREFIX="$LV_PREFIX" \
  KSP_DATA_DIR="$BASE/$node" \
  KSP_POOL_ROOT="$BASE/$node/pools" \
  KSP_AGENT_BIND="127.0.0.1:3700$((i + 1))" \
  KSP_METRICS_BIND="127.0.0.1:3910$((i + 1))" \
  KSP_CONTROL_PLANE_ENDPOINT="http://127.0.0.1:37000" \
    "$BIN" agent >"$BASE/$node.log" 2>&1 &
  PIDS+=($!)
done
sleep 4

echo "== start operator =="
KSP_NODE_NAME=operator \
KSP_CONTROL_PLANE_ENDPOINT="http://127.0.0.1:37000" \
KSP_METRICS_BIND=127.0.0.1:39110 \
  "$BIN" operator --namespace "$NS" >"$BASE/operator.log" 2>&1 &
PIDS+=($!)
sleep 2

echo "== create StorageVolume =="
kubectl apply -f - <<'EOF'
apiVersion: storage.ksp.io/v1alpha1
kind: StorageVolume
metadata:
  name: demo
  namespace: ksp-system
spec:
  size_bytes: 2097152
  replication_factor: 2
  storage_class: standard
  access_mode: SINGLE_NODE_WRITER
  filesystem_type: ext4
EOF

volume_id=""
for _ in $(seq 1 30); do
  volume_id="$(kubectl get storagevolume demo -n "$NS" -o jsonpath='{.status.volumeId}' 2>/dev/null || true)"
  [ -n "$volume_id" ] && break
  sleep 1
done
if [ -z "$volume_id" ]; then
  echo "FAIL: volume was not reconciled"
  tail -30 "$BASE/operator.log" || true
  exit 1
fi
echo "volume id: $volume_id"
kubectl get storagevolume demo -n "$NS" -o jsonpath='status={.status}' && echo
kubectl get storagevolume demo -n "$NS" -o jsonpath='finalizers={.metadata.finalizers}' && echo

replica_lvs="$(lvs --noheadings -o lv_name "$LVM_VG" 2>/dev/null \
  | awk -v prefix="${LV_PREFIX}-v-" 'index($0, prefix) == 1 { print $1 }' | sort)"
echo "$replica_lvs"
lv_count="$(printf '%s\n' "$replica_lvs" | grep -c . || true)"
if [ "$lv_count" -lt 2 ]; then
  echo "FAIL: expected 2 replica LVs in VG $LVM_VG, found $lv_count"
  tail -30 "$BASE/controller.log" || true
  exit 1
fi

echo "== delete StorageVolume =="
kubectl delete storagevolume demo -n "$NS" --wait=false
deleted=0
for _ in $(seq 1 30); do
  if ! kubectl get storagevolume demo -n "$NS" >/dev/null 2>&1; then
    deleted=1
    break
  fi
  sleep 1
done
if [ "$deleted" -ne 1 ]; then
  echo "FAIL: StorageVolume object still exists (finalizer not removed?)"
  kubectl get storagevolume demo -n "$NS" -o yaml || true
  tail -30 "$BASE/operator.log" || true
  exit 1
fi
remaining_lvs="$(lvs --noheadings -o lv_name "$LVM_VG" 2>/dev/null \
  | awk -v prefix="${LV_PREFIX}-v-" 'index($0, prefix) == 1 { print $1 }' | sort)"
remaining="$(printf '%s\n' "$remaining_lvs" | grep -c . || true)"
if [ "$remaining" -ne 0 ]; then
  echo "FAIL: volume deletion left LVs behind: $remaining_lvs"
  exit 1
fi
echo "deleted: finalizer removed and volume removed"

echo "KIND VALIDATION PASSED"
