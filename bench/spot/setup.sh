#!/usr/bin/env bash
# Creates the kind cluster for the spot benchmark and installs the
# controller built from this checkout.
#
#   bench/spot/setup.sh            # cluster "ebb-spot"
#   CLUSTER=other bench/spot/setup.sh
set -euo pipefail

CLUSTER=${CLUSTER:-ebb-spot}
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
cd "$ROOT"

kind create cluster --name "$CLUSTER" --config hack/kind-spot-config.yaml
make kind-load KIND_CLUSTER="$CLUSTER"
make deploy
kubectl -n ebb-system rollout status deploy/ebb-controller --timeout=180s

# The last worker is never interrupted and hosts Redis.
stable=$(kubectl get nodes -l '!node-role.kubernetes.io/control-plane' -o name | sort | tail -1)
kubectl label "$stable" ebb.umer.dev/bench-role=stable --overwrite
