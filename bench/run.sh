#!/usr/bin/env bash
# Runs one benchmark pass on the current kind cluster.
#
#   bench/run.sh baseline   # plain RollingUpdate, app closes every session on SIGTERM
#   bench/run.sh ebb        # same app with a DrainPolicy, readiness gate and preStop hook
#
# Env: CLIENTS (default 2000), URL (default ws://localhost:30080/ws), OUT (default bench/results)
# Needs: kubectl pointed at the kind cluster, k6, go. The controller must already be
# installed for the ebb mode (make deploy).
set -euo pipefail

MODE=${1:?usage: bench/run.sh baseline|ebb}
CLIENTS=${CLIENTS:-2000}
URL=${URL:-ws://localhost:30080/ws}
RAMP=${RAMP:-30s}
OUT=${OUT:-bench/results}
ROOT=$(cd "$(dirname "$0")/.." && pwd)
RUN_DIR="$ROOT/$OUT/$MODE-$CLIENTS"

case "$MODE" in
  baseline) OVERLAY=examples/chat/deploy/base ;;
  ebb) OVERLAY=examples/chat/deploy/ebb ;;
  *) echo "unknown mode $MODE" >&2; exit 2 ;;
esac

ulimit -n 65536 2>/dev/null || ulimit -n "$(ulimit -Hn)"
mkdir -p "$RUN_DIR"
cd "$ROOT"

echo ">> resetting chat app ($MODE)"
kubectl delete -k examples/chat/deploy/ebb --ignore-not-found --wait=true >/dev/null 2>&1 || true
kubectl wait --for=delete pod -l app=chat --timeout=600s >/dev/null 2>&1 || true
kubectl apply -k "$OVERLAY" >/dev/null
kubectl rollout status deploy/redis --timeout=180s >/dev/null
kubectl rollout status deploy/chat --timeout=180s >/dev/null

echo ">> starting $CLIENTS clients"
k6 run -q -e URL="$URL" -e CLIENTS="$CLIENTS" -e RAMP="$RAMP" -e DURATION=60m \
  --out json="$RUN_DIR/k6.json" bench/k6/ws-clients.js >"$RUN_DIR/k6.log" 2>&1 &
K6_PID=$!

sample_pods() {
  : >"$RUN_DIR/pods.csv"
  while true; do
    now=$(date +%s)
    for pod in $(kubectl get pods -l app=chat -o jsonpath='{.items[*].metadata.name}'); do
      n=$(kubectl get --raw "/api/v1/namespaces/default/pods/$pod:9901/proxy/ebb/status" 2>/dev/null |
        sed -n 's/.*"connections":\([0-9]*\).*/\1/p')
      [ -n "$n" ] && echo "$now,$pod,$n" >>"$RUN_DIR/pods.csv"
    done
    sleep 1
  done
}

cleanup() {
  kill "$SAMPLER_PID" 2>/dev/null || true
  kill -INT "$K6_PID" 2>/dev/null || true
  wait "$K6_PID" 2>/dev/null || true
}
sample_pods &
SAMPLER_PID=$!
trap cleanup EXIT

# Let the ramp finish and the sessions settle.
sleep $(( ${RAMP%s} + 20 ))

echo ">> rolling out"
START=$(date +%s)
kubectl rollout restart deploy/chat >/dev/null
kubectl rollout status deploy/chat --timeout=20m >/dev/null
# Rollout status returns once new pods are ready; old pods may still be
# draining in Terminating. Wait for them to go.
while [ "$(kubectl get pods -l app=chat --no-headers | wc -l | tr -d ' ')" -gt 3 ]; do sleep 1; done
END=$(date +%s)
sleep 15

cleanup
trap - EXIT

echo ">> rollout took $((END - START))s"
# Only count from just before the rollout to the end of the settle period, so
# warm-up connects and k6 shutting down its own sockets are left out.
go run ./bench/analyze -k6 "$RUN_DIR/k6.json" -pods "$RUN_DIR/pods.csv" -label "$MODE" \
  -from "$((START - 2))" -to "$((END + 15))" | tee "$RUN_DIR/summary.json"
echo "{\"rolloutSeconds\": $((END - START))}" >"$RUN_DIR/rollout.json"
