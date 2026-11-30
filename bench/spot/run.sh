#!/usr/bin/env bash
# Runs one spot interruption pass on the cluster from bench/spot/setup.sh.
#
#   bench/spot/run.sh baseline   # plain app; NTH-style drain evicts at the notice
#   bench/spot/run.sh ebb        # same, with a DrainPolicy that has nodeDisruption on
#   bench/spot/run.sh ebb-no-notice  # ebb with nodeDisruption off (rollout pacing only)
#
# At the notice the script does what aws-node-termination-handler does on a
# spot interruption: taint the node with aws-node-termination-handler/spot-itn
# and run kubectl drain. At the deadline (NOTICE seconds later) it SIGKILLs
# every chat process left on the node. That stands in for EC2 reclaiming the
# instance: any session still open ends without a close frame.
#
# Env: NODES (1 or 2 interrupted workers, default 1), CLIENTS (default 2000),
# NOTICE (seconds, default 120), URL, RAMP, OUT (default bench/results/spot).
set -euo pipefail

MODE=${1:?usage: bench/spot/run.sh baseline|ebb|ebb-no-notice}
NODES=${NODES:-1}
CLIENTS=${CLIENTS:-2000}
NOTICE=${NOTICE:-120}
URL=${URL:-ws://localhost:30080/ws}
RAMP=${RAMP:-30s}
OUT=${OUT:-bench/results/spot}
TAINT=aws-node-termination-handler/spot-itn
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
RUN_DIR="$ROOT/$OUT/$MODE-${NODES}node"

case "$MODE" in
  baseline | ebb | ebb-no-notice) OVERLAY=bench/spot/$MODE ;;
  *) echo "unknown mode $MODE" >&2; exit 2 ;;
esac

ulimit -n 65536 2>/dev/null || ulimit -n "$(ulimit -Hn)"
mkdir -p "$RUN_DIR"
cd "$ROOT"

read -r -a workers <<<"$(kubectl get nodes -l '!node-role.kubernetes.io/control-plane,!ebb.umer.dev/bench-role' \
  -o jsonpath='{.items[*].metadata.name}')"
if [ "${#workers[@]}" -lt "$NODES" ]; then
  echo "need $NODES interruptible workers, found ${#workers[@]}" >&2
  exit 1
fi
victims=("${workers[@]:0:$NODES}")

echo ">> resetting nodes and chat app ($MODE, ${NODES} node(s))"
for n in $(kubectl get nodes -o jsonpath='{.items[*].metadata.name}'); do
  kubectl uncordon "$n" >/dev/null
  kubectl taint node "$n" "$TAINT-" >/dev/null 2>&1 || true
  # A notice stamp left from an earlier run would make ebb think the
  # deadline had already passed.
  kubectl annotate node "$n" ebb.umer.dev/notice-seen- >/dev/null 2>&1 || true
done
kubectl delete -k bench/spot/ebb --ignore-not-found --wait=true >/dev/null 2>&1 || true
kubectl wait --for=delete pod -l app=chat --timeout=600s >/dev/null 2>&1 || true
kubectl apply -k "$OVERLAY" >/dev/null
kubectl rollout status deploy/redis --timeout=180s >/dev/null
kubectl rollout status deploy/chat --timeout=180s >/dev/null

kubectl get pods -l app=chat -o custom-columns=POD:.metadata.name,NODE:.spec.nodeName --no-headers >"$RUN_DIR/placement.txt"
for v in "${victims[@]}"; do
  if ! grep -q " $v\$" "$RUN_DIR/placement.txt"; then
    echo "no chat pod landed on $v, rerun" >&2
    exit 1
  fi
done

echo ">> starting $CLIENTS clients"
k6 run -q -e URL="$URL" -e CLIENTS="$CLIENTS" -e RAMP="$RAMP" -e DURATION=60m \
  --out json="$RUN_DIR/k6.json" bench/k6/ws-clients.js >"$RUN_DIR/k6.log" 2>&1 &
K6_PID=$!

sessions_on() { # pod -> open sessions, empty if unreachable
  kubectl get --raw "/api/v1/namespaces/default/pods/$1:9901/proxy/ebb/status" 2>/dev/null |
    sed -n 's/.*"connections":\([0-9]*\).*/\1/p'
}

sample_pods() {
  : >"$RUN_DIR/pods.csv"
  while true; do
    now=$(date +%s)
    for pod in $(kubectl get pods -l app=chat -o jsonpath='{.items[*].metadata.name}'); do
      n=$(sessions_on "$pod")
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

sleep $((${RAMP%s} + 20))

at_notice=0
for v in "${victims[@]}"; do
  for pod in $(awk -v n="$v" '$2 == n {print $1}' "$RUN_DIR/placement.txt"); do
    n=$(sessions_on "$pod" || true)
    at_notice=$((at_notice + ${n:-0}))
  done
done

echo ">> interrupting ${victims[*]} ($at_notice sessions on them)"
T0=$(date +%s)
DEADLINE=$((T0 + NOTICE))
for v in "${victims[@]}"; do
  kubectl taint node "$v" "$TAINT=bench:NoSchedule" --overwrite >/dev/null
  kubectl drain "$v" --ignore-daemonsets --delete-emptydir-data --force \
    --timeout="$((NOTICE + 5))s" >"$RUN_DIR/drain-$v.log" 2>&1 &
done

sleep $((DEADLINE - $(date +%s)))
echo ">> deadline: killing what is left on ${victims[*]}"
for v in "${victims[@]}"; do
  docker exec "$v" pkill -9 -x chat || true
done
sleep 20

cleanup
trap - EXIT
wait

if [ "$MODE" != baseline ]; then
  kubectl get drainpolicy chat -o jsonpath='{.status.nodeDisruption}' >"$RUN_DIR/policy-status.json"
fi
echo "{\"notice\": $T0, \"deadline\": $DEADLINE, \"sessionsOnInterruptedNodes\": $at_notice, \"nodes\": \"${victims[*]}\"}" \
  >"$RUN_DIR/notice.json"
go run ./bench/analyze -k6 "$RUN_DIR/k6.json" -pods "$RUN_DIR/pods.csv" -label "$MODE-${NODES}node" \
  -from "$((T0 - 2))" -to "$((DEADLINE + 20))" -deadline "$DEADLINE" | tee "$RUN_DIR/summary.json"
