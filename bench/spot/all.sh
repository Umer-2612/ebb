#!/usr/bin/env bash
# Runs the full spot matrix: three rounds, alternating modes, for one and two
# interrupted nodes. Rollout-only ebb runs for one node only.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
cd "$ROOT"
for run in ${RUNS:-1 2 3}; do
  for nodes in 1 2; do
    modes="baseline ebb"
    [ "$nodes" = 1 ] && modes="baseline ebb ebb-no-notice"
    for mode in $modes; do
      OUT=bench/results/spot/run$run NODES=$nodes bench/spot/run.sh "$mode"
    done
  done
done
