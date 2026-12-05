#!/usr/bin/env bash
# Runs the experiments, writes CSV files and PNG figures to RESULTS_DIR.
#
#   scripts/run_experiments.sh [all|e1|e2|e3|e4|e5|plots]
#   e1  propagation time: how long until every node has a write (vs nodes, fanout)
#   e2  stale reads: chance that a read through the LB misses a write made d ms before
#   e3  recovery: a node restarted empty catches up by anti-entropy
#   e4  throughput and latency through the load balancer
#   e5  conflicting writes on every node at once: time until all agree
#
# The experiments use their own cluster on ports 8100+ (RUN_DIR .cluster-experiments).
# Environment: RESULTS_DIR (results), RUNS (repetitions, 3), BUILD_DIR (build)
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
RESULTS="${RESULTS_DIR:-$ROOT/results}"
RUNS="${RUNS:-3}"
export RUN_DIR="$ROOT/.cluster-experiments" BASE_PORT=8100
CLUSTER="$ROOT/scripts/cluster.sh"
BENCH=("${BUILD_DIR:-$ROOT/build}/kvbench")
LB="127.0.0.1:$BASE_PORT"
mkdir -p "$RESULTS"
trap '"$CLUSTER" stop >/dev/null 2>&1 || true' EXIT

nodes() { local out=""; for i in $(seq 1 "$1"); do out+="127.0.0.1:$((BASE_PORT + i)),"; done; echo "${out%,}"; }
up() { "$CLUSTER" stop >/dev/null; "$CLUSTER" start "$@" >/dev/null; } # up N [node options]
bench() { "${BENCH[@]}" "$1" --lb "$LB" "${@:2}"; } # bench COMMAND [options]

run_e1() {
    echo "== E1: propagation time"
    rm -f "$RESULTS/e1_propagation.csv"
    for setting in "5 2" "7 2" "9 2" "5 1" "5 3"; do
        set -- $setting
        up "$1" --fanout "$2"
        bench propagation --nodes "$(nodes "$1")" --keys 50 --label "n$1_f$2" --out "$RESULTS/e1_propagation.csv"
    done
}

run_e2() {
    echo "== E2: stale reads vs time since the write"
    rm -f "$RESULTS/e2_stale.csv"
    for gossip in 50 100 200; do
        up 5 --gossip-ms "$gossip"
        bench stale --delays 0,10,20,50,100,200,300,500,1000 --samples 200 --label "g$gossip" --out "$RESULTS/e2_stale.csv"
    done
}

run_e3() {
    echo "== E3: recovery of a node restarted empty"
    rm -f "$RESULTS/e3_recovery.csv"
    for sync in 500 1000 2000; do
        for run in $(seq 1 "$RUNS"); do
            up 5 --sync-ms "$sync"
            bench fill --keys 100000 --clients 8 >/dev/null
            "$CLUSTER" kill 5 >/dev/null
            bench fill --keys 120000 --clients 8 >/dev/null # 20,000 new keys while it is down
            "$CLUSTER" restart 5 >/dev/null
            bench recovery --nodes "$(nodes 5)" --node "127.0.0.1:$((BASE_PORT + 5))" --label "s${sync}_r$run" \
                --out "$RESULTS/e3_recovery.csv"
        done
    done
}

run_e4() {
    echo "== E4: throughput and latency through the load balancer"
    rm -f "$RESULTS/e4_load.csv"
    for n in 5 9; do
        up "$n"
        bench fill --keys 100000 --clients 8 >/dev/null
        for clients in 1 4 16 64; do
            bench load --clients "$clients" --seconds 5 --keys 100000 --label "n$n" --out "$RESULTS/e4_load.csv"
        done
    done
}

run_e5() {
    echo "== E5: concurrent conflicting writes"
    rm -f "$RESULTS/e5_conflict.csv"
    for run in $(seq 1 "$RUNS"); do
        up 5
        bench conflict --nodes "$(nodes 5)" --keys 10000 --label "r$run" --out "$RESULTS/e5_conflict.csv"
    done
}

case "${1:-all}" in
all) run_e1; run_e2; run_e3; run_e4; run_e5; python3 "$ROOT/scripts/plot.py" "$RESULTS" ;;
e1 | e2 | e3 | e4 | e5) "run_$1" ;;
plots) python3 "$ROOT/scripts/plot.py" "$RESULTS" ;;
*) sed -n '2,13p' "$0" | sed 's/^# \{0,1\}//'; exit 2 ;;
esac
echo "results in $RESULTS"
