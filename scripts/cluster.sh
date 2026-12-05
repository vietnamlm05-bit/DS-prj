#!/usr/bin/env bash
# Runs a local cluster: N data nodes and one load balancer.
#
#   scripts/cluster.sh start [N] [node options...]   N nodes (default 5) + LB
#   scripts/cluster.sh stop                          stop everything
#   scripts/cluster.sh status                        every node: up/down, keys, digest
#   scripts/cluster.sh kill I                        crash node I (1..N)
#   scripts/cluster.sh pause I | resume I            freeze / unfreeze node I
#   scripts/cluster.sh restart I                     start node I again (empty)
#
# Ports: LB on BASE_PORT (8000), node I on BASE_PORT + I. Node options go to
# every node, e.g.  scripts/cluster.sh start 7 --fanout 3 --gossip-ms 200
# Environment: BUILD_DIR (build), RUN_DIR (.cluster: logs, PID files), BASE_PORT (8000)
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BUILD="${BUILD_DIR:-$ROOT/build}"
RUN="${RUN_DIR:-$ROOT/.cluster}"
BASE_PORT="${BASE_PORT:-8000}"
for program in kvnode kvlb kv; do
    [ -x "$BUILD/$program" ] || { echo "missing $BUILD/$program: build first (cmake -B build && cmake --build build -j)" >&2; exit 1; }
done
mkdir -p "$RUN"

pid_of() { cat "$RUN/$1.pid" 2>/dev/null; }
running() { local pid; pid="$(pid_of "$1")" && [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; }
port_open() { (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; } # bash's /dev/tcp: no extra tool

# launch NAME PORT COMMAND...: starts COMMAND in the background and waits
# until it listens on PORT. Fails if the port is taken or the process dies.
launch() {
    local name="$1" port="$2"
    shift 2
    port_open "$port" && { echo "port $port is already in use" >&2; return 1; }
    "$@" >>"$RUN/$name.log" 2>&1 &
    echo $! >"$RUN/$name.pid"
    for _ in $(seq 1 100); do
        running "$name" || break
        port_open "$port" && return 0
        sleep 0.05
    done
    echo "$name did not start on port $port:" >&2
    tail -3 "$RUN/$name.log" >&2
    return 1
}

node_list() { # 127.0.0.1:PORT of nodes 1..N, comma-separated
    local out=""
    for i in $(seq 1 "$(cat "$RUN/size")"); do out+="127.0.0.1:$((BASE_PORT + i)),"; done
    echo "${out%,}"
}

start_node() { # I
    local port=$((BASE_PORT + $1))
    # shellcheck disable=SC2046 # the node options are meant to be split into words
    launch "node-$1" "$port" "$BUILD/kvnode" --id "n$1" --port "$port" --peers "$(node_list)" $(cat "$RUN/node-options")
}

case "${1:-}" in
start)
    n="${2:-5}"
    [ "$n" -ge 1 ] 2>/dev/null || { echo "N must be a number" >&2; exit 2; }
    shift $(($# >= 2 ? 2 : 1))
    for f in "$RUN"/*.pid; do
        [ -e "$f" ] && running "$(basename "$f" .pid)" && { echo "already running; run: $0 stop" >&2; exit 1; }
    done
    rm -f "$RUN"/*.pid "$RUN"/*.log
    echo "$n" >"$RUN/size"
    echo "$*" >"$RUN/node-options"
    for i in $(seq 1 "$n"); do start_node "$i"; done
    launch lb "$BASE_PORT" "$BUILD/kvlb" --port "$BASE_PORT" --nodes "$(node_list)"
    echo "up: $n nodes on ports $((BASE_PORT + 1))..$((BASE_PORT + n)), load balancer on $BASE_PORT"
    ;;
stop)
    pids=()
    for f in "$RUN"/*.pid; do
        [ -e "$f" ] || continue
        pids+=("$(cat "$f")")
        rm -f "$f"
    done
    for pid in "${pids[@]}"; do kill -CONT "$pid" 2>/dev/null || true; kill "$pid" 2>/dev/null || true; done
    for pid in "${pids[@]}"; do # wait until they are gone, so their ports are free again
        for _ in $(seq 1 100); do kill -0 "$pid" 2>/dev/null || break; sleep 0.05; done
    done
    echo "stopped ${#pids[@]} processes"
    ;;
status)
    "$BUILD/kv" --lb "127.0.0.1:$BASE_PORT" status
    ;;
kill | pause | resume)
    i="${2:?node number}"
    running "node-$i" || { echo "node $i is not running" >&2; exit 1; }
    case "$1" in kill) sig=KILL ;; pause) sig=STOP ;; resume) sig=CONT ;; esac
    kill -"$sig" "$(pid_of "node-$i")"
    echo "$1: node $i (port $((BASE_PORT + i)))"
    ;;
restart)
    i="${2:?node number}"
    running "node-$i" && { echo "node $i is still running" >&2; exit 1; }
    start_node "$i"
    echo "restarted node $i (empty: anti-entropy copies the data back)"
    ;;
*)
    sed -n '2,13p' "$0" | sed 's/^# \{0,1\}//'
    exit 2
    ;;
esac
