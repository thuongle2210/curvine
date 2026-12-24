#!/usr/bin/env bash
set -euo pipefail

readonly target_epoch=${1:?target epoch required}
readonly trial=${2:?trial directory required}
readonly monitor_seconds=${3:-72}
readonly cache_mode=${4:-warm-active-set}
readonly root=${PHASE6_ROOT:-/home/ubuntu/curvine-bench/phase6-1}

mkdir -p "$trial"
nohup "$root/run_server_monitor.sh" \
    "$target_epoch" "$trial" "$monitor_seconds" "$cache_mode" \
    > "$trial/server-monitor.out" 2>&1 </dev/null &
echo "$!" > "$trial/server-monitor.pid"
cat "$trial/server-monitor.pid"
