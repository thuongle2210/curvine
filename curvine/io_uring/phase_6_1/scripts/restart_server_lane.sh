#!/usr/bin/env bash
set -euo pipefail

readonly lane=${1:?lane required}
readonly cores=${2:?worker-core count required}
readonly worker_threads=${3:?worker-thread count required}
readonly trial=${4:?trial directory required}
readonly root=${PHASE6_ROOT:-/home/ubuntu/curvine-bench/phase6-1}
readonly bin=$root/bin/curvine-server
readonly conf=$root/conf/server-$lane-${cores}core-wt${worker_threads}.toml
readonly master_cpu=${MASTER_CPU:-3}
readonly nofile=${NOFILE_LIMIT:-524288}

[[ -x "$bin" && -r "$conf" ]]
if [[ "$cores" -eq 2 ]]; then
    worker_mask=${WORKER_CPUS:-0,1}
    expected_cpus='[0, 1]'
else
    worker_mask=${WORKER_CPUS:-0,1,2}
    expected_cpus='[0, 1, 2]'
fi
mkdir -p "$trial"

for role in worker master; do
    if [[ -f "$root/$role.pid" ]]; then
        pid=$(cat "$root/$role.pid")
        if kill -0 "$pid" 2>/dev/null; then
            kill "$pid"
            for _ in $(seq 1 60); do
                kill -0 "$pid" 2>/dev/null || break
                sleep 1
            done
            if kill -0 "$pid" 2>/dev/null; then
                kill -9 "$pid" || true
            fi
        fi
    fi
done
pgrep -x curvine-server >/dev/null && {
    echo "curvine-server is still running" >&2
    exit 1
}

master_before=$(wc -l < "$root/logs/master.log" 2>/dev/null || echo 0)
worker_before=$(wc -l < "$root/logs/worker.log" 2>/dev/null || echo 0)
printf 'master_log_before=%s\nworker_log_before=%s\n' "$master_before" "$worker_before" > "$trial/log-lines-before.txt"

: > "$trial/master.out"
nohup bash -c "ulimit -n $nofile; exec taskset -c $master_cpu \"\$@\"" bash \
    "$bin" --service master --conf "$conf" > "$trial/master.out" 2>&1 </dev/null &
echo "$!" > "$root/master.pid"
for _ in $(seq 1 90); do
    kill -0 "$(cat "$root/master.pid")" 2>/dev/null || exit 1
    ss -lnt | grep -q ':8995[[:space:]]' && break
    sleep 1
done
ss -lnt | grep -q ':8995[[:space:]]'

: > "$trial/worker.out"
nohup bash -c "ulimit -n $nofile; exec taskset -c $worker_mask \"\$@\"" bash \
    "$bin" --service worker --conf "$conf" > "$trial/worker.out" 2>&1 </dev/null &
echo "$!" > "$root/worker.pid"
for _ in $(seq 1 90); do
    kill -0 "$(cat "$root/worker.pid")" 2>/dev/null || exit 1
    ss -lnt | grep -q ':8997[[:space:]]' && break
    sleep 1
done
ss -lnt | grep -q ':8997[[:space:]]'

for spec in "master:$(cat "$root/master.pid"):$master_cpu" "worker:$(cat "$root/worker.pid"):$worker_mask"; do
    role=${spec%%:*}; rest=${spec#*:}; pid=${rest%%:*}; mask=${rest#*:}
    taskset -pc "$pid" > "$trial/$role-affinity.txt"
    grep -E "current affinity list: ($mask|${mask//,/-})" "$trial/$role-affinity.txt" >/dev/null
    grep "Max open files" /proc/"$pid"/limits > "$trial/$role-limits.txt"
    grep -qE "[[:space:]]${nofile}[[:space:]]+${nofile}[[:space:]]+files" "$trial/$role-limits.txt"
done

[[ "$(cat /sys/devices/system/cpu/smt/active)" -eq 0 ]]
cat /proc/sys/kernel/random/boot_id > "$trial/boot-id.txt"
sha256sum "$conf" "$bin" > "$trial/sha256.txt"
sed -n "$((master_before + 1)),\$p" "$root/logs/master.log" > "$trial/master-app-start.log" 2>/dev/null || true
sed -n "$((worker_before + 1)),\$p" "$root/logs/worker.log" > "$trial/worker-app-start.log"

case "$lane" in
    compio-buffered|compio-splice)
        grep -q 'network backend: compio' "$trial/worker-app-start.log"
        grep -q 'Starting Compio RPC backend' "$trial/worker-app-start.log"
        grep -Fq "shards=$cores, cpus=$expected_cpus" "$trial/worker-app-start.log"
        if [[ "$lane" == compio-splice ]]; then
            grep -q 'splice_read=true' "$trial/worker-app-start.log"
        else
            grep -q 'splice_read=false' "$trial/worker-app-start.log"
        fi
        ;;
    tokio-buffered|tokio-sendfile)
        grep -q 'network backend: tokio' "$trial/worker-app-start.log"
        ! grep -q 'Starting Compio RPC backend' "$trial/worker-app-start.log"
        ;;
    *) echo "unknown lane: $lane" >&2; exit 2 ;;
esac
