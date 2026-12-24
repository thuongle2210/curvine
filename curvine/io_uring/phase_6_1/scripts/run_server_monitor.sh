#!/usr/bin/env bash
set -euo pipefail

readonly target_epoch=${1:?target epoch required}
readonly trial=${2:?trial directory required}
readonly monitor_seconds=${3:-72}
readonly cache_mode=${4:-warm-active-set}
readonly root=${PHASE6_ROOT:-/home/ubuntu/curvine-bench/phase6-1}
readonly server=$trial/server
readonly worker_cpus=${WORKER_CPUS:-0,1}
readonly master_cpu=${MASTER_CPU:-3}
readonly interface=${NET_INTERFACE:-ens5}
readonly server_private_ip=${SERVER_PRIVATE_IP:-$(ip -4 -o addr show dev "$interface" | awk 'NR==1 {split($4,a,"/"); print a[1]}')}

mkdir -p "$server"
python3 - "$target_epoch" <<'PY'
import sys
import time
target = float(sys.argv[1])
time.sleep(max(0.0, target - time.time()))
PY

if [[ "$cache_mode" == cold-to-warm ]]; then
    "$root/cache_control.sh" drop "$server/cache-drop"
fi

worker=$(cat "$root/worker.pid")
master=$(cat "$root/master.pid")
date -u +%FT%T.%NZ > "$server/monitor-start.txt"
cat /proc/stat > "$server/proc-stat-before.txt"
getconf CLK_TCK > "$server/clk-tck.txt"
curl -fsS "http://$server_private_ip:9001/metrics" > "$server/master-metrics-before.prom"
curl -fsS "http://$server_private_ip:9002/metrics" > "$server/worker-metrics-before.prom"
nstat -az > "$server/netstat-before.txt"
ip -s -s link show dev "$interface" > "$server/link-before.txt"
ethtool -S "$interface" > "$server/ethtool-before.txt"
ps -L -p "$worker,$master" -o pid,tid,psr,pcpu,stat,comm --sort=pid,tid > "$server/process-threads-before.txt"
taskset -pc "$worker" > "$server/worker-affinity-before.txt"
taskset -pc "$master" > "$server/master-affinity-before.txt"
cat /proc/"$worker"/stat > "$server/worker-proc-stat-before.txt"
cat /proc/"$master"/stat > "$server/master-proc-stat-before.txt"

nohup timeout "${monitor_seconds}s" pidstat -u -r -w -t -p "$worker,$master" 1 "$monitor_seconds" > "$server/pidstat.txt" 2>&1 </dev/null &
nohup timeout "${monitor_seconds}s" mpstat -P "$worker_cpus" 1 "$monitor_seconds" > "$server/worker-mpstat.txt" 2>&1 </dev/null &
nohup timeout "${monitor_seconds}s" mpstat -P "$master_cpu" 1 "$monitor_seconds" > "$server/master-mpstat.txt" 2>&1 </dev/null &
nohup timeout "${monitor_seconds}s" vmstat 1 "$monitor_seconds" > "$server/vmstat.txt" 2>&1 </dev/null &
nohup timeout "${monitor_seconds}s" iostat -dx 1 "$monitor_seconds" > "$server/iostat.txt" 2>&1 </dev/null &
nohup timeout "${monitor_seconds}s" sar -n DEV 1 "$monitor_seconds" > "$server/sar-net.txt" 2>&1 </dev/null &

date -u +%FT%T.%NZ > "$server/monitors-ready.txt"
sleep "$((monitor_seconds - 4))"

cat /proc/stat > "$server/proc-stat-after.txt"
curl -fsS "http://$server_private_ip:9001/metrics" > "$server/master-metrics-after.prom"
curl -fsS "http://$server_private_ip:9002/metrics" > "$server/worker-metrics-after.prom"
nstat -az > "$server/netstat-after.txt"
ip -s -s link show dev "$interface" > "$server/link-after.txt"
ethtool -S "$interface" > "$server/ethtool-after.txt"
ps -L -p "$worker,$master" -o pid,tid,psr,pcpu,stat,comm --sort=pid,tid > "$server/process-threads-after.txt"
taskset -pc "$worker" > "$server/worker-affinity-after.txt"
taskset -pc "$master" > "$server/master-affinity-after.txt"
cat /proc/"$worker"/stat > "$server/worker-proc-stat-after.txt"
cat /proc/"$master"/stat > "$server/master-proc-stat-after.txt"
date -u +%FT%T.%NZ > "$server/monitor-finished.txt"
