#!/usr/bin/env bash
set -euo pipefail

readonly target_epoch=${1:?target epoch required}
readonly trial=${2:?trial directory required}
readonly fio_file=${3:?FIO file required}
readonly monitor_seconds=${4:-72}
readonly client=$trial/client
readonly fuse_cpus=${FUSE_CPUS:-0,1,2,3}
readonly interface=${NET_INTERFACE:-ens5}
readonly nofile=${NOFILE_LIMIT:-524288}

mkdir -p "$client"
python3 - "$target_epoch" <<'PY'
import sys
import time
target = float(sys.argv[1])
time.sleep(max(0.0, target - time.time()))
PY

fuse=$(pgrep -x -o curvine-fuse)
date -u +%FT%T.%NZ > "$client/monitor-start.txt"
cat /proc/stat > "$client/proc-stat-before.txt"
getconf CLK_TCK > "$client/clk-tck.txt"
curl -fsS http://127.0.0.1:9003/metrics > "$client/fuse-metrics-before.prom"
nstat -az > "$client/netstat-before.txt"
ip -s -s link show dev "$interface" > "$client/link-before.txt"
ethtool -S "$interface" > "$client/ethtool-before.txt"
ps -L -p "$fuse" -o pid,tid,psr,pcpu,stat,comm --sort=tid > "$client/fuse-threads-before.txt"
taskset -pc "$fuse" > "$client/fuse-affinity-before.txt"
sudo -n cat /proc/"$fuse"/stat | tee "$client/fuse-proc-stat-before.txt" >/dev/null

nohup timeout "${monitor_seconds}s" mpstat -P "$fuse_cpus" 1 "$monitor_seconds" > "$client/mpstat.txt" 2>&1 </dev/null &
nohup timeout "${monitor_seconds}s" vmstat 1 "$monitor_seconds" > "$client/vmstat.txt" 2>&1 </dev/null &
nohup timeout "${monitor_seconds}s" iostat -dx 1 "$monitor_seconds" > "$client/iostat.txt" 2>&1 </dev/null &
nohup timeout "${monitor_seconds}s" sar -n DEV 1 "$monitor_seconds" > "$client/sar-net.txt" 2>&1 </dev/null &
date -u +%FT%T.%NZ > "$client/monitors-ready.txt"

sleep 2
cp "$fio_file" "$client/fio.fio"
if [[ -r "$fio_file.showcmd" ]]; then
    cp "$fio_file.showcmd" "$client/fio.showcmd"
else
    fio --showcmd "$fio_file" > "$client/fio.showcmd"
fi
sha256sum "$client/fio.fio" > "$client/fio.sha256"
date -u +%FT%T.%NZ > "$client/fio-start.txt"
bash -c "ulimit -n $nofile; exec taskset -c $fuse_cpus fio \"\$@\"" bash "$client/fio.fio" \
    --readonly --eta=always --status-interval=1 --output-format=json \
    --output="$client/fio.json" \
    --write_bw_log="$client/fio-bw" \
    --write_iops_log="$client/fio-iops" \
    --write_lat_log="$client/fio-lat" \
    --log_avg_msec=1000 --log_unix_epoch=1 \
    > "$client/fio.stdout" 2>&1 &
fio_pid=$!
echo "$fio_pid" > "$client/fio.pid"
nohup timeout "${monitor_seconds}s" pidstat -u -r -w -t -p "$fuse,$fio_pid" 1 "$monitor_seconds" > "$client/pidstat.txt" 2>&1 </dev/null &
sleep 1
ps -L -p "$fio_pid" -o pid,tid,psr,pcpu,stat,comm --sort=tid > "$client/fio-threads-start.txt"

set +e
wait "$fio_pid"
fio_rc=$?
set -e
echo "$fio_rc" > "$client/fio.rc"
date -u +%FT%T.%NZ > "$client/fio-finished.txt"
cat /proc/stat > "$client/proc-stat-after.txt"
curl -fsS http://127.0.0.1:9003/metrics > "$client/fuse-metrics-after.prom"
nstat -az > "$client/netstat-after.txt"
ip -s -s link show dev "$interface" > "$client/link-after.txt"
ethtool -S "$interface" > "$client/ethtool-after.txt"
ps -L -p "$fuse" -o pid,tid,psr,pcpu,stat,comm --sort=tid > "$client/fuse-threads-after.txt"
taskset -pc "$fuse" > "$client/fuse-affinity-after.txt"
sudo -n cat /proc/"$fuse"/stat | tee "$client/fuse-proc-stat-after.txt" >/dev/null
exit "$fio_rc"
