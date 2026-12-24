#!/usr/bin/env bash
set -euo pipefail

readonly block_size=${1:?block size label required, e.g. 16k}
readonly trial=${2:?trial directory required}
readonly root=${PHASE6_ROOT:-/home/ubuntu/curvine-bench/phase6-1}
readonly bin=$root/bin/curvine-fuse
readonly conf=$root/conf/client-$block_size.toml
readonly fuse_cpus=${FUSE_CPUS:-0,1,2,3}
readonly mount=${FUSE_MOUNT:-/curvine-fuse}
readonly dataset=${ACTIVE_SET_ROOT:-$mount/phase6-1-randread}
readonly active_files=${ACTIVE_SET_FILES:-24}
readonly file_bytes=${DATASET_FILE_BYTES:-268435456}
readonly nofile=${NOFILE_LIMIT:-524288}

[[ -x "$bin" && -r "$conf" ]]
mkdir -p "$trial"

if pgrep -x curvine-fuse >/dev/null; then
    pid=$(pgrep -x -o curvine-fuse)
    sudo -n kill "$pid"
    for _ in $(seq 1 30); do
        kill -0 "$pid" 2>/dev/null || break
        sleep 1
    done
    if kill -0 "$pid" 2>/dev/null; then
        sudo -n kill -9 "$pid" || true
    fi
fi
if findmnt -rn -M "$mount" >/dev/null 2>&1; then
    sudo -n umount -l "$mount"
fi
pgrep -x curvine-fuse >/dev/null && {
    echo "curvine-fuse is still running" >&2
    exit 1
}
findmnt -rn -M "$mount" >/dev/null 2>&1 && {
    echo "$mount is still mounted" >&2
    exit 1
}

: > "$trial/fuse.out"
nohup sudo -n bash -c "ulimit -n $nofile; exec taskset -c $fuse_cpus \"\$@\"" bash \
    "$bin" --conf "$conf" > "$trial/fuse.out" 2>&1 </dev/null &
echo "$!" > "$root/fuse-launch.pid"
for _ in $(seq 1 90); do
    kill -0 "$(cat "$root/fuse-launch.pid")" 2>/dev/null || exit 1
    findmnt -rn -M "$mount" >/dev/null 2>&1 && break
    sleep 1
done
findmnt -rn -M "$mount" >/dev/null 2>&1

pid=$(pgrep -x -o curvine-fuse)
taskset -pc "$pid" > "$trial/fuse-affinity.txt"
grep -qE "current affinity list: ($fuse_cpus|${fuse_cpus//,/-})" "$trial/fuse-affinity.txt"
sudo -n grep "Max open files" /proc/"$pid"/limits | tee "$trial/fuse-limits.txt" >/dev/null
grep -qE "[[:space:]]${nofile}[[:space:]]+${nofile}[[:space:]]+files" "$trial/fuse-limits.txt"
[[ "$(cat /sys/devices/system/cpu/smt/active)" -eq 0 ]]
cat /proc/sys/kernel/random/boot_id > "$trial/boot-id.txt"
sha256sum "$conf" "$bin" > "$trial/sha256.txt"

for ((i = 0; i < active_files; i++)); do
    printf -v name 'randread-%03d.bin' "$i"
    [[ "$(stat -c %s "$dataset/$name")" -eq "$file_bytes" ]]
done
