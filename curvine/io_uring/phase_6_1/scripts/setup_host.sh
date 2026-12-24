#!/usr/bin/env bash
set -euo pipefail

readonly role=${1:?usage: setup_host.sh server|client}
readonly bench_root=${PHASE6_ROOT:-/home/ubuntu/curvine-bench/phase6-1}
readonly user=${PHASE6_USER:-ubuntu}
readonly data_dir=${SERVER_DATA_DIR:-/mnt/data/curvine-bench/data}
readonly meta_dir=${SERVER_META_DIR:-/mnt/data/curvine-bench/meta}

[[ "$(id -u)" -eq 0 ]] || {
    echo "run as root" >&2
    exit 1
}

case "$role" in
    server) packages=(sysstat util-linux numactl iperf3 ethtool curl) ;;
    client) packages=(fio sysstat util-linux numactl iperf3 ethtool fuse3 curl) ;;
    *) echo "role must be server or client" >&2; exit 2 ;;
esac

apt-get update
DEBIAN_FRONTEND=noninteractive apt-get install -y "${packages[@]}"

install -d -o "$user" -g "$user" -m 0755 \
    "$bench_root/bin" \
    "$bench_root/conf" \
    "$bench_root/assets/fio" \
    "$bench_root/manifests" \
    "$bench_root/logs" \
    "$bench_root/results" \
    "$bench_root/fuse-state"

if [[ "$role" == server ]]; then
    install -d -o "$user" -g "$user" -m 0755 "$data_dir" "$meta_dir"
else
    install -d -o root -g root -m 0755 /curvine-fuse
fi

cat > /etc/security/limits.d/90-phase6_1.conf <<EOF
$user soft nofile 524288
$user hard nofile 524288
EOF

for tool in pidstat iostat mpstat vmstat nstat fincore taskset numactl iperf3 ethtool; do
    command -v "$tool" >/dev/null
 done
if [[ "$role" == client ]]; then
    command -v fio >/dev/null
    command -v fusermount3 >/dev/null
fi
