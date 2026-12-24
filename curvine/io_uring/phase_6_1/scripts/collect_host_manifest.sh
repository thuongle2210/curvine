#!/usr/bin/env bash
set -euo pipefail

readonly role=${1:?usage: collect_host_manifest.sh server|client [output-dir]}
readonly output=${2:-./host-manifest}
readonly interface=${NET_INTERFACE:-ens5}
mkdir -p "$output"

{
    date -u +%FT%T.%NZ
    hostname
    cat /proc/sys/kernel/random/boot_id
} > "$output/identity.txt"
hostnamectl > "$output/hostnamectl.txt"
uname -a > "$output/kernel.txt"
lscpu > "$output/cpu.txt"
lscpu -e=CPU,CORE,SOCKET,NODE,ONLINE,MAXMHZ,MINMHZ > "$output/cpu-topology.txt"
cat /sys/devices/system/cpu/smt/active > "$output/smt-active.txt"
free -h > "$output/memory.txt"
cat /proc/meminfo > "$output/meminfo.txt"
ip -brief -4 addr > "$output/network.txt"
ip -s -s link show dev "$interface" >> "$output/network.txt"
ethtool -i "$interface" > "$output/ethtool-driver.txt"
cat /proc/cmdline > "$output/cmdline.txt"

systemctl is-active irqbalance > "$output/irqbalance.txt" 2>/dev/null || true
awk '/ens5/{gsub(/:/,"",$1); print $1}' /proc/interrupts | while read -r irq; do
    printf 'irq%s=' "$irq"
    cat "/proc/irq/$irq/smp_affinity_list"
done > "$output/irq-affinity.txt"

if [[ "$role" == server ]]; then
    lsblk -e7 -o NAME,MAJ:MIN,SIZE,TYPE,FSTYPE,LABEL,UUID,MOUNTPOINTS,MODEL > "$output/storage.txt"
    df -B1 > "$output/filesystems.txt"
    cat /sys/block/nvme1n1/queue/scheduler > "$output/data-io-scheduler.txt"
    cat /sys/block/nvme1n1/device/serial > "$output/data-nvme-serial.txt"
fi

{
    for tool in curvine-server curvine-fuse fio pidstat iostat mpstat vmstat nstat fincore taskset numactl iperf3 ethtool; do
        command -v "$tool" || true
        "$tool" --version 2>/dev/null | head -n 1 || true
    done
} > "$output/tools.txt"
