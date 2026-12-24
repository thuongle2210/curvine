#!/usr/bin/env bash
set -euo pipefail

[[ -w /sys/devices/system/cpu/smt/control ]] || {
    echo "SMT control is unavailable; isolate sibling CPUs explicitly instead" >&2
    exit 1
}

echo off > /sys/devices/system/cpu/smt/control
[[ "$(cat /sys/devices/system/cpu/smt/active)" -eq 0 ]]
lscpu -e=CPU,CORE,SOCKET,NODE,ONLINE,MAXMHZ,MINMHZ
