#!/usr/bin/env bash
set -euo pipefail

readonly action=${1:?usage: cache_control.sh drop|verify-cold|verify-warm [result-dir]}
readonly result=${2:-/tmp/phase6-1-cache}
readonly block_dir=${SERVER_BLOCK_DIR:-/mnt/data/curvine-bench/data}
readonly expected_warm_bytes=${ACTIVE_SET_BYTES:-6442450944}

mkdir -p "$result"

snapshot() {
    local name=$1
    local file=$result/fincore-$name.txt
    find "$block_dir" -type f -name 'blk_*' -print0 \
        | sort -z \
        | xargs -0 fincore -b -n -o PAGES,SIZE,RES,DIRTY,FILE > "$file"
    awk '{resident += $3; logical += $2} END {printf "resident_bytes=%.0f\nlogical_bytes=%.0f\n", resident, logical}' \
        "$file" | tee "$result/cache-$name.txt"
    cat /proc/meminfo > "$result/meminfo-$name.txt"
    date -u +%FT%T.%NZ > "$result/cache-$name-at.txt"
}

resident_bytes() {
    awk -F= '$1 == "resident_bytes" {print $2}' "$result/cache-$1.txt"
}

case "$action" in
    drop)
        sync
        sudo -n sh -c 'printf 3 > /proc/sys/vm/drop_caches'
        sleep 1
        snapshot drop
        [[ "$(resident_bytes drop)" -eq 0 ]]
        ;;
    verify-cold)
        snapshot verify-cold
        [[ "$(resident_bytes verify-cold)" -eq 0 ]]
        ;;
    verify-warm)
        snapshot verify-warm
        resident=$(resident_bytes verify-warm)
        if [[ "$resident" -ne "$expected_warm_bytes" ]]; then
            echo "warm proof failed: resident=$resident expected=$expected_warm_bytes" >&2
            exit 1
        fi
        ;;
    *)
        echo "unknown action: $action" >&2
        exit 2
        ;;
esac
