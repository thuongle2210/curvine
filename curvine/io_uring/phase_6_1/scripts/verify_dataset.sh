#!/usr/bin/env bash
set -euo pipefail

readonly logical=${ACTIVE_SET_ROOT:-${PHASE6_DATASET:-/curvine-fuse/phase6-1-randread}}
readonly physical=${SERVER_BLOCK_DIR:-/mnt/data/curvine-bench/data}
readonly expected_files=${DATASET_FILES:-240}
readonly expected_file_bytes=${DATASET_FILE_BYTES:-268435456}
readonly expected_total_bytes=${DATASET_TOTAL_BYTES:-64424509440}
readonly out=${1:-/tmp/phase6-1-dataset.txt}

mkdir -p "$(dirname "$out")"
files=$(find "$logical" -maxdepth 1 -type f -name 'randread-*.bin' | wc -l)
sizes=$(find "$logical" -maxdepth 1 -type f -name 'randread-*.bin' -printf '%s\n' | sort -nu)
total=$(find "$logical" -maxdepth 1 -type f -name 'randread-*.bin' -printf '%s\n' | awk '{s += $1} END {printf "%.0f", s}')
block_files=$(find "$physical" -type f -name 'blk_*' | wc -l)
block_logical=$(find "$physical" -type f -name 'blk_*' -printf '%s\n' | awk '{s += $1} END {printf "%.0f", s}')
block_allocated=$(du -s -B1 "$physical" | awk '{print $1}')
available=$(df -B1 --output=avail "$physical" | tail -n 1 | tr -d ' ')

{
    echo "verified_at_utc=$(date -u +%FT%T.%NZ)"
    echo "logical_dir=$logical"
    echo "physical_dir=$physical"
    echo "logical_files=$files"
    echo "logical_unique_sizes=$sizes"
    echo "logical_total_bytes=$total"
    echo "worker_block_files=$block_files"
    echo "worker_block_logical_bytes=$block_logical"
    echo "worker_tree_allocated_bytes=$block_allocated"
    echo "data_volume_available_bytes=$available"
} | tee "$out"

[[ "$files" -eq "$expected_files" ]]
[[ "$sizes" == "$expected_file_bytes" ]]
[[ "$total" -eq "$expected_total_bytes" ]]
[[ "$block_files" -gt 0 ]]
[[ "$block_logical" -ge "$expected_total_bytes" ]]
[[ "$block_allocated" -ge "$expected_total_bytes" ]]
