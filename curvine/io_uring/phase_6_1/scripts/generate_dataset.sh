#!/usr/bin/env bash
set -euo pipefail

readonly dataset=${ACTIVE_SET_ROOT:-${PHASE6_DATASET:-/curvine-fuse/phase6-1-randread}}
readonly expected_files=${DATASET_FILES:-240}
readonly expected_file_bytes=${DATASET_FILE_BYTES:-268435456}
readonly expected_total_bytes=${DATASET_TOTAL_BYTES:-64424509440}
readonly parallel=${DATASET_GENERATOR_PARALLEL:-8}

mkdir -p "$dataset"
current=$(find "$dataset" -maxdepth 1 -type f -name 'randread-*.bin' | wc -l)
if (( current != 0 )); then
    echo "dataset must be empty before generation; found $current files" >&2
    exit 1
fi

export DATASET="$dataset"
# shellcheck disable=SC2016  # $1 and $DATASET are evaluated by the child shell.
seq 0 $((expected_files - 1)) | xargs -P "$parallel" -I{} bash -c '
    set -euo pipefail
    i=$1
    printf -v name "randread-%03d.bin" "$i"
    dd if=/dev/zero of="$DATASET/$name" bs=1MiB count=256 conv=fsync status=none
' _ {}

sync
files=$(find "$dataset" -maxdepth 1 -type f -name 'randread-*.bin' | wc -l)
size_lines=$(find "$dataset" -maxdepth 1 -type f -name 'randread-*.bin' -printf '%s\n' | sort -nu)
total=$(find "$dataset" -maxdepth 1 -type f -name 'randread-*.bin' -printf '%s\n' | awk '{s += $1} END {printf "%.0f", s}')

[[ "$files" -eq "$expected_files" ]]
[[ "$size_lines" == "$expected_file_bytes" ]]
[[ "$total" -eq "$expected_total_bytes" ]]
printf 'files=%s\nfile_size=%s\ntotal_bytes=%s\n' "$files" "$expected_file_bytes" "$total"
