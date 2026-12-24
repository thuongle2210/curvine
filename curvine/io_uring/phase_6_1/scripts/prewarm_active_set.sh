#!/usr/bin/env bash
set -euo pipefail

readonly dataset=${ACTIVE_SET_ROOT:-${PHASE6_DATASET:-/curvine-fuse/phase6-1-randread}}
readonly mount=${FUSE_MOUNT:-/curvine-fuse}
readonly files=${ACTIVE_SET_FILES:-24}
readonly file_bytes=${DATASET_FILE_BYTES:-268435456}
readonly active_bytes=${ACTIVE_SET_BYTES:-$((files * file_bytes))}
readonly result=${1:-/tmp/phase6-1-prewarm}

mkdir -p "$result"
findmnt -rn -M "$mount" >/dev/null

date -u +%FT%T.%NZ > "$result/prewarm-started.txt"
for ((i = 0; i < files; i++)); do
    printf -v name 'randread-%03d.bin' "$i"
    path="$dataset/$name"
    [[ "$(stat -c %s "$path")" -eq "$file_bytes" ]]
    dd if="$path" of=/dev/null bs=4M iflag=direct status=none
done
sync
date -u +%FT%T.%NZ > "$result/prewarm-finished.txt"
printf 'active_files=%s\nactive_bytes=%s\n' "$files" "$active_bytes" > "$result/prewarm.txt"
