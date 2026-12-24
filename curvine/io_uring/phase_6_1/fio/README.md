# FIO Assets

Generate deterministic 16 KiB/256 KiB random-read jobs with:

```bash
python3 generate_fio.py \
  --output-dir ./generated \
  --block-sizes 16k 256k \
  --jobs 1 2 4 8 16
```

Each generated job file uses:

```ini
thread=1
ioengine=libaio
direct=1
rw=randread
iodepth=1
time_based=1
runtime=60
randrepeat=1
norandommap=1
group_reporting=1
lat_percentiles=1
```

The active set is 24 files. The generator assigns each file to exactly one FIO job and emits `manifest.json` with file groups, random seeds, sizes, and hashes.

`group_reporting=1` intentionally yields one aggregate FIO JSON job for all process threads; per-job progress is retained in the one-second log files.

Do not commit generated runtime logs or `fio.json` output. Commit only the generator, sanitized examples, and a reviewed manifest/hash if needed.
