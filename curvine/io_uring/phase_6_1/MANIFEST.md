# Phase 6.1 Reproducibility Manifest

## Reported corpus

```text
Report scope:       warm-active-set, 16 KiB random read
Mechanisms:         Compio buffered, Compio splice, Tokio buffered, Tokio sendfile
Readers:            4 and 8
Queue depth:        1
Worker physical:    2 cores (CPUs 0,1)
Master physical:    1 core (CPU 3)
Client physical:    4 cores (CPUs 0-3)
SMT:                disabled
Worker threads:     8
Repetitions:        3
Valid trials:       24
Completed reads:    52,421,117
Completed bytes:    858,867,580,928
```

## Frozen implementation

```text
Branch:             perf/phase6-compio-splice-read
Commit:             e164b93a5b3d8ad0fef221e90c8b4973183d4dd9
Release:            0.6.1-alpha
Server build:       cargo build --release -p curvine-server --features compio-net
FUSE build:         cargo build --release -p curvine-fuse
Server SHA-256:     9b742cddc87170b97d3c64df0a06a80b662b302c3fafc6b91a260ae287bd5239
FUSE SHA-256:       04275a48911c830c49ff5f48aaea65c78da3b090da9ccac863b288ff4582f933
compio-profile:     absent
Profile marker:     absent
```

## Runtime lane config hashes

These hashes refer to the deployed runtime configs. The checked-in `config/*.template.toml` files replace runtime addresses and paths with placeholders, so their hashes differ intentionally.

```text
compio-buffered:  29974cf6466f3c433e15006c592fd1b13af4025d3b3819fdb6d67a1b095d9f3c
compio-splice:    641b9e9829786632eafaad565d6ae6126a7008e97900fee5ab53cedfecae9303
tokio-buffered:   b23b65c8b851fbc216d4cfd7e5a22ba83533c5752de727fb071368bb57a272d7
tokio-sendfile:   46bbfb94eac57931771d223ce01ee17c4cd9d3b2fa50593e7a2ae64e99bd7d7a
client-16k:       467059340721d7f82fbd4e521326f3959d9fbfe4de27a2f4e40a432916c80eba
```

## Dataset

```text
Stored files:       240
Logical file bytes: 268435456 each
Full dataset:       64424509440 bytes (60 GiB)
Active files:       000..023
Active set:         6442450944 bytes (6 GiB)
Physical blocks:    240
Sparse:             no
Generation path:    Curvine/FUSE, not direct blk_* creation
```

## Host/storage

```text
Instance family:    c6in.2xlarge
Nominal memory:     16 GiB
OS:                 Ubuntu 26.04.1 LTS
Kernel:             7.0.0-1021-aws
NIC:                ENA
Private link:       same VPC/AZ direct path
iperf3 ceiling:     9.529 Gbit/s sent, 9.527 Gbit/s received, 0 retransmits
Storage:            100 GiB gp3
IOPS baseline:      3000
Throughput baseline:125 MiB/s
Filesystem:         ext4
Scheduler:          [none] mq-deadline
```

The warm data-volume identity is fixed within the reported boot, but the mapping from guest NVMe serial to the originally requested AWS volume ID was not independently verified through the AWS control plane. The exact same mounted device was used in all four lanes.

## Instrumentation policy

```toml
io_stage_metrics_enabled = false
```

```text
compio-profile feature: off
profile marker:         absent
exact Worker counters:  on
Prometheus during FIO:  not scraped
```

Before/after exact-counter snapshots were captured outside the measured workload. OS and FIO monitors were collected with `pidstat`, `mpstat`, `vmstat`, `iostat`, `nstat`, `ip -s`, `/proc/stat`, per-TID affinity, and FIO JSON/per-second logs.

## Metric and route proof

Every accepted trial required:

```text
FIO completed reads == read_count delta == path-specific read count delta
FIO completed bytes == read_bytes delta == path-specific read byte delta
Compio buffered: exact compio_read_count/bytes, zero splice deltas
Compio splice: exact compio_read_count/bytes and compio_splice_read_count/bytes
Tokio lanes: zero compio_read/splice deltas
Compio sync fallback delta: zero
Compio splice fallback delta: zero
Compio read error delta: zero
FIO error/short/drop: zero
QD1: 100%
```

## Validity and saturation gates

```text
Worker/client median steal: <= 5%
Worker/client p95 steal:    <= 10%
Warm screen network target: <= 80% measured iperf ceiling
Client CPU target:          <= 80%
Worker CPU target:          <= 80%
Warm disk utilization:      effectively 0%
```

The reported 4/8-reader warm points meet the 80% resource-screening target. The 16-reader pressure point did not and is excluded from the mechanism ranking.

## Excluded artifacts

Raw results, logs, dataset bytes, Prometheus dumps, SSH material, credentials, AWS account data, and runtime addresses are deliberately absent from this directory and from Git.
