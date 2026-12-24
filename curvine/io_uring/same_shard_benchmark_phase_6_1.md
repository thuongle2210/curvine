# Curvine Same-Shard Benchmark — Phase 6.1 Warm Result

Generated: 2026-12-24

## Status and Decision

**The fixed warm screen is valid: 24/24 trials passed across three repetitions.**

The checked-in reproduction bundle is in [`phase_6_1/`](./phase_6_1/README.md):

- [`phase_6_1/COMMANDS.md`](./phase_6_1/COMMANDS.md) — setup and execution runbook;
- [`phase_6_1/MANIFEST.md`](./phase_6_1/MANIFEST.md) — fixed identities, hardware, dataset, and trial corpus;
- [`phase_6_1/config/`](./phase_6_1/config/) — sanitized lane/client TOML templates and renderer;
- [`phase_6_1/fio/`](./phase_6_1/fio/) — deterministic 1/2/4/8/16-reader workload generator;
- [`phase_6_1/scripts/`](./phase_6_1/scripts/) — host, cache, affinity, monitor, controller, and analyzer scripts.

This report covers the first fair Phase 6.1 mechanism screen:

- Compio same-shard buffered reads;
- Compio same-shard splice reads;
- Tokio buffered reads;
- Tokio `sendfile(2)` reads.

The fixed point is 16 KiB random reads on two physical Worker cores with 4 and 8 FIO readers. The selected active set is fully warm before every measured trial.

**Current result:** Compio buffered has the highest throughput and the lowest Worker CPU per successful I/O at both 4 and 8 readers. Compio splice does not provide a throughput or CPU benefit in this screen. Tokio `sendfile` reduces Worker CPU per I/O versus Tokio buffered but does not improve throughput or mean/tail latency.

This is a scoped result, not a production-wide claim. It does not cover 256 KiB, 3 Worker physical cores, `worker_threads=16`, or the requested extra fourth/fifth repetitions. Cold-to-warm results are discussed only as a separate saturation diagnostic and are not mixed into this warm corpus.

## Executive Result

Positive IOPS and throughput deltas are better. Positive latency and CPU-per-I/O deltas are worse; lower is better.

### Three-round aggregate

| Readers | Lane | IOPS | CV | Payload | Mean | p95 | p99 | p99.9 | Worker CPU / I/O |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 4 | Compio buffered | **29,012.08** | 0.20% | 453.31 MiB/s | 133.25 µs | 179.20 µs | 204.46 µs | 236.54 µs | **17.435 µs** |
| 4 | Compio splice | 28,204.31 | 0.81% | 440.69 MiB/s | 137.18 µs | 181.93 µs | 206.51 µs | 238.59 µs | 21.965 µs |
| 4 | Tokio buffered | 26,580.47 | 0.67% | 415.32 MiB/s | 145.80 µs | 193.54 µs | 220.16 µs | 311.30 µs | 27.984 µs |
| 4 | Tokio sendfile | 25,766.31 | 0.51% | 402.60 MiB/s | 150.47 µs | 200.36 µs | 224.26 µs | 254.29 µs | 26.307 µs |
| 8 | Compio buffered | **46,881.31** | 0.15% | 732.52 MiB/s | 166.66 µs | 244.74 µs | 288.77 µs | 355.67 µs | **18.008 µs** |
| 8 | Compio splice | 46,333.21 | 0.36% | 723.96 MiB/s | 168.65 µs | 242.69 µs | 286.04 µs | 348.84 µs | 21.096 µs |
| 8 | Tokio buffered | 44,637.54 | 0.96% | 697.46 MiB/s | 175.12 µs | 249.51 µs | 292.86 µs | 354.30 µs | 26.041 µs |
| 8 | Tokio sendfile | 43,807.83 | 0.58% | 684.50 MiB/s | 178.50 µs | 252.93 µs | 295.59 µs | 362.50 µs | 23.637 µs |

### Relative to Compio buffered

Paired comparisons use the same round before averaging.

| Readers | Candidate | IOPS delta | Winning rounds | CPU per I/O delta |
|---:|---|---:|---:|---:|
| 4 | Compio splice | -2.79% | 0/3 | +25.99% |
| 4 | Tokio buffered | -8.38% | 0/3 | +60.59% |
| 4 | Tokio sendfile | -11.19% | 0/3 | +50.91% |
| 8 | Compio splice | -1.17% | 0/3 | +17.14% |
| 8 | Tokio buffered | -4.79% | 0/3 | +44.61% |
| 8 | Tokio sendfile | -6.56% | 0/3 | +31.25% |

### Tokio sendfile versus Tokio buffered

| Readers | IOPS | CPU per I/O | Mean latency | p99 |
|---:|---:|---:|---:|---:|
| 4 | -3.06% | -5.97% | +3.20% | +1.90% |
| 8 | -1.86% | -9.15% | +1.93% | +0.93% |

Tokio sendfile reduces CPU per completed I/O versus Tokio buffered, but its throughput is lower and its mean/tail latency is not improved. The 8-reader CPU reduction is repeatable in two of three rounds above 5%, while the throughput loss is below the fixed 3% throughput signal threshold. This is a CPU-efficiency trade-off, not an end-to-end throughput win.

## Benchmark Scope

The reported corpus is:

```text
Cache state:       warm-active-set
Request size:      16 KiB
Readers:           4 and 8
Queue depth:       1 per reader
Runtime:           60 seconds per trial
Repetitions:       3 per mechanism/concurrency
Mechanisms:        4
Valid trials:      24
Completed reads:   52,421,117
Completed bytes:   858,867,580,928
```

Excluded from this comparative result:

- 16-reader warm-pressure trials, which are network-limited diagnostics;
- cold-to-warm trials, which are disk/IOPS-limited diagnostics;
- 256 KiB payloads;
- 3-Worker-core sensitivity points;
- `worker_threads=16` sensitivity points;
- earlier EC2 boots and pre-restart attempts;
- any trial with missing cache, route, count/byte, affinity, or monitor proof.

## Controlled Mechanism Delta

Only the response/read mechanism fields differ between the four lanes.

| Lane | Network backend | `compio_async_read` | `compio_splice_read` | `enable_send_file` |
|---|---|---:|---:|---:|
| Compio buffered | Compio | true | false | true; inactive for Compio framing |
| Compio splice | Compio | true | true | true; inactive for Compio framing |
| Tokio buffered | Tokio | false | false | false |
| Tokio sendfile | Tokio | false | false | true |

`worker.enable_splice=false` is fixed in all four lanes. It is the legacy receive/splice setting and is independent of `compio_splice_read`.

The effective request/response paths are:

```text
Compio buffered:
  local file -> io_uring READ -> reusable BytesMut -> Compio socket write

Compio splice:
  local file -> io_uring SPLICE -> shard-local pipe -> Compio socket SPLICE
  (protocol prefix remains in memory)

Tokio buffered:
  local file -> synchronous LocalFile read on Tokio blocking pool
             -> memory-backed Tokio socket write

Tokio sendfile:
  local file -> LocalFile produces eligible file-backed data slice
             -> sendfile(2) through Tokio RPC framing
```

Tokio sendfile was selected by the fixed `enable_send_file=true` lane and eligible regular local files. The measured runs did not use `strace`, so this report does not claim a per-trial syscall trace. The configured eligibility is unchanged across repetitions.

## Build Identities

All four lanes used the same source and one frozen release binary per process role.

| Artifact | Identity |
|---|---|
| Source branch | `perf/phase6-compio-splice-read` |
| Commit | `e164b93a5b3d8ad0fef221e90c8b4973183d4dd9` |
| Curvine release | `0.6.1-alpha` |
| Server SHA-256 | `9b742cddc87170b97d3c64df0a06a80b662b302c3fafc6b91a260ae287bd5239` |
| FUSE SHA-256 | `04275a48911c830c49ff5f48aaea65c78da3b090da9ccac863b288ff4582f933` |
| Server build features | `compio-net` |
| Compio profile feature | absent |
| Profile marker | absent |

Build commands:

```bash
cargo build --release -p curvine-server --features compio-net
cargo build --release -p curvine-fuse
```

No source or binary rebuild occurred between lanes or repetitions in this reported boot.

## Hardware and Host Topology

Both machines are AWS `c6in.2xlarge` instances with 16 GiB nominal memory and the same Ubuntu/kernel generation.

| Role | Machine | Online benchmark topology | Process placement |
|---|---|---|---|
| Master + Worker | one `c6in.2xlarge` | 4 physical cores, SMT disabled | Worker on CPUs 0,1; Master on CPU 3 |
| Client + FUSE + FIO | separate `c6in.2xlarge` | 4 physical cores, SMT disabled | all process affinity `0-3` |

Important details:

```text
Worker physical core count: 2
Master physical core count: 1
Spare Worker-host core:     CPU 2, not assigned to benchmark processes
Client physical cores:      4
SMT:                         disabled on both hosts
Worker threads:              8
Master/Worker host reuse:    yes; Master is co-located on CPU 3
```

The complete Curvine process and every measured TID remained inside its expected CPU mask. `taskset` constrains user-space scheduling; it does not isolate kernel softirqs. `irqbalance` remained active and NIC interrupts were recorded with `mpstat` `%soft`. CPU 2 was not assigned to Curvine but remained available to kernel/control work, which is an intentional difference from a fully isolated 3-core Worker pressure test.

The benchmark uses a direct private address path between hosts. Public control addresses were volatile and are intentionally not copied into this report. Earlier stop/start events changed both boot IDs, so all earlier attempts are excluded. The 24 accepted trials in this report ran on one fixed Worker boot and one fixed client boot.

## Storage and gp3 Configuration

```text
Worker data device:   /dev/nvme1n1
Filesystem:           ext4
Device size:          100 GiB
Mounted at:           /mnt/data
IO scheduler:         none / mq-deadline
Used after dataset:   approximately 61 GiB
Free after dataset:   approximately 33 GiB
```

The benchmark EBS was specified as a standard gp3 device with the default baseline:

```text
gp3 provisioned IOPS:       3,000
 gp3 throughput baseline:   125 MiB/s
```

At 16 KiB, 3,000 IOPS corresponds to approximately:

```text
3,000 × 16 KiB = 46.9 MiB/s
```

Therefore, random cold 16 KiB reads are IOPS-limited before they are 125 MiB/s limited.

### Volume identity caveat

The originally requested EBS volume ID and the NVMe serial observed on the guest did not match. The runner could not independently call the AWS `DescribeVolumes` control-plane API. The same mounted device, NVMe serial, filesystem UUID, and data tree remained unchanged for all 24 reported trials, so the four-lane A/B uses a fixed device. The association between the on-guest device and the originally requested AWS volume ID remains unverified and must be resolved before claiming exact volume-provisioning provenance.

## Dataset and Cache State

### Full stored dataset

```text
Logical files:         240
Per-file size:         256 MiB
Logical total:         60 GiB
Exact logical bytes:   64,424,509,440
Worker block files:    240
Worker payload bytes:  64,424,509,440
```

Files are fully allocated, not sparse. They were generated through Curvine/FUSE; no Worker `blk_*` files were hand-created.

### Measured active set

Only the first 24 files are in this warm benchmark:

```text
Files:                 randread-000.bin .. randread-023.bin
File count:            24
Per file:              256 MiB
Active-set bytes:      6,442,450,944 (6 GiB)
```

Warm procedure for every trial:

1. stop unrelated FIO/read activity;
2. `sync`;
3. write `3` to `/proc/sys/vm/drop_caches`;
4. require exactly zero resident Worker block bytes with `fincore`;
5. sequentially read the 24 active files through FUSE using a direct FUSE read command;
6. run `sync` and wait for cache state to settle;
7. require exactly 6,442,450,944 resident payload bytes with `fincore`;
8. run the 60-second random-read trial;
9. require the same 6 GiB resident after the run;
10. reject material physical EBS read traffic.

Measured FIO itself uses `direct=1`. Curvine explicit read-ahead is disabled. Thus the Worker page cache is warm, while the client/FUSE workload remains direct random reads rather than sequential cache-refill I/O.

## FIO Workload and Randomness

Fixed options:

```ini
thread=1
ioengine=libaio
direct=1
rw=randread
bs=16k
iodepth=1
time_based=1
runtime=60
group_reporting=1
randrepeat=1
norandommap=1
lat_percentiles=1
percentile_list=50:95:99:99.9
```

Every job has one deterministic seed:

```text
job i seed = 4242 + i
```

The seed and file grouping are identical in every lane and repetition. `rw=randread`, `direct=1`, `norandommap=1`, and random file service preserve random offset/file selection; cache residency does not turn the measured request sequence into a sequential scan.

File groups are disjoint and cover each active-set file exactly once:

```text
4-reader point:  6 files/job, 1.5 GiB/job, 24 files total
8-reader point:  3 files/job, 768 MiB/job, 24 files total
```

The disjoint mapping avoids the earlier FD-exhaustion problem caused by making every job open all 24 files. It also keeps exactly 4 or 8 independent FIO reader threads.

## Worker and Client Configuration

### Fixed Worker settings

```toml
[worker]
io_threads = 2
worker_threads = 8
executor_threads = 2
scheduler_threads = 1
transfer_io_threads = 0
compio_cpus = [0, 1]
block_checksum = false
block_checksum_verify = false
enable_splice = false
io_stage_metrics_enabled = false
```

Fixed Compio defaults from the source configuration:

```text
command capacity:              1024
ring capacity:                 4096
event interval:                128
max connections per shard:     1024
max read operations per shard: 256
max read bytes per shard:      256 MiB
max frame size:                64 MiB
```

The first four values use the source defaults and are not rewritten per lane. The Compio shard count is two because `compio_cpus=[0,1]` is explicit. Tokio keeps the field for config parity, but it is inactive.

### Fixed client/FUSE settings

```toml
[client]
block_size = "256MB"
read_chunk_size = "16KB"
read_chunk_num = 1
read_pipeline_depth = 1
read_parallel = 1
short_circuit = false
enable_read_ahead = false
read_ahead_len = "0"
enable_block_conn_pool = true

[fuse]
io_threads = 4
worker_threads = 8
direct_io = true
write_back_cache = false
```

### Per-lane hashes

```text
Compio buffered: 29974cf6466f3c433e15006c592fd1b13af4025d3b3819fdb6d67a1b095d9f3c
Compio splice:   641b9e9829786632eafaad565d6ae6126a7008e97900fee5ab53cedfecae9303
Tokio buffered:  b23b65c8b851fbc216d4cfd7e5a22ba83533c5752de727fb071368bb57a272d7
Tokio sendfile:  46bbfb94eac57931771d223ce01ee17c4cd9d3b2fa50593e7a2ae64e99bd7d7a
Client/FUSE:     467059340721d7f82fbd4e521326f3959d9fbfe4de27a2f4e40a432916c80eba
```

## Is This a Fair Benchmark?

Yes, for the fixed warm 16 KiB, 4/8-reader, 2-physical-core point described above.

Fairness controls used:

- same server and FUSE binary hashes;
- same commit and toolchain;
- same client and FUSE host;
- same Worker and Master host;
- same dataset, active set, file grouping, and deterministic FIO seeds;
- same 60-second runtime and QD1;
- same CPU masks, SMT state, Worker thread count, and Compio event interval;
- same cache drop/prewarm/fincore procedure;
- same 6 GiB residency proof before and after;
- same monitor interval and collection policy;
- exact count, byte, error, and fallback assertions;
- counterbalanced lane order:
  - round 1: Compio buffered, Compio splice, Tokio buffered, Tokio sendfile;
  - round 2: reverse-biased order used to reduce time-order bias;
  - round 3: Compio splice, Tokio buffered, Tokio sendfile, Compio buffered;
- only mechanism-selection fields differ between lane configs.

The benchmark is **not** fair as a general statement across different request sizes, CPU counts, Worker thread counts, client capacities, or network ceilings. Those points are outside this report.

## Metrics State

The measured binary was not run with optional per-stage/profile instrumentation.

```toml
io_stage_metrics_enabled = false
```

The Compio profile feature and profile marker were absent.

Therefore:

- no RPC receive/dispatch/admission/response stage histograms;
- no Compio profile stage timers;
- no per-transfer sampled splice-stage timers;
- no network-write mode histogram overhead;
- no `with_label_values()` sampling work on the read path;
- no Prometheus scraping during the measured FIO window.

Exact correctness counters remain authoritative and are always updated:

```text
read_count / read_bytes
compio_read_count / compio_read_bytes
compio_read_error_count
compio_sync_read_fallbacks
compio_splice_read_count / compio_splice_read_bytes
compio_splice_read_fallbacks
```

Master and Worker Prometheus snapshots were captured immediately before and after each trial, outside the measured window. OS/FIO measurements came from `pidstat`, `mpstat`, `vmstat`, `iostat`, `nstat`, `ip -s`, `/proc/stat`, per-TID affinity, and FIO JSON/per-second logs.

This is therefore a **metrics-off performance run with exact counters on**, not a run with all instrumentation removed. Exact count/byte proof remains unsampled by design.

## Correctness Proof

All 24 trials passed:

- exact FIO read-count delta equals Worker `read_count` delta;
- exact FIO byte delta equals Worker `read_bytes` delta;
- Compio lanes have exact `compio_read_count/bytes` equality;
- Compio splice lanes have exact `compio_splice_read_count/bytes` equality;
- Tokio lanes have zero Compio read/splice deltas;
- Compio synchronous fallbacks: zero;
- eligible Compio splice fallbacks: zero;
- Compio read errors: zero;
- FIO errors/short I/O/dropped I/O: zero;
- QD1: 100%;
- 4 or 8 expected FIO per-job logs present for every trial;
- 6 GiB resident before and after every warm trial;
- no `EMFILE`/"Too many open files" error;
- no process or TID outside its fixed CPU mask;
- no NIC errors, drops, discards, or loss failures;
- Worker and client CPU steal below the rejection limits.

Lane totals in the 24-trial corpus:

| Lane | Completed reads | Completed bytes |
|---|---:|---:|
| Compio buffered | 13,661,085 | 223,823,216,640 |
| Compio splice | 13,417,023 | 219,824,504,832 |
| Tokio buffered | 12,819,456 | 210,033,967,104 |
| Tokio sendfile | 12,523,553 | 205,185,892,352 |
| **Total** | **52,421,117** | **858,867,580,928** |

The maximum observed Worker CPU-steal percentage was 0.000%. The maximum client CPU-steal percentage was 0.00414% in one sample. Both are far below the 5% median / 10% p95 rejection limits.

## Per-Round IOPS

### 4 readers

| Round | Compio buffered | Compio splice | Tokio buffered | Tokio sendfile |
|---:|---:|---:|---:|---:|
| 1 | 29,039.03 | 28,259.30 | 26,771.14 | 25,831.44 |
| 2 | 28,946.03 | 27,952.40 | 26,415.13 | 25,615.34 |
| 3 | 29,051.18 | 28,401.23 | 26,555.16 | 25,852.15 |

### 8 readers

| Round | Compio buffered | Compio splice | Tokio buffered | Tokio sendfile |
|---:|---:|---:|---:|---:|
| 1 | 46,949.14 | 46,282.16 | 44,202.20 | 43,520.79 |
| 2 | 46,883.50 | 46,196.85 | 45,061.88 | 43,996.80 |
| 3 | 46,811.29 | 46,520.62 | 44,648.54 | 43,905.88 |

The largest lane IOPS CV at one reader count is 0.96%. Paired direction is stable: Compio buffered beats every other lane in all three rounds at both 4 and 8 readers.

## Saturation Analysis

### Network ceiling

The current-boot private `iperf3` test measured:

```text
Sent:         9.529 Gbit/s
Received:     9.527 Gbit/s
Retransmits:  0
```

Global client-host `nstat` showed one non-ideal event in Round 3, 8-reader Tokio buffered: six TCP retransmit counters and seven timeout counters increased during the monitor interval. The server-side counters and both NIC error/drop counters did not increase, and FIO completed exactly with no I/O error. Because `nstat` is host-global and also counts controller/SSH and connection-establishment traffic, this event is not proof of a Curvine data-plane loss. It is disclosed rather than silently discarded. The lane's IOPS and CV are not improved by removing it, and no performance claim depends on it.

Warm screen network use:

| Readers | Lane | Mean wire rate / `iperf3` ceiling |
|---:|---|---:|
| 4 | Compio buffered | 40.28% |
| 4 | Compio splice | 39.15% |
| 4 | Tokio buffered | 36.90% |
| 4 | Tokio sendfile | 35.91% |
| 8 | Compio buffered | 65.08% |
| 8 | Compio splice | 64.32% |
| 8 | Tokio buffered | 61.97% |
| 8 | Tokio sendfile | 61.06% |

The worst 8-reader trial reached approximately 65.2% of the measured link ceiling. Per-second FIO payload logs did not show a one-second interval near 9.53 Gbit/s. This is below the 80% screening target.

The prior 16-reader pressure point reached approximately 92–99% and is therefore excluded from the mechanism ranking. Its existence demonstrates why 8 readers is the selected unsaturated screen.

### Client and Worker CPU

Average CPU busy values over the three repetitions:

| Readers | Lane | Client CPU busy | Worker-host selected-CPU busy |
|---:|---|---:|---:|
| 4 | Compio buffered | 48.36% | 28.40% |
| 4 | Compio splice | 46.89% | 32.96% |
| 4 | Tokio buffered | 44.71% | 42.17% |
| 4 | Tokio sendfile | 46.29% | 37.01% |
| 8 | Compio buffered | 65.42% | 43.83% |
| 8 | Compio splice | 65.38% | 49.56% |
| 8 | Tokio buffered | 64.19% | 59.92% |
| 8 | Tokio sendfile | 65.33% | 56.25% |

All 8-reader lane averages and p95 values remain below the 80% screening target. Client CPU is the larger resource after network, while Worker capacity remains available in every lane.

### Warm EBS activity

```text
Physical EBS read IOPS:     effectively 0
Physical EBS read MiB/s:     effectively 0
EBS utilization:            effectively 0%
```

The full 6 GiB active set was resident, so storage does not explain the warm mechanism ranking.

### Separate cold diagnostic

Cold-to-warm trials are intentionally not in the 24-trial aggregate. In the separate 16 KiB diagnostic, EBS remained near 98% utilization while delivering approximately 3.2k physical reads/s and 55–56 MiB/s, even at four readers. That is consistent with the standard gp3 IOPS baseline. Network use was only about 0.6–0.7 Gbit/s.

Conclusion:

- warm: network and client CPU are the external constraints, but 4/8 readers remain unsaturated;
- cold: gp3 IOPS/storage queue is saturated;
- an unsaturated cold comparison requires a 1/2-reader disk-knee screen or a higher provisioned IOPS volume.

## Interpretation

### Compio buffered versus Compio splice

At 4 readers, Compio splice loses 2.79% IOPS and uses 25.99% more Worker CPU per I/O.

At 8 readers, Compio splice loses 1.17% IOPS and uses 17.14% more Worker CPU per I/O.

Splice has a slightly lower aggregate p99 at 8 readers, but mean latency is higher and the result does not provide a throughput or CPU-efficiency gain. The 8-reader p99 difference is below 1% and does not overcome the repeatable IOPS and CPU regressions.

**Decision:** retain splice as an opt-in functional path; do not claim a warm performance benefit from Plan 6 at this point.

### Compio versus Tokio

Compio buffered beats Tokio buffered by 8.38% at 4 readers and 4.79% at 8 readers. It beats Tokio sendfile by 11.19% and 6.56%, respectively. Every paired round supports the direction.

Compio's advantage also appears in Worker CPU per I/O:

- versus Tokio buffered: 60.59% lower CPU per I/O at 4 readers and 44.61% lower at 8;
- versus Tokio sendfile: 50.91% lower at 4 readers and 31.25% lower at 8.

These values support the fixed benchmark point, not a claim for every request size or topology.

### Tokio sendfile versus Tokio buffered

Tokio sendfile trades throughput for lower Worker CPU per I/O:

- 8 readers: IOPS -1.86%, CPU per I/O -9.15%;
- 4 readers: IOPS -3.06%, CPU per I/O -5.97%.

Its mean and p99 latency remain slightly worse in the aggregate, so it should be interpreted as a CPU-saving response mechanism rather than a throughput winner for this workload.

## Reproduction Runbook

### 1. Disable SMT before the matrix

```bash
echo off | sudo tee /sys/devices/system/cpu/smt/control
lscpu -e=CPU,CORE,SOCKET,NODE,ONLINE,MAXMHZ,MINMHZ
```

Require CPUs 0–3 online and CPUs 4–7 offline.

### 2. Start one mechanism

```bash
# Master
ulimit -n 524288
taskset -c 3 curvine-server \
  --service master \
  --conf "$SERVER_CONFIG"

# Worker, 2 physical cores
ulimit -n 524288
taskset -c 0,1 curvine-server \
  --service worker \
  --conf "$SERVER_CONFIG"

# Client/FUSE, separate host
ulimit -n 524288
sudo taskset -c 0,1,2,3 curvine-fuse \
  --conf "$CLIENT_CONFIG"
```

The high soft `nofile` limit is required. The initial setup failure used the default soft limit of 1024 and was rejected from all reported results.

### 3. Prove the warm cache

```bash
sync
sudo sh -c 'echo 3 > /proc/sys/vm/drop_caches'

find "$WORKER_BLOCK_DIR" -type f -name 'blk_*' -print0 \
  | sort -z \
  | xargs -0 fincore -b -n -o PAGES,SIZE,RES,DIRTY,FILE \
  > fincore-empty.txt
```

Require zero resident bytes, then prewarm the 24 active files sequentially through FUSE and require exactly 6,442,450,944 resident bytes.

### 4. Run the measured FIO workload

```bash
ulimit -n 524288
taskset -c 0,1,2,3 fio "$FIO_FILE" \
  --readonly \
  --eta=always \
  --status-interval=1 \
  --output-format=json \
  --output="$RESULT/client/fio.json" \
  --write_bw_log="$RESULT/client/fio-bw" \
  --write_iops_log="$RESULT/client/fio-iops" \
  --write_lat_log="$RESULT/client/fio-lat" \
  --log_avg_msec=1000 \
  --log_unix_epoch=1
```

Use the generated 4-reader or 8-reader file. The only file-group difference is concurrency; block size, runtime, seed policy, active set, and QD1 remain fixed.

### 5. Collect monitors

Worker:

```bash
pidstat -u -r -w -t -p "$WORKER_PID,$MASTER_PID" 1 75
mpstat -P 0,1 1 75
mpstat -P 3 1 75
vmstat 1 75
iostat -dx 1 75
cat /proc/stat
```

Client:

```bash
pidstat -u -r -w -t -p "$FUSE_PID,$FIO_PID" 1 75
mpstat -P 0,1,2,3 1 75
vmstat 1 75
iostat -dx 1 75
```

Capture `/proc/stat`, process affinity, process limits, link counters, and exact metric snapshots before and after. For sub-second network-burst proof, add `sar -n DEV 1 72` and `ethtool -S ens5` in the next run; the current report has one-second FIO BW logs and before/after NIC counters.

## Raw Evidence

Raw artifacts are intentionally outside the Git repository. They include:

- exact server/client config copies and hashes;
- binary hashes and version JSON;
- FIO job files, `.showcmd`, JSON, and per-second logs;
- `pidstat`, `mpstat`, `vmstat`, `iostat`, NIC, and `/proc/stat` snapshots;
- exact metric snapshots before and after;
- `fincore`, process affinity, FD limit, and boot-ID manifests;
- Worker/Master/FUSE logs;
- invalid setup attempts and rejection reasons.

No 60 GiB dataset, raw logs, monitor output, credentials, SSH keys, private endpoints, AWS account data, or environment dumps are committed. Reusable controller/config/FIO assets are available in [`phase_6_1/`](./phase_6_1/README.md).

## Remaining Work and Limitations

1. Run the requested additional fourth/fifth warm repetitions if a five-round aggregate is required.
2. Run the next 256 KiB warm stage with the same four mechanisms, 4/8 readers, 2 physical Worker cores, `worker_threads=8`, and three repetitions (24 trials). The checked-in renderer and FIO/controller scripts already support this stage; use separate saturation classification because a larger payload can approach the 10 Gbit/s link sooner.
3. Add `worker_threads=16` sensitivity cells, then 3-Worker-core pressure cells or move Master to another host for clean 3-core isolation.
4. Resolve or document the EBS volume-identity mismatch before production-volume claims.
5. Add a 1/2-reader cold gp3 IOPS-knee diagnostic, or increase provisioned IOPS, before comparing cold mechanisms.
6. Optionally add an untimed `strace` proof for Tokio `sendfile(2)` route selection; do not trace measured trials.
7. Add continuous NIC-second-rate collection if sub-second network-burst proof is required.

## Sensitive Data Review

- Report scope: this document only.
- Public-control addresses, instance IDs, volume IDs, security-group IDs, credentials, SSH keys, and environment secrets are omitted.
- Machine roles, hardware model, software versions, public build hashes, benchmark topology, and measured performance are retained.
- Raw runtime config and endpoint evidence remain outside the repository.
