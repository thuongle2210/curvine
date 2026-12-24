# Phase 6.1 Benchmark Assets

This directory contains the reproducible assets for the Phase 6.1 Compio buffered/splice versus Tokio buffered/sendfile benchmark.

Result report:

- [Same-shard benchmark Phase 6.1](../same_shard_benchmark_phase_6_1.md)
- [Original benchmark plan](../fair_compio_tokio_benchmark_plan_6_1.md)

## Scope

The checked-in assets reproduce the measured warm 16 KiB setup:

```text
Mechanisms:       Compio buffered, Compio splice, Tokio buffered, Tokio sendfile
Request size:     16 KiB
Readers:          4 and 8
Queue depth:      1 per reader
Runtime:          60 seconds
Worker CPUs:      0,1 (two physical cores)
Worker threads:   8
Master CPU:       3
Client CPUs:      0-3
SMT:              disabled
Cache state:      warm active set, 6 GiB
Compio interval:  128
Metrics:          exact counters on; optional stage/profile metrics off
```

Cold-to-warm support is also included, but cold results must be classified separately from the warm report. The 256 KiB next stage uses the same 4 mechanisms, 4/8 readers, and 3 repetitions (24 warm trials) through the same controller and config templates.

## Contents

```text
config/     Sanitized TOML templates and renderer
fio/        FIO workload generator
scripts/    Host setup, cache, launch, monitor, analyze, affinity, and controller scripts
COMMANDS.md Copy/paste setup and execution sequence
MANIFEST.md Frozen identities, hashes, hardware, and file counts
```

## Artifact Policy

Commit only reusable benchmark code, templates, manifests, summaries, and documentation here.

Do not commit:

- the generated 60 GiB dataset;
- raw FIO JSON or per-second logs;
- `pidstat`, `mpstat`, `vmstat`, `iostat`, `nstat`, or `/proc` snapshots;
- Prometheus snapshots;
- Worker/Master/FUSE logs;
- SSH keys, tokens, passwords, AWS account IDs, instance IDs, or security-group IDs;
- runtime public/private host addresses;
- raw results containing internal endpoint or customer information.

Runtime artifacts belong under an external result root, for example:

```text
$PHASE6_ROOT/results/<round>/<lane>/<trial>/
```

## Quick Start

1. Copy `config/env.example` to `config/env.local` and fill in local paths and the server private address.
2. Render configs with `config/render_configs.py`.
3. Deploy the rendered configs and this `scripts/` directory to the two benchmark hosts.
4. Follow `COMMANDS.md` to install tools, disable SMT, start Master/Worker/FUSE, and verify the dataset.
5. Generate FIO files with `fio/generate_fio.py`.
6. Run a warm screen with `scripts/run_screen.py`; use `--enforce-saturation` for the unsaturated mechanism matrix.
7. Analyze the result with `scripts/analyze_client.py`, `scripts/analyze_server.py`, and `scripts/saturation_report.py`.
8. Aggregate all completed manifests with `scripts/summarize_repetitions.py`.

All scripts fail closed on boot-ID changes, nonzero exact-counter mismatches, FD exhaustion, wrong affinity, or FIO errors where the relevant proof is available.

## Important Notes

- A private network ceiling is measured with `iperf3` before trials.
- The 16-reader warm point is a network-pressure sensitivity point, not the unsaturated mechanism comparison.
- Use 4/8 readers for the warm mechanism screen.
- Cold-to-warm 16 KiB reads saturate the default gp3 3,000-IOPS baseline even at 4 readers; use 1/2-reader diagnostics or provision more IOPS before making a cold mechanism claim.
- `taskset` is not kernel/IRQ isolation. Record `%soft`, `%irq`, NIC IRQ masks, `irqbalance`, run queue, and process affinity.
- Public IPv4 reassignment can stop/start the instances and change boot IDs. Never aggregate trials across boot IDs.
