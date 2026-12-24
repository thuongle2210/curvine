# Phase 6.1 Scripts

All scripts consume environment variables documented in [`config/env.example`](../config/env.example) or command-line arguments. No checked-in script contains a public/private benchmark address, boot ID, credential, or account identifier.

## Host setup

| Script | Purpose |
|---|---|
| `setup_host.sh` | Install tools, create directories, and set FD limits |
| `disable_smt.sh` | Disable SMT and fail if it remains active |
| `collect_host_manifest.sh` | Capture host/CPU/memory/network/storage identity |
| `network_baseline.sh` | Run one-shot `iperf3` server/client baseline |

## Data and cache

| Script | Purpose |
|---|---|
| `generate_dataset.sh` | Generate 240 fully allocated 256 MiB files through FUSE |
| `verify_dataset.sh` | Verify logical and physical dataset size/accounting |
| `prewarm_active_set.sh` | Read the 24-file/6 GiB active set through FUSE |
| `cache_control.sh` | Drop cache or prove zero/full residency |

## Process lifecycle

| Script | Purpose |
|---|---|
| `restart_server_lane.sh` | Stop/start pinned Master/Worker and prove lane startup |
| `restart_client_fuse.sh` | Stop/start pinned FUSE and prove mount/config |
| `verify_affinity.py` | Verify every selected process TID is in the expected CPU mask |

## Trial execution

| Script | Purpose |
|---|---|
| `launch_server_monitor.sh` | Launch synchronized Worker-side monitor/controller |
| `run_server_monitor.sh` | Capture CPU, disk, network, metrics, affinity, and `/proc/stat` |
| `run_client_trial.sh` | Run QD1 FIO and synchronized client monitors |
| `run_screen.py` | Run/resume one lane's 4/8-reader warm/cold cells with exact proof |
| `run_repetitions.py` | Counterbalanced multi-round lane controller with boot-ID gates |

## Analysis

| Script | Purpose |
|---|---|
| `analyze_client.py` | Parse FIO JSON/per-second logs, QD, latency, client CPU/steal |
| `analyze_server.py` | Parse exact counters, process CPU, and Worker/Master steal |
| `saturation_report.py` | Classify network/client/disk/Worker saturation against fixed gates |
| `summarize_repetitions.py` | Aggregate completed manifests into mean/CV/paired tables |

## Controller environment

The controller scripts require:

```bash
PHASE6_WORKER_HOST
PHASE6_CLIENT_HOST
PHASE6_WORKER_BOOT_ID
PHASE6_CLIENT_BOOT_ID
```

They optionally accept `SSH_IDENTITY`, `SSH_USER`, `PHASE6_ROOT`, and CPU-mask overrides.

Boot IDs are intentionally captured outside Git. The controller refuses to continue if either host changed after the campaign started.
