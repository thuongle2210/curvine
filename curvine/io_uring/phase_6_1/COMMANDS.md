# Phase 6.1 Command Runbook

This runbook assumes two Linux hosts and one local controller. Values from `config/env.example` must be set before use.

```bash
export WORKER_HOST='<worker-control-host>'
export CLIENT_HOST='<client-control-host>'
export SSH_USER='ubuntu'
export SERVER_PRIVATE_IP='<worker-private-ip>'
export PHASE6_ROOT='/home/ubuntu/curvine-bench/phase6-1'
export SERVER_DATA_DIR='/mnt/data/curvine-bench/data'
export SERVER_META_DIR='/mnt/data/curvine-bench/meta'
export NET_INTERFACE='ens5'
```

## 1. Build and record identities

```bash
cargo build --release -p curvine-server --features compio-net
cargo build --release -p curvine-fuse

git rev-parse HEAD
sha256sum target/release/curvine-server target/release/curvine-fuse
strings target/release/curvine-server | grep -q compio_read_pool_profile && exit 1 || true
```

## 2. Render sanitized configs

```bash
python3 curvine/io_uring/phase_6_1/config/render_configs.py \
  --server-private-ip "$SERVER_PRIVATE_IP" \
  --bench-root "$PHASE6_ROOT" \
  --data-dir "$SERVER_DATA_DIR" \
  --meta-dir "$SERVER_META_DIR" \
  --net-interface "$NET_INTERFACE" \
  --output ./phase6-1-rendered-conf
```

Expected files:

```text
server-compio-buffered-2core-wt8.toml
server-compio-splice-2core-wt8.toml
server-tokio-buffered-2core-wt8.toml
server-tokio-sendfile-2core-wt8.toml
client-16k.toml
client-256k.toml
```

## 3. Prepare hosts and deploy

On each host, copy the scripts first, then run:

```bash
sudo ./scripts/setup_host.sh server   # Worker/Master host
sudo ./scripts/setup_host.sh client   # FUSE/FIO host
```

Deploy binaries and rendered configs:

```bash
scp target/release/curvine-server \
  "$SSH_USER@$WORKER_HOST:$PHASE6_ROOT/bin/"
scp target/release/curvine-fuse \
  "$SSH_USER@$CLIENT_HOST:$PHASE6_ROOT/bin/"
scp ./phase6-1-rendered-conf/server-*.toml \
  "$SSH_USER@$WORKER_HOST:$PHASE6_ROOT/conf/"
scp ./phase6-1-rendered-conf/client-*.toml \
  "$SSH_USER@$CLIENT_HOST:$PHASE6_ROOT/conf/"
scp curvine/io_uring/phase_6_1/scripts/* \
  "$SSH_USER@$WORKER_HOST:$PHASE6_ROOT/"
scp curvine/io_uring/phase_6_1/scripts/* \
  "$SSH_USER@$CLIENT_HOST:$PHASE6_ROOT/"
```

## 4. Disable SMT and verify topology

Run on both hosts:

```bash
sudo ./scripts/disable_smt.sh
lscpu -e=CPU,CORE,SOCKET,NODE,ONLINE,MAXMHZ,MINMHZ
```

The measured topology requires four online physical CPUs and eight offline SMT siblings:

```text
Worker:  CPUs 0,1
Master:  CPU 3
Client:  CPUs 0-3
```

## 5. Prepare storage

Do not format a mounted data volume blindly.

```bash
sudo file -s /dev/nvme1n1
sudo blkid /dev/nvme1n1
findmnt /mnt/data
df -h /mnt/data
```

Require at least 70 GiB free before generating the 60 GiB dataset. The benchmark scripts never format the volume.

## 6. Start a lane

On Worker/Master host:

```bash
$PHASE6_ROOT/restart_server_lane.sh \
  compio-buffered 2 8 "$PHASE6_ROOT/results/startup"
```

Supported lanes:

```text
compio-buffered
compio-splice
tokio-buffered
tokio-sendfile
```

On client host:

```bash
$PHASE6_ROOT/restart_client_fuse.sh \
  16k "$PHASE6_ROOT/results/startup"
```

## 7. Generate and verify the 60 GiB dataset

Generate through FUSE on the client:

```bash
$PHASE6_ROOT/generate_dataset.sh
```

Verify on the Worker and client:

```bash
$PHASE6_ROOT/verify_dataset.sh
```

Expected:

```text
files=240
file_size=268435456
total_bytes=64424509440
```

## 8. Generate FIO files

```bash
python3 curvine/io_uring/phase_6_1/fio/generate_fio.py \
  --output-dir ./phase6-1-fio \
  --block-sizes 16k 256k \
  --jobs 4 8 16
```

Deploy the generated files to the client:

```bash
scp ./phase6-1-fio/*.fio \
  "$SSH_USER@$CLIENT_HOST:$PHASE6_ROOT/assets/fio/"
```

## 9. Run one warm trial

First drop and prewarm the 6 GiB active set:

```bash
# Worker host
$PHASE6_ROOT/cache_control.sh drop "$RESULT/server/cache-drop"

# Client host
$PHASE6_ROOT/prewarm_active_set.sh "$RESULT/client/prewarm"

# Worker host
$PHASE6_ROOT/cache_control.sh verify-warm "$RESULT/server/cache-warm-before"
```

Use the controller:

```bash
python3 curvine/io_uring/phase_6_1/scripts/run_screen.py \
  compio-buffered \
  --jobs 4 8 \
  --cache warm \
  --results-root "$PHASE6_ROOT/results/manual" \
  --enforce-saturation
```

## 10. Run repeated warm comparisons

```bash
python3 curvine/io_uring/phase_6_1/scripts/run_repetitions.py \
  --rounds 3 \
  --start-round 1 \
  --jobs 4 8 \
  --cache warm \
  --results-root "$PHASE6_ROOT/results/repetitions" \
  --enforce-saturation
```

The controller reads host addresses and expected boot IDs from environment variables.

```bash
export PHASE6_WORKER_HOST="$WORKER_HOST"
export PHASE6_CLIENT_HOST="$CLIENT_HOST"
export PHASE6_WORKER_BOOT_ID="$(ssh $SSH_USER@$WORKER_HOST cat /proc/sys/kernel/random/boot_id)"
export PHASE6_CLIENT_BOOT_ID="$(ssh $SSH_USER@$CLIENT_HOST cat /proc/sys/kernel/random/boot_id)"
```

Never aggregate trials across different boot IDs.

## 11. Analyze one trial

```bash
# Client result directory
python3 scripts/analyze_client.py CLIENT_TRIAL --jobs 8 --cache warm-active-set

# Worker result directory
python3 scripts/analyze_server.py SERVER_TRIAL --worker-cpus 0,1 --master-cpus 3

# Saturation classification
python3 scripts/saturation_report.py REMOTE_TRIAL_ROOT \
  --worker-cpus 0,1 --client-cpus 0,1,2,3
```

## 12. Verify affinity

```bash
# Worker-host process files are required in PHASE6_ROOT.
python3 scripts/verify_affinity.py --role server \
  --master-cpus 3 --worker-cpus 0,1

# Client-host process selection.
python3 scripts/verify_affinity.py --role client \
  --fuse-cpus 0,1,2,3
```

## Acceptance gates

Reject a trial if any of these occurs:

- boot ID changed;
- SMT became enabled;
- any TID left its CPU mask;
- 6 GiB residency proof failed;
- FIO count/bytes do not equal Worker exact counters;
- Compio/Splice/Tokio route counters do not match the lane;
- any Compio error or eligible fallback;
- FIO error, short I/O, dropped I/O, or QD other than 1;
- `EMFILE`, restart, OOM, FD leak, or process failure;
- average network, client CPU, Worker CPU, or disk pressure violates the screening gate;
- results are mixed across boot IDs.
