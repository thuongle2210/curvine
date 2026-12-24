#!/usr/bin/env python3
"""Run one or more Phase 6.1 4/8-reader warm or cold-to-warm trials."""

import argparse
import base64
import json
import os
import shlex
import subprocess
import sys
import time
from pathlib import Path

LANES = (
    "compio-buffered",
    "compio-splice",
    "tokio-buffered",
    "tokio-sendfile",
)


def required_env(name: str) -> str:
    value = os.environ.get(name, "")
    if not value:
        raise RuntimeError(f"required environment variable is not set: {name}")
    return value


def ssh_target(value: str) -> str:
    return value if "@" in value else f"{os.environ.get('SSH_USER', 'ubuntu')}@{value}"


def settings(args: argparse.Namespace) -> dict:
    root = args.bench_root or os.environ.get("PHASE6_ROOT", "/home/ubuntu/curvine-bench/phase6-1")
    identity = args.ssh_identity or os.environ.get("SSH_IDENTITY", "")
    ssh = [
        "ssh",
        "-o",
        "BatchMode=yes",
        "-o",
        "ConnectTimeout=12",
        "-o",
        "ServerAliveInterval=5",
        "-o",
        "ServerAliveCountMax=3",
        "-o",
        "IdentitiesOnly=yes" if identity else "IdentitiesOnly=no",
    ]
    if identity:
        ssh.extend(["-i", identity])
    return {
        "worker": ssh_target(args.worker_host or required_env("PHASE6_WORKER_HOST")),
        "client": ssh_target(args.client_host or required_env("PHASE6_CLIENT_HOST")),
        "worker_boot": args.worker_boot_id or required_env("PHASE6_WORKER_BOOT_ID"),
        "client_boot": args.client_boot_id or required_env("PHASE6_CLIENT_BOOT_ID"),
        "root": root,
        "ssh": ssh,
    }


def remote(cfg: dict, host: str, command: str, timeout: int = 120) -> str:
    completed = subprocess.run(
        cfg["ssh"] + [host, command],
        check=True,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=timeout,
    )
    return completed.stdout


def remote_json(cfg: dict, host: str, path: str) -> dict:
    return json.loads(remote(cfg, host, f"cat {shlex.quote(path)}"))


def write_remote(cfg: dict, host: str, path: str, payload: bytes) -> None:
    encoded = base64.b64encode(payload).decode()
    command = (
        f"mkdir -p $(dirname {shlex.quote(path)}); "
        f"printf %s {shlex.quote(encoded)} | base64 -d > {shlex.quote(path)}"
    )
    remote(cfg, host, command)


def wait_for_file(cfg: dict, host: str, path: str, timeout: int = 180) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        check = subprocess.run(
            cfg["ssh"] + [host, f"test -s {shlex.quote(path)}"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        if check.returncode == 0:
            return
        time.sleep(1)
    raise TimeoutError(f"timeout waiting for {host}:{path}")


def verify_environment(cfg: dict) -> None:
    worker_boot = remote(cfg, cfg["worker"], "cat /proc/sys/kernel/random/boot_id").strip()
    client_boot = remote(cfg, cfg["client"], "cat /proc/sys/kernel/random/boot_id").strip()
    worker_smt = remote(cfg, cfg["worker"], "cat /sys/devices/system/cpu/smt/active").strip()
    client_smt = remote(cfg, cfg["client"], "cat /sys/devices/system/cpu/smt/active").strip()
    if worker_boot != cfg["worker_boot"] or client_boot != cfg["client_boot"]:
        raise RuntimeError(
            f"boot ID changed: worker={worker_boot} client={client_boot}; "
            "start a new result campaign"
        )
    if worker_smt != "0" or client_smt != "0":
        raise RuntimeError(f"SMT changed: worker={worker_smt} client={client_smt}")
    remote(cfg, cfg["worker"], "! pgrep -x fio >/dev/null")
    remote(cfg, cfg["client"], "! pgrep -x fio >/dev/null")


def saturation_result(cfg: dict, args: argparse.Namespace, trial_root: str) -> dict:
    command = [
        sys.executable,
        str(Path(__file__).with_name("saturation_report.py")),
        trial_root,
        "--worker-host",
        cfg["worker"],
        "--client-host",
        cfg["client"],
        "--worker-cpus",
        args.worker_cpus,
        "--client-cpus",
        args.client_cpus,
        "--runtime-seconds",
        str(args.runtime_seconds),
        "--iperf-gbps",
        str(args.iperf_gbps),
        "--limit-pct",
        str(args.saturation_limit_pct),
    ]
    if args.ssh_identity:
        command.extend(["--ssh-identity", args.ssh_identity])
    completed = subprocess.run(
        command,
        check=True,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    result = json.loads(completed.stdout)
    payload = (json.dumps(result, indent=2, sort_keys=True) + "\n").encode()
    write_remote(cfg, cfg["worker"], f"{trial_root}/server/saturation.json", payload)
    write_remote(cfg, cfg["client"], f"{trial_root}/client/saturation.json", payload)
    if args.enforce_saturation and not all(result["classification"].values()):
        raise AssertionError(f"saturation gate failed: {result['classification']}")
    return result


def validate_result(
    cfg: dict, args: argparse.Namespace, lane: str, trial_root: str
) -> dict:
    client = remote_json(cfg, cfg["client"], f"{trial_root}/client/analysis.json")
    server = remote_json(cfg, cfg["worker"], f"{trial_root}/server/summary.json")
    metrics = server["metric_deltas"]
    reads = client["fio"]["read_ios"]
    read_bytes = client["fio"]["read_bytes"]
    if not client["valid_fio"]:
        raise AssertionError("client result is not valid")
    checks = {
        "read_count": reads == metrics["read_count"],
        "read_bytes": read_bytes == metrics["read_bytes"],
        "compio_error": metrics["compio_read_error_count"] == 0,
        "compio_sync_fallback": metrics["compio_sync_read_fallbacks"] == 0,
        "splice_fallback": metrics["compio_splice_read_fallbacks"] == 0,
    }
    if lane.startswith("compio"):
        checks["compio_count"] = reads == metrics["compio_read_count"]
        checks["compio_bytes"] = read_bytes == metrics["compio_read_bytes"]
    else:
        checks["compio_count"] = metrics["compio_read_count"] == 0
        checks["compio_bytes"] = metrics["compio_read_bytes"] == 0
    if lane == "compio-splice":
        checks["splice_count"] = reads == metrics["compio_splice_read_count"]
        checks["splice_bytes"] = read_bytes == metrics["compio_splice_read_bytes"]
    else:
        checks["splice_count"] = metrics["compio_splice_read_count"] == 0
        checks["splice_bytes"] = metrics["compio_splice_read_bytes"] == 0
    failed = [name for name, passed in checks.items() if not passed]
    if failed:
        raise AssertionError(f"trial proof failed: {failed}")
    saturation = saturation_result(cfg, args, trial_root)
    return {
        "iops": client["fio"]["iops"],
        "mean_ns": client["fio"]["mean_ns"],
        "p99_ns": client["fio"]["p99_ns"],
        "read_ios": reads,
        "read_bytes": read_bytes,
        "worker_cpu_seconds": server["worker_cpu_seconds"],
        "worker_steal_pct": server["worker_proc_stat"]["steal_pct"],
        "client_steal_pct": client["host"]["client_proc_stat"]["steal_pct"],
        "cold_0_5_iops": client.get("cold_transition_0_5s", {}).get("mean_iops"),
        "steady_5_60_iops": client.get("steady_state_5_60s", {}).get("mean_iops"),
        "checks": checks,
        "saturation": saturation,
    }


def sha256_first_line(cfg: dict, host: str, path: str) -> str:
    output = remote(cfg, host, f"sha256sum {shlex.quote(path)}")
    return output.split()[0]


def create_manifest(
    cfg: dict,
    args: argparse.Namespace,
    lane: str,
    jobs: int,
    cache: str,
    trial_root: str,
    target_epoch: int,
) -> dict:
    core_label = f"{args.worker_cores}core"
    server_config = (
        f"{cfg['root']}/conf/server-{lane}-{core_label}-wt{args.worker_threads}.toml"
    )
    client_config = f"{cfg['root']}/conf/client-{args.block_size}.toml"
    manifest = {
        "schema_version": 1,
        "run_id": f"{args.round_number}-{lane}-{args.worker_cores}core-{jobs}jobs-{cache}",
        "round": args.round_number,
        "lane": lane,
        "cache": cache,
        "cache_kind": "warm-active-set" if cache == "warm" else "cold-to-warm",
        "target_epoch": target_epoch,
        "block_size": args.block_size,
        "readers": jobs,
        "iodepth": 1,
        "runtime_seconds": args.runtime_seconds,
        "worker_cores": args.worker_cores,
        "worker_threads": args.worker_threads,
        "worker_cpu_mask": args.worker_cpus,
        "master_cpu_mask": args.master_cpus,
        "client_cpu_mask": args.client_cpus,
        "worker_boot_id": cfg["worker_boot"],
        "client_boot_id": cfg["client_boot"],
        "server_binary_sha256": sha256_first_line(cfg, cfg["worker"], f"{cfg['root']}/bin/curvine-server"),
        "fuse_binary_sha256": sha256_first_line(cfg, cfg["client"], f"{cfg['root']}/bin/curvine-fuse"),
        "server_config_sha256": sha256_first_line(cfg, cfg["worker"], server_config),
        "client_config_sha256": sha256_first_line(cfg, cfg["client"], client_config),
        "server_config": server_config,
        "client_config": client_config,
        "metrics_enabled": False,
        "compio_profile": False,
        "trial_root": trial_root,
        "valid": False,
        "rejection_reason": "trial_not_completed",
    }
    return manifest


def run_one(cfg: dict, args: argparse.Namespace, lane: str, jobs: int, cache: str) -> dict:
    trial_name = f"{lane}-{args.worker_cores}core-wt{args.worker_threads}-{args.block_size}/jobs{jobs}-{cache}"
    trial_root = f"{args.results_root}/{trial_name}"
    existing = [
        f"{trial_root}/client/analysis.json",
        f"{trial_root}/server/summary.json",
        f"{trial_root}/manifest.json",
    ]
    if args.resume:
        try:
            for host, path in zip((cfg["client"], cfg["worker"], cfg["worker"]), existing):
                remote(cfg, host, f"test -s {shlex.quote(path)}")
            summary = validate_result(cfg, args, lane, trial_root)
            return {
                "trial": trial_name,
                "lane": lane,
                "jobs": jobs,
                "cache": cache,
                "resumed": True,
                "valid": True,
                **summary,
            }
        except (subprocess.CalledProcessError, AssertionError, KeyError, json.JSONDecodeError):
            pass

    verify_environment(cfg)
    remove = (
        f"rm -rf {shlex.quote(trial_root + '/client')} "
        f"{shlex.quote(trial_root + '/server')} "
        f"{shlex.quote(trial_root + '/cache-drop')} "
        f"{shlex.quote(trial_root + '/client-prewarm')} "
        f"{shlex.quote(trial_root + '/cache-warm-before')}"
    )
    remote(cfg, cfg["worker"], remove)
    remote(cfg, cfg["client"], remove)
    cache_kind = "warm-active-set" if cache == "warm" else "cold-to-warm"
    fio_name = f"{cache_kind}-{args.block_size}-jobs{jobs}.fio"

    if cache == "warm":
        remote(
            cfg,
            cfg["worker"],
            f"{cfg['root']}/cache_control.sh drop {shlex.quote(trial_root + '/cache-drop')}",
            timeout=120,
        )
        remote(
            cfg,
            cfg["client"],
            f"{cfg['root']}/prewarm_active_set.sh {shlex.quote(trial_root + '/client-prewarm')}",
            timeout=1200,
        )
        remote(
            cfg,
            cfg["worker"],
            f"{cfg['root']}/cache_control.sh verify-warm {shlex.quote(trial_root + '/cache-warm-before')}",
            timeout=120,
        )

    target_epoch = int(time.time()) + args.start_delay_seconds
    manifest = create_manifest(cfg, args, lane, jobs, cache, trial_root, target_epoch)
    manifest_payload = (json.dumps(manifest, indent=2, sort_keys=True) + "\n").encode()
    write_remote(cfg, cfg["worker"], f"{trial_root}/manifest.json", manifest_payload)
    write_remote(cfg, cfg["client"], f"{trial_root}/manifest.json", manifest_payload)

    remote(
        cfg,
        cfg["worker"],
        f"env PHASE6_ROOT={shlex.quote(cfg['root'])} WORKER_CPUS={shlex.quote(args.worker_cpus)} "
        f"MASTER_CPU={shlex.quote(args.master_cpus)} {cfg['root']}/launch_server_monitor.sh "
        f"{target_epoch} {shlex.quote(trial_root)} {args.monitor_seconds} {cache_kind}",
        timeout=120,
    )
    remote(
        cfg,
        cfg["client"],
        f"env PHASE6_ROOT={shlex.quote(cfg['root'])} FUSE_CPUS={shlex.quote(args.client_cpus)} "
        f"{cfg['root']}/run_client_trial.sh {target_epoch} {shlex.quote(trial_root)} "
        f"{shlex.quote(cfg['root'] + '/assets/fio/' + fio_name)} {args.monitor_seconds}",
        timeout=args.runtime_seconds + 180,
    )
    wait_for_file(cfg, cfg["worker"], f"{trial_root}/server/monitor-finished.txt")

    remote(
        cfg,
        cfg["client"],
        f"{cfg['root']}/analyze_client.py {shlex.quote(trial_root + '/client')} "
        f"--jobs {jobs} --cache {cache_kind} --client-cpus {shlex.quote(args.client_cpus)} "
        f"> {shlex.quote(trial_root + '/client-analysis.txt')}",
        timeout=120,
    )
    remote(
        cfg,
        cfg["worker"],
        f"{cfg['root']}/analyze_server.py {shlex.quote(trial_root + '/server')} "
        f"--worker-cpus {shlex.quote(args.worker_cpus)} --master-cpus {shlex.quote(args.master_cpus)} "
        f"> {shlex.quote(trial_root + '/server-analysis.txt')}",
        timeout=120,
    )
    if cache == "warm":
        remote(
            cfg,
            cfg["worker"],
            f"{cfg['root']}/cache_control.sh verify-warm {shlex.quote(trial_root + '/server/cache-warm-after')}",
            timeout=120,
        )
    else:
        block_dir = os.environ.get("SERVER_BLOCK_DIR", "/mnt/data/curvine-bench/data")
        remote(
            cfg,
            cfg["worker"],
            f"find {shlex.quote(block_dir)} -type f -name 'blk_*' -print0 "
            "| sort -z | xargs -0 fincore -b -n -o PAGES,SIZE,RES,DIRTY,FILE "
            f"> {shlex.quote(trial_root + '/server/fincore-after.txt')}",
            timeout=120,
        )
        remote(
            cfg,
            cfg["worker"],
            f"awk '{{r+=$3;l+=$2}} END{{printf \"resident_bytes=%.0f\\nlogical_bytes=%.0f\\n\",r,l}}' "
            f"{shlex.quote(trial_root + '/server/fincore-after.txt')} "
            f"> {shlex.quote(trial_root + '/server/cache-after.txt')}",
            timeout=120,
        )
    verify_environment(cfg)
    summary = validate_result(cfg, args, lane, trial_root)
    completion = {
        **manifest,
        "valid": True,
        "completed_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        **summary,
    }
    payload = (json.dumps(completion, indent=2, sort_keys=True) + "\n").encode()
    write_remote(cfg, cfg["worker"], f"{trial_root}/completed.json", payload)
    write_remote(cfg, cfg["client"], f"{trial_root}/completed.json", payload)
    return {
        "trial": trial_name,
        "lane": lane,
        "jobs": jobs,
        "cache": cache,
        "resumed": False,
        "valid": True,
        **summary,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("lane", choices=LANES)
    parser.add_argument("--worker-host")
    parser.add_argument("--client-host")
    parser.add_argument("--ssh-identity")
    parser.add_argument("--worker-boot-id")
    parser.add_argument("--client-boot-id")
    parser.add_argument("--bench-root")
    parser.add_argument("--results-root", required=True)
    parser.add_argument("--round-number", type=int, default=1)
    parser.add_argument("--jobs", type=int, nargs="+", default=[4, 8])
    parser.add_argument("--cache", choices=("warm", "cold-to-warm"), nargs="+", default=["warm"])
    parser.add_argument("--block-size", default="16k")
    parser.add_argument("--worker-cores", type=int, default=2)
    parser.add_argument("--worker-threads", type=int, default=8)
    parser.add_argument("--worker-cpus", default="0,1")
    parser.add_argument("--master-cpus", default="3")
    parser.add_argument("--client-cpus", default="0,1,2,3")
    parser.add_argument("--runtime-seconds", type=int, default=60)
    parser.add_argument("--monitor-seconds", type=int, default=72)
    parser.add_argument("--start-delay-seconds", type=int, default=45)
    parser.add_argument("--iperf-gbps", type=float, default=float(os.environ.get("IPERF_GBPS", "9.529")))
    parser.add_argument("--saturation-limit-pct", type=float, default=80.0)
    parser.add_argument(
        "--enforce-saturation",
        action="store_true",
        help="fail the trial unless network/client/Worker/disk all pass the configured limit",
    )
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()
    args.resume = not args.force
    cfg = settings(args)
    verify_environment(cfg)
    for jobs in args.jobs:
        for cache in args.cache:
            result = run_one(cfg, args, args.lane, jobs, cache)
            print(json.dumps(result, sort_keys=True), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
