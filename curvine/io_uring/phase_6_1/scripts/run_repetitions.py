#!/usr/bin/env python3
"""Run counterbalanced, resumable Phase 6.1 warm/cold repetitions."""

import argparse
import os
import shlex
import subprocess
import sys
from pathlib import Path

LANES = (
    "compio-buffered",
    "compio-splice",
    "tokio-buffered",
    "tokio-sendfile",
)
ROUND_ORDERS = (
    LANES,
    tuple(reversed(LANES)),
    ("compio-splice", "tokio-buffered", "tokio-sendfile", "compio-buffered"),
    ("compio-buffered", "tokio-sendfile", "compio-splice", "tokio-buffered"),
)
HERE = Path(__file__).resolve().parent


def required_env(name: str) -> str:
    value = os.environ.get(name, "")
    if not value:
        raise RuntimeError(f"required environment variable is not set: {name}")
    return value


def ssh_target(value: str) -> str:
    return value if "@" in value else f"{os.environ.get('SSH_USER', 'ubuntu')}@{value}"


def command_prefix(args: argparse.Namespace, host: str) -> list[str]:
    command = [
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
        "IdentitiesOnly=yes" if args.ssh_identity else "IdentitiesOnly=no",
    ]
    if args.ssh_identity:
        command.extend(["-i", args.ssh_identity])
    command.append(host)
    return command


def remote(args: argparse.Namespace, host: str, command: str, timeout: int = 120) -> str:
    completed = subprocess.run(
        command_prefix(args, host) + [command],
        check=True,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=timeout,
    )
    return completed.stdout


def stop_client_fuse(args: argparse.Namespace) -> None:
    mount = shlex.quote(args.fuse_mount)
    remote(
        args,
        args.client_target,
        f'''set -euo pipefail
pid=$(pgrep -x -o curvine-fuse || true)
if [[ -n "$pid" ]]; then
  sudo -n kill "$pid" || true
  for _ in $(seq 1 30); do kill -0 "$pid" 2>/dev/null || break; sleep 1; done
  kill -0 "$pid" 2>/dev/null && sudo -n kill -9 "$pid" || true
fi
if findmnt -rn -M {mount} >/dev/null 2>&1; then sudo -n umount -l {mount}; fi
! pgrep -x curvine-fuse >/dev/null
! findmnt -rn -M {mount} >/dev/null 2>&1
''',
        timeout=120,
    )


def verify_campaign(args: argparse.Namespace) -> None:
    worker_boot = remote(args, args.worker_target, "cat /proc/sys/kernel/random/boot_id").strip()
    client_boot = remote(args, args.client_target, "cat /proc/sys/kernel/random/boot_id").strip()
    worker_smt = remote(args, args.worker_target, "cat /sys/devices/system/cpu/smt/active").strip()
    client_smt = remote(args, args.client_target, "cat /sys/devices/system/cpu/smt/active").strip()
    if worker_boot != args.worker_boot_id or client_boot != args.client_boot_id:
        raise RuntimeError(
            f"boot ID changed: worker={worker_boot} client={client_boot}; "
            "start a new result campaign"
        )
    if worker_smt != "0" or client_smt != "0":
        raise RuntimeError(f"SMT changed: worker={worker_smt} client={client_smt}")
    remote(args, args.worker_target, "! pgrep -x fio >/dev/null")
    remote(args, args.client_target, "! pgrep -x fio >/dev/null")


def switch_lane(args: argparse.Namespace, round_number: int, lane: str) -> None:
    verify_campaign(args)
    stop_client_fuse(args)
    startup = (
        f"{args.results_root}/round{round_number}/"
        f"{lane}-{args.worker_cores}core-wt{args.worker_threads}-{args.block_size}/startup"
    )
    remote(
        args,
        args.worker_target,
        f"env PHASE6_ROOT={shlex.quote(args.bench_root)} "
        f"WORKER_CPUS={shlex.quote(args.worker_cpus)} MASTER_CPU={shlex.quote(args.master_cpus)} "
        f"{args.bench_root}/restart_server_lane.sh {lane} {args.worker_cores} "
        f"{args.worker_threads} {shlex.quote(startup)}",
        timeout=300,
    )
    remote(
        args,
        args.client_target,
        f"env PHASE6_ROOT={shlex.quote(args.bench_root)} "
        f"FUSE_CPUS={shlex.quote(args.client_cpus)} FUSE_MOUNT={shlex.quote(args.fuse_mount)} "
        f"{args.bench_root}/restart_client_fuse.sh {args.block_size} {shlex.quote(startup)}",
        timeout=180,
    )
    verify_campaign(args)


def run_lane(args: argparse.Namespace, round_number: int, lane: str) -> None:
    command = [
        sys.executable,
        str(HERE / "run_screen.py"),
        lane,
        "--worker-host",
        args.worker_target,
        "--client-host",
        args.client_target,
        "--worker-boot-id",
        args.worker_boot_id,
        "--client-boot-id",
        args.client_boot_id,
        "--bench-root",
        args.bench_root,
        "--results-root",
        f"{args.results_root}/round{round_number}",
        "--round-number",
        str(round_number),
        "--jobs",
        *(str(value) for value in args.jobs),
        "--cache",
        *args.cache,
        "--block-size",
        args.block_size,
        "--worker-cores",
        str(args.worker_cores),
        "--worker-threads",
        str(args.worker_threads),
        "--worker-cpus",
        args.worker_cpus,
        "--master-cpus",
        args.master_cpus,
        "--client-cpus",
        args.client_cpus,
        "--iperf-gbps",
        str(args.iperf_gbps),
        "--saturation-limit-pct",
        str(args.saturation_limit_pct),
    ]
    if args.ssh_identity:
        command.extend(["--ssh-identity", args.ssh_identity])
    if args.enforce_saturation:
        command.append("--enforce-saturation")
    if args.force:
        command.append("--force")
    completed = subprocess.run(command, check=False, text=True)
    if completed.returncode != 0:
        raise RuntimeError(f"round={round_number} lane={lane} failed")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--start-round", type=int, default=1)
    parser.add_argument("--jobs", type=int, nargs="+", default=[4, 8])
    parser.add_argument("--cache", nargs="+", choices=("warm", "cold-to-warm"), default=["warm"])
    parser.add_argument("--block-size", default="16k")
    parser.add_argument("--worker-cores", type=int, default=2)
    parser.add_argument("--worker-threads", type=int, default=8)
    parser.add_argument("--worker-cpus", default="0,1")
    parser.add_argument("--master-cpus", default="3")
    parser.add_argument("--client-cpus", default="0,1,2,3")
    parser.add_argument("--fuse-mount", default=os.environ.get("FUSE_MOUNT", "/curvine-fuse"))
    parser.add_argument("--iperf-gbps", type=float, default=float(os.environ.get("IPERF_GBPS", "9.529")))
    parser.add_argument("--saturation-limit-pct", type=float, default=80.0)
    parser.add_argument("--enforce-saturation", action="store_true")
    parser.add_argument("--results-root", required=True)
    parser.add_argument("--bench-root", default="/home/ubuntu/curvine-bench/phase6-1")
    parser.add_argument("--worker-host")
    parser.add_argument("--client-host")
    parser.add_argument("--worker-boot-id")
    parser.add_argument("--client-boot-id")
    parser.add_argument("--ssh-identity")
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()

    args.worker_host = args.worker_host or required_env("PHASE6_WORKER_HOST")
    args.client_host = args.client_host or required_env("PHASE6_CLIENT_HOST")
    args.worker_boot_id = args.worker_boot_id or required_env("PHASE6_WORKER_BOOT_ID")
    args.client_boot_id = args.client_boot_id or required_env("PHASE6_CLIENT_BOOT_ID")
    args.worker_target = ssh_target(args.worker_host)
    args.client_target = ssh_target(args.client_host)
    args.ssh_identity = args.ssh_identity or os.environ.get("SSH_IDENTITY", "")

    verify_campaign(args)
    remote(args, args.worker_target, f"mkdir -p {shlex.quote(args.results_root)}")
    remote(args, args.client_target, f"mkdir -p {shlex.quote(args.results_root)}")
    for round_number in range(args.start_round, args.start_round + args.rounds):
        order = ROUND_ORDERS[(round_number - 1) % len(ROUND_ORDERS)]
        for index, lane in enumerate(order, start=1):
            print(
                f"ROUND {round_number} START lane={index}/{len(LANES)} name={lane} "
                f"jobs={args.jobs} cache={args.cache}",
                flush=True,
            )
            switch_lane(args, round_number, lane)
            run_lane(args, round_number, lane)
            verify_campaign(args)
            print(
                f"ROUND {round_number} COMPLETE lane={index}/{len(LANES)} name={lane}",
                flush=True,
            )
    print("All requested repetitions completed", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
