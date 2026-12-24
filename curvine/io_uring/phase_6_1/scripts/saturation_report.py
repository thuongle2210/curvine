#!/usr/bin/env python3
"""Compute network/disk/CPU saturation classification for one remote trial."""

import argparse
import json
import os
import re
import subprocess


def target(value: str) -> str:
    return value if "@" in value else f"{os.environ.get('SSH_USER', 'ubuntu')}@{value}"


def ssh(args, host: str, command: str) -> str:
    ssh_command = [
        "ssh",
        "-o",
        "BatchMode=yes",
        "-o",
        "ConnectTimeout=12",
        "-o",
        "IdentitiesOnly=yes" if args.ssh_identity else "IdentitiesOnly=no",
    ]
    if args.ssh_identity:
        ssh_command.extend(["-i", args.ssh_identity])
    return subprocess.check_output(ssh_command + [host, command], text=True)


def link_bytes(text: str) -> tuple[int, int]:
    rx = int(re.search(r"RX:\s+bytes.*?\n\s*([0-9]+)", text, re.S).group(1))
    tx = int(re.search(r"TX:\s+bytes.*?\n\s*([0-9]+)", text, re.S).group(1))
    return rx, tx


def iostat_stats(text: str, runtime: int, device: str) -> dict:
    rows = []
    for line in text.splitlines():
        fields = line.split()
        if len(fields) >= 23 and fields[0] == device:
            rows.append(
                {
                    "read_iops": float(fields[1]),
                    "read_mib_s": float(fields[2]) / 1024,
                    "read_await_ms": float(fields[5]),
                    "queue": float(fields[21]),
                    "util_pct": float(fields[22]),
                }
            )
    # First row is since-boot cumulative; retain measured one-second intervals.
    rows = rows[1 : 1 + runtime]
    if len(rows) < runtime:
        raise ValueError(f"expected {runtime} iostat samples, got {len(rows)}")
    result = {}
    for key in ("read_iops", "read_mib_s", "read_await_ms", "queue", "util_pct"):
        values = sorted(row[key] for row in rows)
        result[key] = {
            "mean": sum(values) / len(values),
            "p95": values[min(len(values) - 1, int(0.95 * len(values)))],
            "max": max(values),
            "samples": len(values),
        }
    result["seconds_util_ge_80"] = sum(row["util_pct"] >= 80 for row in rows)
    result["seconds_util_ge_90"] = sum(row["util_pct"] >= 90 for row in rows)
    return result


def mpstat_busy(text: str, cpus: set[int], runtime: int) -> dict:
    groups = {}
    for line in text.splitlines():
        fields = line.split()
        if len(fields) < 12:
            continue
        try:
            cpu = int(fields[1])
            user = float(fields[2])
            system = float(fields[5])
            soft = float(fields[7])
            steal = float(fields[8])
            idle = float(fields[11])
        except ValueError:
            continue
        if cpu in cpus:
            groups.setdefault(fields[0], {})[cpu] = {
                "busy": 100 - idle,
                "user": user,
                "system": system,
                "soft": soft,
                "steal": steal,
            }
    samples = [value for value in groups.values() if len(value) == len(cpus)][-runtime:]
    if len(samples) < runtime:
        raise ValueError(f"expected {runtime} mpstat samples, got {len(samples)}")
    result = {}
    for key in ("busy", "user", "system", "soft", "steal"):
        values = sorted(
            sum(sample[cpu][key] for cpu in cpus) / len(cpus) for sample in samples
        )
        result[key] = {
            "mean": sum(values) / len(values),
            "p95": values[min(len(values) - 1, int(0.95 * len(values)))],
            "max": max(values),
            "samples": len(values),
        }
    return result


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("trial")
    parser.add_argument("--worker-host", default=os.environ.get("PHASE6_WORKER_HOST"))
    parser.add_argument("--client-host", default=os.environ.get("PHASE6_CLIENT_HOST"))
    parser.add_argument("--ssh-identity", default=os.environ.get("SSH_IDENTITY"))
    parser.add_argument("--worker-cpus", default="0,1")
    parser.add_argument("--client-cpus", default="0,1,2,3")
    parser.add_argument("--runtime-seconds", type=int, default=60)
    parser.add_argument("--device", default=os.environ.get("PHASE6_DATA_DEVICE", "nvme1n1"))
    parser.add_argument("--iperf-gbps", type=float, default=float(os.environ.get("IPERF_GBPS", "9.529")))
    parser.add_argument("--limit-pct", type=float, default=80.0)
    args = parser.parse_args()
    if not args.worker_host or not args.client_host:
        raise SystemExit("worker/client hosts are required")
    worker_host = target(args.worker_host)
    client_host = target(args.client_host)
    trial = args.trial.rstrip("/")
    server = f"{trial}/server"
    client = f"{trial}/client"
    analysis = json.loads(ssh(args, client_host, f"cat {client}/analysis.json"))
    disk = iostat_stats(
        ssh(args, worker_host, f"cat {server}/iostat.txt"),
        args.runtime_seconds,
        args.device,
    )
    _, tx_before = link_bytes(ssh(args, worker_host, f"cat {server}/link-before.txt"))
    _, tx_after = link_bytes(ssh(args, worker_host, f"cat {server}/link-after.txt"))
    tx_bytes = tx_after - tx_before
    wire_gbps = tx_bytes * 8 / args.runtime_seconds / 1e9
    payload_gbps = analysis["fio"]["read_bytes"] * 8 / args.runtime_seconds / 1e9
    worker = mpstat_busy(
        ssh(args, worker_host, f"cat {server}/worker-mpstat.txt"),
        {int(value) for value in args.worker_cpus.split(",")},
        args.runtime_seconds,
    )
    client_cpu = mpstat_busy(
        ssh(args, client_host, f"cat {client}/mpstat.txt"),
        {int(value) for value in args.client_cpus.split(",")},
        args.runtime_seconds,
    )
    result = {
        "trial": trial,
        "fio_iops": analysis["fio"]["iops"],
        "network": {
            "payload_gbps": payload_gbps,
            "wire_gbps": wire_gbps,
            "percent_iperf_ceiling": wire_gbps / args.iperf_gbps * 100,
            "overhead_bytes": tx_bytes - analysis["fio"]["read_bytes"],
        },
        "disk": disk,
        "worker_cpu": worker,
        "client_cpu": client_cpu,
        "classification": {
            "network_safe": wire_gbps <= args.limit_pct / 100 * args.iperf_gbps,
            "client_safe": client_cpu["busy"]["mean"] <= args.limit_pct,
            "disk_safe": disk["util_pct"]["mean"] < args.limit_pct,
            "worker_safe": worker["busy"]["mean"] <= args.limit_pct,
        },
    }
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
