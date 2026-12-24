#!/usr/bin/env python3
import argparse
import json
import pathlib
import statistics


def prometheus(path: pathlib.Path) -> dict[str, float]:
    result = {}
    for line in path.read_text().splitlines():
        if not line or line.startswith("#"):
            continue
        fields = line.split()
        if len(fields) == 2 and "{" not in fields[0]:
            try:
                result[fields[0]] = float(fields[1])
            except ValueError:
                pass
    return result


def proc_stat(path: pathlib.Path) -> dict[int, list[int]]:
    result = {}
    for line in path.read_text().splitlines():
        fields = line.split()
        if fields and fields[0].startswith("cpu") and fields[0] != "cpu":
            result[int(fields[0][3:])] = [int(value) for value in fields[1:]]
    return result


def process_ticks(path: pathlib.Path) -> int:
    fields = path.read_text().rsplit(")", 1)[1].split()
    return int(fields[11]) + int(fields[12])


def steal_from_proc(before: pathlib.Path, after: pathlib.Path, cpus: list[int]) -> dict:
    old = proc_stat(before)
    new = proc_stat(after)
    steal = 0
    total = 0
    per_cpu = {}
    for cpu in cpus:
        delta = [b - a for a, b in zip(old[cpu][:8], new[cpu][:8])]
        per_cpu[cpu] = {
            "steal_ticks": delta[7],
            "total_ticks": sum(delta),
            "steal_pct": 100 * delta[7] / sum(delta) if sum(delta) else 0,
        }
        steal += delta[7]
        total += sum(delta)
    return {
        "steal_ticks": steal,
        "total_ticks": total,
        "steal_pct": 100 * steal / total if total else 0,
        "per_cpu": per_cpu,
    }


def mpstat_steal(path: pathlib.Path, cpus: list[int]) -> dict:
    values = []
    for line in path.read_text().splitlines():
        fields = line.split()
        if len(fields) < 12:
            continue
        try:
            cpu = int(fields[1])
        except ValueError:
            continue
        if cpu in cpus:
            try:
                values.append(float(fields[8]))
            except ValueError:
                pass
    values.sort()
    return {
        "samples": len(values),
        "mean": sum(values) / len(values) if values else 0,
        "median": statistics.median(values) if values else 0,
        "p95": values[min(len(values) - 1, int(0.95 * len(values)))] if values else 0,
        "max": max(values) if values else 0,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("trial")
    parser.add_argument("--worker-cpus", default="0,1")
    parser.add_argument("--master-cpus", default="3")
    args = parser.parse_args()
    root = pathlib.Path(args.trial)
    worker_cpus = [int(value) for value in args.worker_cpus.split(",")]
    master_cpus = [int(value) for value in args.master_cpus.split(",")]
    before = prometheus(root / "worker-metrics-before.prom")
    after = prometheus(root / "worker-metrics-after.prom")
    names = (
        "read_count",
        "read_bytes",
        "compio_read_count",
        "compio_read_bytes",
        "compio_read_error_count",
        "compio_sync_read_fallbacks",
        "compio_splice_read_count",
        "compio_splice_read_bytes",
        "compio_splice_read_fallbacks",
    )
    metric_deltas = {name: int(after.get(name, 0) - before.get(name, 0)) for name in names}
    clk_tck = int((root / "clk-tck.txt").read_text())
    result = {
        "metric_deltas": metric_deltas,
        "worker_proc_stat": steal_from_proc(
            root / "proc-stat-before.txt", root / "proc-stat-after.txt", worker_cpus
        ),
        "master_proc_stat": steal_from_proc(
            root / "proc-stat-before.txt", root / "proc-stat-after.txt", master_cpus
        ),
        "worker_mpstat_steal": mpstat_steal(root / "worker-mpstat.txt", worker_cpus),
        "master_mpstat_steal": mpstat_steal(root / "master-mpstat.txt", master_cpus),
        "worker_cpu_seconds": (
            process_ticks(root / "worker-proc-stat-after.txt")
            - process_ticks(root / "worker-proc-stat-before.txt")
        )
        / clk_tck,
        "master_cpu_seconds": (
            process_ticks(root / "master-proc-stat-after.txt")
            - process_ticks(root / "master-proc-stat-before.txt")
        )
        / clk_tck,
    }
    payload = json.dumps(result, indent=2, sort_keys=True) + "\n"
    (root / "summary.json").write_text(payload)
    print(payload, end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
