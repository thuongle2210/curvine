#!/usr/bin/env python3
"""Aggregate Phase 6.1 completed.json files into mean/CV/paired tables."""

import argparse
import json
import math
import statistics
from pathlib import Path


def discover(root: Path) -> list[dict]:
    rows = {}
    for path in sorted(root.rglob("completed.json")):
        row = json.loads(path.read_text())
        row["completed_path"] = str(path)
        run_id = row["run_id"]
        if run_id in rows and rows[run_id] != row:
            previous = dict(rows[run_id])
            current = dict(row)
            previous.pop("completed_path", None)
            current.pop("completed_path", None)
            if previous != current:
                raise ValueError(f"conflicting completed.json values for run_id={run_id}")
        rows[run_id] = row
    return list(rows.values())


def percentile(values: list[float], percentile: float) -> float:
    ordered = sorted(values)
    if not ordered:
        return math.nan
    position = min(len(ordered) - 1, int(percentile / 100 * len(ordered)))
    return ordered[position]


def stats(values: list[float]) -> dict:
    mean = sum(values) / len(values)
    return {
        "count": len(values),
        "mean": mean,
        "median": statistics.median(values),
        "min": min(values),
        "max": max(values),
        "stdev": statistics.stdev(values) if len(values) > 1 else 0,
        "cv_pct": (statistics.stdev(values) / mean * 100) if len(values) > 1 and mean else 0,
        "p95": percentile(values, 95),
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("results_root", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--minimum-repetitions", type=int, default=3)
    args = parser.parse_args()
    rows = discover(args.results_root)
    grouped = {}
    for row in rows:
        if not row.get("valid"):
            continue
        key = (row["jobs"], row["cache"], row["lane"], row["block_size"])
        grouped.setdefault(key, []).append(row)

    groups = []
    for key, values in sorted(grouped.items()):
        by_round = sorted(values, key=lambda row: row["round"])
        iops = [row["iops"] for row in by_round]
        cpu = [row["worker_cpu_seconds"] for row in by_round]
        cpu_per_io_us = [
            row["worker_cpu_seconds"] * 1_000_000 / row["read_ios"] for row in by_round
        ]
        groups.append(
            {
                "jobs": key[0],
                "cache": key[1],
                "lane": key[2],
                "block_size": key[3],
                "valid_trials": len(values),
                "rounds": [row["round"] for row in by_round],
                "iops": stats(iops),
                "worker_cpu_seconds": stats(cpu),
                "worker_cpu_us_per_io": stats(cpu_per_io_us),
                "mean_ns": stats([row["mean_ns"] for row in by_round]),
                "p99_ns": stats([row["p99_ns"] for row in by_round]),
                "max_worker_steal_pct": max(row["worker_steal_pct"] for row in by_round),
                "max_client_steal_pct": max(row["client_steal_pct"] for row in by_round),
                "enough_repetitions": len(values) >= args.minimum_repetitions,
            }
        )
    by_key = {
        (group["jobs"], group["cache"], group["lane"], group["block_size"]): group
        for group in groups
    }
    paired = []
    for group in groups:
        control_key = (group["jobs"], group["cache"], "compio-buffered", group["block_size"])
        control = by_key.get(control_key)
        if not control or group["lane"] == "compio-buffered":
            continue
        paired.append(
            {
                "jobs": group["jobs"],
                "cache": group["cache"],
                "block_size": group["block_size"],
                "candidate": group["lane"],
                "control": "compio-buffered",
                "iops_pct": (group["iops"]["mean"] / control["iops"]["mean"] - 1) * 100,
                "cpu_per_io_pct": (
                    group["worker_cpu_us_per_io"]["mean"]
                    / control["worker_cpu_us_per_io"]["mean"]
                    - 1
                )
                * 100,
                "candidate_cv_pct": group["iops"]["cv_pct"],
                "control_cv_pct": control["iops"]["cv_pct"],
            }
        )
    result = {
        "result_root": str(args.results_root),
        "completed_files": len(rows),
        "groups": groups,
        "paired_vs_compio_buffered": paired,
    }
    payload = json.dumps(result, indent=2, sort_keys=True) + "\n"
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(payload)
    print(payload, end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
