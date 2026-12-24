#!/usr/bin/env python3
import argparse
import json
import pathlib
import statistics


def decode_json_stream(text: str) -> list[dict]:
    decoder = json.JSONDecoder()
    result = []
    position = 0
    while position < len(text):
        while position < len(text) and text[position].isspace():
            position += 1
        if position >= len(text):
            break
        value, position = decoder.raw_decode(text, position)
        result.append(value)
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


def fio_summary(root: pathlib.Path) -> dict:
    objects = decode_json_stream((root / "fio.json").read_text())
    final = objects[-1]
    job = final["jobs"][0]
    read = job["read"]
    clat = read["clat_ns"]
    percentiles = clat.get("percentile", {})
    return {
        "snapshots": len(objects),
        "reported_group": job.get("jobname"),
        "read_ios": read["total_ios"],
        "read_bytes": read["io_bytes"],
        "iops": read["iops"],
        "bw_mib_s": read["bw_bytes"] / 1048576,
        "mean_ns": clat["mean"],
        "p50_ns": percentiles.get("50.000000", 0),
        "p95_ns": percentiles.get("95.000000", 0),
        "p99_ns": percentiles.get("99.000000", 0),
        "p999_ns": percentiles.get("99.900000", 0),
        "iodepth_1_pct": job.get("iodepth_level", {}).get("1", 0),
        "errors": job.get("error", 0),
    }


def split_iops(root: pathlib.Path, jobs: int) -> tuple[dict, dict, list[float]]:
    series = []
    for path in sorted(root.glob("fio-iops_iops.*.log")):
        values = []
        for line in path.read_text().splitlines():
            fields = line.split(",")
            if len(fields) >= 2:
                values.append(float(fields[1]))
        series.append(values)
    if len(series) != jobs or any(len(values) != 60 for values in series):
        raise ValueError(
            f"expected {jobs} IOPS logs with 60 one-second samples; got {len(series)} logs"
        )
    aggregate = [sum(series[job][second] for job in range(jobs)) for second in range(60)]

    def window(values: list[float]) -> dict:
        return {
            "seconds": len(values),
            "mean_iops": sum(values) / len(values),
            "median_iops": statistics.median(values),
            "min_iops": min(values),
            "max_iops": max(values),
        }

    return window(aggregate[:5]), window(aggregate[5:]), aggregate


def host_summary(root: pathlib.Path, cpus: list[int]) -> dict:
    before = proc_stat(root / "proc-stat-before.txt")
    after = proc_stat(root / "proc-stat-after.txt")
    steal_ticks = 0
    total_ticks = 0
    per_cpu = {}
    for cpu in cpus:
        delta = [b - a for a, b in zip(before[cpu][:8], after[cpu][:8])]
        steal_ticks += delta[7]
        total_ticks += sum(delta)
        per_cpu[cpu] = {
            "steal_ticks": delta[7],
            "total_ticks": sum(delta),
            "steal_pct": 100 * delta[7] / sum(delta) if sum(delta) else 0,
        }

    steal_values = []
    for line in (root / "mpstat.txt").read_text().splitlines():
        fields = line.split()
        if len(fields) < 12:
            continue
        try:
            cpu = int(fields[1])
        except ValueError:
            continue
        if cpu in cpus:
            try:
                steal_values.append(float(fields[8]))
            except ValueError:
                pass
    steal_values.sort()
    p95 = (
        steal_values[min(len(steal_values) - 1, int(0.95 * len(steal_values)))]
        if steal_values
        else 0
    )
    hz = int((root / "clk-tck.txt").read_text())
    return {
        "client_proc_stat": {
            "steal_ticks": steal_ticks,
            "total_ticks": total_ticks,
            "steal_pct": 100 * steal_ticks / total_ticks if total_ticks else 0,
            "per_cpu": per_cpu,
        },
        "client_mpstat_steal": {
            "samples": len(steal_values),
            "mean": sum(steal_values) / len(steal_values) if steal_values else 0,
            "median": statistics.median(steal_values) if steal_values else 0,
            "p95": p95,
            "max": max(steal_values) if steal_values else 0,
        },
        "fuse_cpu_seconds": (
            process_ticks(root / "fuse-proc-stat-after.txt")
            - process_ticks(root / "fuse-proc-stat-before.txt")
        )
        / hz,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("trial")
    parser.add_argument("--cache", choices=("warm-active-set", "cold-to-warm"), required=True)
    parser.add_argument("--jobs", type=int, required=True)
    parser.add_argument("--client-cpus", default="0,1,2,3")
    args = parser.parse_args()
    root = pathlib.Path(args.trial)
    cpus = [int(value) for value in args.client_cpus.split(",")]
    result = {
        "jobs": args.jobs,
        "cache": args.cache,
        "fio": fio_summary(root),
        "host": host_summary(root, cpus),
    }
    if args.cache == "cold-to-warm":
        cold, steady, aggregate = split_iops(root, args.jobs)
        result["cold_transition_0_5s"] = cold
        result["steady_state_5_60s"] = steady
        result["per_second_iops"] = aggregate
    result["valid_fio"] = (
        int((root / "fio.rc").read_text()) == 0
        and result["fio"]["errors"] == 0
        and result["fio"]["iodepth_1_pct"] == 100.0
        and len(list(root.glob("fio-iops_iops.*.log"))) == args.jobs
    )
    payload = json.dumps(result, indent=2, sort_keys=True) + "\n"
    (root / "analysis.json").write_text(payload)
    print(payload, end="")
    return 0 if result["valid_fio"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
