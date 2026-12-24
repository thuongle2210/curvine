#!/usr/bin/env python3
import argparse
import datetime as dt
import json
from pathlib import Path
import subprocess


def parse_cpu_set(text: str) -> set[int]:
    result: set[int] = set()
    for part in text.strip().split(","):
        if not part:
            continue
        if "-" in part:
            lo, hi = (int(value) for value in part.split("-", 1))
            result.update(range(lo, hi + 1))
        else:
            result.add(int(part))
    return result


def read_status(path: Path) -> dict[str, str]:
    result = {}
    for line in path.read_text().splitlines():
        if ":" in line:
            key, value = line.split(":", 1)
            result[key] = value.strip()
    return result


def current_cpu(tid: int) -> int | None:
    try:
        fields = Path(f"/proc/{tid}/stat").read_text().rsplit(")", 1)[1].split()
    except FileNotFoundError:
        return None
    return int(fields[36])


def process_id(root: Path, role: str) -> int:
    if role == "fuse":
        return int(subprocess.check_output(["pgrep", "-x", "-o", "curvine-fuse"], text=True))
    return int((root / f"{role}.pid").read_text())


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", default="/home/ubuntu/curvine-bench/phase6-1")
    parser.add_argument("--role", choices=("server", "client", "all"), default="all")
    parser.add_argument("--master-cpus", default="3")
    parser.add_argument("--worker-cpus", default="0,1")
    parser.add_argument("--fuse-cpus", default="0,1,2,3")
    parser.add_argument("--json-out")
    args = parser.parse_args()

    root = Path(args.root)
    selected = []
    if args.role in ("server", "all"):
        selected.extend(
            [
                ("master", process_id(root, "master"), args.master_cpus),
                ("worker", process_id(root, "worker"), args.worker_cpus),
            ]
        )
    if args.role in ("client", "all"):
        selected.append(("fuse", process_id(root, "fuse"), args.fuse_cpus))

    online = parse_cpu_set(Path("/sys/devices/system/cpu/online").read_text())
    roles = []
    errors = []
    for role, pid, mask in selected:
        expected = parse_cpu_set(mask)
        if not expected <= online:
            errors.append(f"{role}: expected CPUs are not all online: {sorted(expected)}")
        process = Path(f"/proc/{pid}")
        if not process.exists():
            errors.append(f"{role}: pid {pid} is not running")
            continue
        status = read_status(process / "status")
        tids = sorted(int(item.name) for item in (process / "task").iterdir() if item.name.isdigit())
        threads = []
        if len(tids) != int(status["Threads"]):
            errors.append(f"{role}: task count differs from /proc status")
        for tid in tids:
            task_status = read_status(Path(f"/proc/{pid}/task/{tid}/status"))
            allowed = parse_cpu_set(task_status["Cpus_allowed_list"])
            cpu = current_cpu(tid)
            comm = Path(f"/proc/{pid}/task/{tid}/comm").read_text().strip()
            ok = allowed == expected and (cpu in expected if cpu is not None else True)
            threads.append(
                {
                    "tid": tid,
                    "current_cpu": cpu,
                    "allowed_cpus": sorted(allowed),
                    "comm": comm,
                    "ok": ok,
                }
            )
            if not ok:
                errors.append(
                    f"{role}: tid={tid} comm={comm} current_cpu={cpu} "
                    f"allowed={sorted(allowed)} expected={sorted(expected)}"
                )
        roles.append(
            {
                "role": role,
                "pid": pid,
                "expected_cpus": sorted(expected),
                "thread_count": len(threads),
                "threads": threads,
            }
        )

    report = {
        "checked_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "smt_active": int(Path("/sys/devices/system/cpu/smt/active").read_text()),
        "online_cpus": sorted(online),
        "ok": not errors,
        "errors": errors,
        "roles": roles,
    }
    if report["smt_active"] != 0:
        errors.append("SMT is active")
        report["ok"] = False
    payload = json.dumps(report, indent=2, sort_keys=True) + "\n"
    if args.json_out:
        Path(args.json_out).write_text(payload)
    print(payload, end="")
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
