#!/usr/bin/env python3
"""Generate deterministic Phase 6.1 FIO random-read job files."""

import argparse
import hashlib
import json
from pathlib import Path

DEFAULT_FILE_COUNT = 24
DEFAULT_FILE_SIZE_BYTES = 268_435_456


def file_groups(active_files: int, jobs: int) -> list[list[int]]:
    if jobs < 1 or jobs > active_files:
        raise ValueError(f"jobs must be in 1..{active_files}")
    quotient, remainder = divmod(active_files, jobs)
    groups = []
    start = 0
    for job in range(jobs):
        count = quotient + (1 if job < remainder else 0)
        groups.append(list(range(start, start + count)))
        start += count
    assert start == active_files
    assert sum(len(group) for group in groups) == active_files
    assert len({item for group in groups for item in group}) == active_files
    return groups


def block_bytes(label: str) -> int:
    normalized = label.strip().lower()
    if normalized.endswith("kib"):
        return int(normalized[:-3]) * 1024
    if normalized.endswith("kb") or normalized.endswith("k"):
        suffix = 2 if normalized.endswith("kb") else 1
        return int(normalized[:-suffix]) * 1024
    if normalized.endswith("mib"):
        return int(normalized[:-3]) * 1024 * 1024
    if normalized.endswith("mb") or normalized.endswith("m"):
        suffix = 2 if normalized.endswith("mb") else 1
        return int(normalized[:-suffix]) * 1024 * 1024
    return int(normalized)


def format_size(bytes_value: int) -> str:
    if bytes_value % (1024 * 1024 * 1024) == 0:
        return f"{bytes_value // (1024 * 1024 * 1024)}g"
    if bytes_value % (1024 * 1024) == 0:
        return f"{bytes_value // (1024 * 1024)}m"
    if bytes_value % 1024 == 0:
        return f"{bytes_value // 1024}k"
    return str(bytes_value)


def generate(
    output: Path,
    block_size: str,
    jobs: int,
    cache: str,
    runtime: int,
    seed: int,
    dataset: str,
    active_files: int,
    file_size_bytes: int,
) -> dict:
    groups = file_groups(active_files, jobs)
    block_bytes(block_size)  # validate
    lines = [
        "[global]",
        "thread=1",
        "ioengine=libaio",
        "direct=1",
        "rw=randread",
        f"bs={block_size}",
        "iodepth=1",
        "time_based=1",
        f"runtime={runtime}",
        "group_reporting=1",
        "randrepeat=1",
        "norandommap=1",
        "lat_percentiles=1",
        "percentile_list=50:95:99:99.9",
        "",
    ]
    manifest_groups = []
    for job, file_ids in enumerate(groups):
        files = [f"{dataset}/randread-{file_id:03d}.bin" for file_id in file_ids]
        range_size = len(files) * file_size_bytes
        lines.extend(
            [
                f"[job{job:02d}]",
                f"filename={':'.join(files)}",
                "file_service_type=random",
                f"size={format_size(range_size)}",
                "offset=0",
                f"randseed={seed + job}",
                "",
            ]
        )
        manifest_groups.append(
            {
                "job": job,
                "seed": seed + job,
                "file_count": len(files),
                "range_size_bytes": range_size,
                "files": files,
            }
        )
    payload = "\n".join(lines)
    output.write_text(payload)
    return {
        "file": output.name,
        "sha256": hashlib.sha256(payload.encode()).hexdigest(),
        "cache": cache,
        "block_size": block_size,
        "block_bytes": block_bytes(block_size),
        "jobs": jobs,
        "runtime_seconds": runtime,
        "active_files": active_files,
        "active_set_bytes": active_files * file_size_bytes,
        "groups": manifest_groups,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--block-sizes", nargs="+", default=["16k", "256k"])
    parser.add_argument("--jobs", type=int, nargs="+", default=[4, 8, 16])
    parser.add_argument("--cache", nargs="+", default=["warm-active-set", "cold-to-warm"])
    parser.add_argument("--runtime", type=int, default=60)
    parser.add_argument("--seed", type=int, default=4242)
    parser.add_argument("--dataset", default="/curvine-fuse/phase6-1-randread")
    parser.add_argument("--active-files", type=int, default=DEFAULT_FILE_COUNT)
    parser.add_argument("--file-size-bytes", type=int, default=DEFAULT_FILE_SIZE_BYTES)
    args = parser.parse_args()

    args.output_dir.mkdir(parents=True, exist_ok=True)
    manifest = []
    for block_size in args.block_sizes:
        for jobs in args.jobs:
            for cache in args.cache:
                path = args.output_dir / f"{cache}-{block_size}-jobs{jobs}.fio"
                manifest.append(
                    generate(
                        path,
                        block_size,
                        jobs,
                        cache,
                        args.runtime,
                        args.seed,
                        args.dataset,
                        args.active_files,
                        args.file_size_bytes,
                    )
                )
    (args.output_dir / "manifest.json").write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n"
    )
    for entry in sorted(manifest, key=lambda item: item["file"]):
        print(f"{entry['sha256']}  {entry['file']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
