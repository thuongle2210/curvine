#!/usr/bin/env python3
"""Render sanitized Phase 6.1 Curvine server and client TOML configs."""

import argparse
import json
import re
from pathlib import Path

LANES = (
    "compio-buffered",
    "compio-splice",
    "tokio-buffered",
    "tokio-sendfile",
)
TEMPLATE_DIR = Path(__file__).resolve().parent
PLACEHOLDER = re.compile(r"{{([A-Z][A-Z0-9_]*)}}")


def cpu_list(cores: int) -> list[int]:
    if cores < 1:
        raise ValueError("worker cores must be positive")
    # The reference benchmark uses 0..N-1 distinct physical cores with SMT off.
    return list(range(cores))


def render(template: Path, values: dict[str, str]) -> str:
    text = template.read_text()

    def replace(match: re.Match[str]) -> str:
        name = match.group(1)
        if name not in values:
            raise KeyError(f"missing template value {name} for {template.name}")
        return values[name]

    rendered = PLACEHOLDER.sub(replace, text)
    remaining = sorted(set(PLACEHOLDER.findall(rendered)))
    if remaining:
        raise ValueError(f"unresolved placeholders in {template.name}: {remaining}")
    return rendered


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--server-private-ip", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--bench-root", default="/home/ubuntu/curvine-bench/phase6-1")
    parser.add_argument("--data-dir", default="/mnt/data/curvine-bench/data")
    parser.add_argument("--meta-dir", default="/mnt/data/curvine-bench/meta")
    parser.add_argument("--net-interface", default="ens5")
    parser.add_argument("--fuse-mount", default="/curvine-fuse")
    parser.add_argument("--worker-cores", type=int, nargs="+", default=[2])
    parser.add_argument("--worker-threads", type=int, nargs="+", default=[8])
    parser.add_argument("--read-chunk-sizes", nargs="+", default=["16KB", "256KB"])
    args = parser.parse_args()

    args.output.mkdir(parents=True, exist_ok=True)
    base = {
        "SERVER_PRIVATE_IP": args.server_private_ip,
        "BENCH_ROOT": args.bench_root,
        "DATA_DIR": args.data_dir,
        "META_DIR": args.meta_dir,
        "NET_INTERFACE": args.net_interface,
        "FUSE_MOUNT": args.fuse_mount,
    }
    generated = []

    for lane in LANES:
        template = TEMPLATE_DIR / f"server-{lane}.template.toml"
        for cores in args.worker_cores:
            cpus = cpu_list(cores)
            for threads in args.worker_threads:
                values = {
                    **base,
                    "WORKER_CORES": str(cores),
                    "WORKER_THREADS": str(threads),
                    "COMPIO_CPUS": json.dumps(cpus),
                }
                path = args.output / f"server-{lane}-{cores}core-wt{threads}.toml"
                path.write_text(render(template, values))
                generated.append(path.name)

    for chunk in args.read_chunk_sizes:
        label = chunk.lower().replace("kb", "k")
        path = args.output / f"client-{label}.toml"
        path.write_text(
            render(TEMPLATE_DIR / "client.template.toml", {**base, "READ_CHUNK_SIZE": chunk})
        )
        generated.append(path.name)

    print("\n".join(sorted(generated)))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
