#!/usr/bin/env python3
"""Seed disjoint accounts, run a k6 scenario (local binary or grafana/k6 Docker), and reconcile."""

from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import sys
import uuid
from decimal import Decimal
from pathlib import Path

import bench_lib as bl


def main() -> int:
    parser = argparse.ArgumentParser(description="Run k6 normal/heavy/spike benchmark + reconciliation.")
    parser.add_argument("--profile", choices=["normal", "heavy", "spike"], default="normal")
    parser.add_argument("--mode", choices=["kafka", "http"], required=True)
    parser.add_argument("--account-url", default="http://127.0.0.1:28081")
    parser.add_argument("--tx-url", default="http://127.0.0.1:28082")
    parser.add_argument("--k6-bin", help="Path to a local k6 binary")
    parser.add_argument("--compose-file", default="benchmark/docker-compose.bench.yml")
    parser.add_argument("--pairs", type=int, default=0, help="Override manifest pair count (0 = profile suggestedPairs).")
    parser.add_argument("--amount", default="10.00")
    parser.add_argument("--sender-deposit", default="10000.00")
    parser.add_argument("--receiver-deposit", default="1000.00")
    parser.add_argument("--drain-timeout", type=float, default=90.0)
    parser.add_argument("--check-kafka", action="store_true")
    parser.add_argument("--out-dir", default="benchmark/results")
    args = parser.parse_args()
    if args.check_kafka and args.mode != "kafka":
        parser.error("--check-kafka only applies to Kafka runs")
    marker = bl.preflight(args.account_url, args.tx_url, args.mode)

    bench_dir = Path(__file__).resolve().parent.parent
    profile_data = json.loads((bench_dir / "k6" / "profiles" / f"{args.profile}.json").read_text(encoding="utf-8"))
    pair_count = args.pairs if args.pairs > 0 else int(profile_data["suggestedPairs"])

    out_dir = Path(args.out_dir).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    tag = f"{args.mode}-{args.profile}-{uuid.uuid4().hex[:6]}"
    manifest_path = out_dir / f"{tag}-manifest.json"
    summary_path = out_dir / f"{tag}-k6-summary.json"
    report_path = out_dir / f"{tag}-report.json"

    pairs = bl.seed_disjoint_pairs(
        account_url=args.account_url,
        count=pair_count,
        sender_deposit=Decimal(str(args.sender_deposit)),
        receiver_deposit=Decimal(str(args.receiver_deposit)),
        amount=Decimal(str(args.amount)),
        tag=tag,
        phase=args.profile,
    )
    bl.save_manifest(manifest_path, pairs, {"tag": tag, "profile": args.profile, "mode": args.mode,
                                            "benchmarkId": marker["benchmarkId"]})

    k6_bin = args.k6_bin or shutil.which("k6")
    if k6_bin:
        cmd = [
            k6_bin, "run",
            "-e", f"PROFILE={args.profile}",
            "-e", f"MODE={args.mode}",
            "-e", f"TARGET_URL={args.tx_url}",
            "-e", f"MANIFEST_PATH={manifest_path.as_posix()}",
            "-e", f"SUMMARY_OUT={summary_path.as_posix()}",
            str(bench_dir / "k6" / "transfer-benchmark.js"),
        ]
    else:
        # Native Linux can reach the loopback-only services via host networking.
        # Docker Desktop supplies its own host.docker.internal proxy.
        linux = sys.platform.startswith("linux")
        docker_target = args.tx_url if linux else args.tx_url.replace("127.0.0.1", "host.docker.internal").replace("localhost", "host.docker.internal")
        cmd = [
            "docker", "run", "--rm",
            *(["--network=host"] if linux else []),
            "-v", f"{bench_dir / 'k6'}:/scripts:ro",
            "-v", f"{out_dir}:/out",
            "-e", f"PROFILE={args.profile}",
            "-e", f"MODE={args.mode}",
            "-e", f"TARGET_URL={docker_target}",
            "-e", f"MANIFEST_PATH=/out/{manifest_path.name}",
            "-e", f"SUMMARY_OUT=/out/{summary_path.name}",
            "grafana/k6:0.54.0",
            "run", "/scripts/transfer-benchmark.js",
        ]

    print("Running:", " ".join(cmd))
    k6_res = subprocess.run(cmd, check=False)
    if not summary_path.is_file():
        raise RuntimeError(f"k6 failed to write {summary_path} (exit {k6_res.returncode})")

    reconcile_cmd = [
        sys.executable,
        str(bench_dir / "scripts" / "bench_runner.py"),
        "reconcile",
        "--manifest", str(manifest_path),
        "--mode", args.mode,
        "--account-url", args.account_url,
        "--tx-url", args.tx_url,
        "--compose-file", args.compose_file,
        "--drain-timeout", str(args.drain_timeout),
        "--out", str(report_path),
    ]
    reconcile_cmd.extend(["--k6-summary", str(summary_path)])
    if args.check_kafka:
        reconcile_cmd.append("--check-kafka")
    rec_res = subprocess.run(reconcile_cmd, check=False)

    return k6_res.returncode or rec_res.returncode


if __name__ == "__main__":
    raise SystemExit(main())
