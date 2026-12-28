#!/usr/bin/env python3
"""Stop only the benchmark fraud service, verify failed or queued transfers, then restart."""

from __future__ import annotations

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
import json
from pathlib import Path
import socket
import subprocess
import time
from urllib.parse import urlsplit
import uuid

import bench_lib as bl

GROUP = "fraud-detection-group"


def run_burst(tx_url, pairs, tag, concurrency):
    def send(pair):
        description = f"outage-{tag}-{pair['phase']}-{pair['pair_index']}"
        return bl.send_transfer(tx_url, pair, description, 10.0)

    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        return {a["pair_index"]: a for a in pool.map(send, pairs)}


def summarize_attempts(attempts):
    return {
        "count": len(attempts),
        "http_status_counts": dict(Counter(str(a["http_status"] or "NETWORK_ERROR") for a in attempts.values())),
        "status_counts": dict(Counter(a["accept_status"] or "NONE" for a in attempts.values())),
        "latency_ms": bl.summarize_latencies([a["accept_latency_ms"] for a in attempts.values()]),
    }


def phase_report(args, pairs, attempts):
    rec = bl.wait_and_reconcile_pairs(
        args.account_url, args.tx_url, pairs, attempts, drain_timeout_s=args.drain_timeout
    )
    expected = "COMPLETED_AND_CREDITED"
    code, status = (201, "PROCESSING") if args.mode == "kafka" else (201, "COMPLETED")
    if args.mode == "http" and pairs[0]["phase"] == "outage":
        expected, code, status = "FAILED_REFUNDED", 503, "FAILED"
    clean = (
        len(attempts) == len(pairs)
        and all(a["http_status"] == code and a["accept_status"] == status for a in attempts.values())
        and rec["outcome_counts"] == {expected: len(pairs)}
        and rec["reconciliation"]["per_account_clean"]
    )
    return {
        "acceptance": summarize_attempts(attempts),
        "outcome_counts": rec["outcome_counts"],
        "reconciliation": rec["reconciliation"],
        "drain_elapsed_s": rec["drain_elapsed_s"],
        "passed": clean,
    }


def wait_until_offline(url, timeout_s=15):
    # A 503 or a slow health check can still come from a running consumer.
    endpoint = urlsplit(url)
    deadline = time.monotonic() + timeout_s
    while True:
        try:
            with socket.create_connection((endpoint.hostname, endpoint.port), timeout=4):
                pass
        except ConnectionRefusedError:
            return
        if time.monotonic() >= deadline:
            raise RuntimeError("Fraud service is still listening, aborting outage")
        time.sleep(0.25)


def sample_lag(compose_file):
    details = bl.get_consumer_group_details(compose_file, [GROUP])
    group = details.get(GROUP, {})
    rows = group.get("partitions", [])
    if not group.get("ok") or not rows or any(
        r["topic"] != "transaction.initiated" or r["lag"] is None for r in rows
    ):
        raise RuntimeError("Could not verify fraud consumer lag")
    return details


def outage_burst(args, pairs, tag, stop, start):
    # The broker may retain a crashed consumer's assignment until its session expires.
    # Confirm the process is offline by TCP and check lag independently.
    stop()
    try:
        wait_until_offline(args.fraud_url)
        offline_at = time.monotonic()
        attempts = run_burst(args.tx_url, pairs, tag, args.concurrency)
        time.sleep(max(0, args.outage_seconds - (time.monotonic() - offline_at)))
        during = sample_lag(args.compose_file) if args.mode == "kafka" else None
        wait_until_offline(args.fraud_url, timeout_s=0)
    finally:
        restart = time.monotonic()
        start()
    return attempts, during, restart, round(restart - offline_at, 3)


def run(args, report, stop, start):
    tx = bl.preflight(args.account_url, args.tx_url, args.mode)
    if tx["fraudServiceUrl"].rstrip("/") != args.fraud_url.rstrip("/"):
        raise RuntimeError("Fraud target differs from transaction service configuration")

    def verify_fraud():
        bl.check_marker(args.fraud_url, "fraud-detection-service", args.mode, tx["benchmarkId"])

    verify_fraud()
    tag = report["run_tag"]
    phases = report["phases"]
    pairs = {}
    start_index = 0
    for phase in ("baseline", "outage", "recovery"):
        count = getattr(args, phase + "_count")
        pairs[phase] = bl.seed_disjoint_pairs(
            args.account_url, count, Decimal("10000"), Decimal("1000"), Decimal("10"),
            tag=tag, phase=phase, start_index=start_index,
        )
        start_index += count

    def online_phase(phase):
        # Include the first request, sent alone, so cold decoder startup does not race.
        batch = pairs[phase]
        attempts = run_burst(args.tx_url, batch[:1], tag, 1)
        attempts.update(run_burst(args.tx_url, batch[1:], tag, args.concurrency))
        phases[phase] = phase_report(args, batch, attempts)

    online_phase("baseline")
    if not phases["baseline"]["passed"]:
        raise RuntimeError("Baseline failed, leaving the fraud service running")
    if args.mode == "kafka":
        before = sample_lag(args.compose_file)[GROUP]
        if before["active_consumer_count"] != 1 or before["total_lag"] != 0:
            raise RuntimeError("Expected one fraud consumer with zero lag before outage")

    attempts, during, restart, offline_s = outage_burst(args, pairs["outage"], tag, stop, start)
    report["offline_seconds"] = offline_s
    phases["outage"] = {"acceptance": summarize_attempts(attempts), "lag_during_outage": during}
    healthy = bl.wait_for_health(args.fraud_url, timeout_s=180)
    report["fraud_healthy_after_restart"] = healthy
    report["fraud_restart_seconds"] = round(time.monotonic() - restart, 3)
    if not healthy:
        raise RuntimeError("Fraud service failed to restart")
    verify_fraud()

    phases["outage"].update(phase_report(args, pairs["outage"], attempts))
    report["outage_recovery_elapsed_s"] = round(time.monotonic() - restart, 3)
    if during:
        backlog = during[GROUP]["total_lag"]
        after = sample_lag(args.compose_file)
        phases["outage"]["lag_after_recovery"] = after
        report["observed_outage_fraud_lag"] = backlog
        phases["outage"]["passed"] &= (
            backlog == len(pairs["outage"]) and after[GROUP]["total_lag"] == 0
            and after[GROUP]["active_consumer_count"] == 1
        )
    online_phase("recovery")
    report["passed"] = all(p["passed"] for p in phases.values())


def main(argv=None, *, stop_fraud=None, start_fraud=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=["kafka", "http"], required=True)
    parser.add_argument("--account-url", default="http://127.0.0.1:28081")
    parser.add_argument("--tx-url", default="http://127.0.0.1:28082")
    parser.add_argument("--fraud-url", default="http://127.0.0.1:28084")
    parser.add_argument("--compose-file", default=str(Path(__file__).resolve().parents[1] / "docker-compose.bench.yml"))
    parser.add_argument("--stop-cmd", required=stop_fraud is None, help="Stop the isolated fraud service")
    parser.add_argument("--start-cmd", required=start_fraud is None, help="Restart the isolated fraud service")
    parser.add_argument("--baseline-count", type=int, default=4)
    parser.add_argument("--outage-count", type=int, default=8)
    parser.add_argument("--outage-seconds", type=float, default=0.0, help="Minimum time to remain offline")
    parser.add_argument("--recovery-count", type=int, default=4)
    parser.add_argument("--concurrency", type=int, default=4)
    parser.add_argument("--drain-timeout", type=float, default=60.0)
    parser.add_argument("--out", required=True)
    args = parser.parse_args(argv)
    if min(args.baseline_count, args.outage_count, args.recovery_count, args.concurrency, args.drain_timeout) <= 0:
        parser.error("Counts, concurrency and drain timeout must be positive")
    if args.outage_seconds < 0:
        parser.error("Outage duration cannot be negative")

    report = {
        "run_tag": f"{args.mode}-{uuid.uuid4().hex[:6]}",
        "mode": args.mode,
        "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "passed": False,
        "phases": {},
    }
    try:
        run(
            args, report,
            stop_fraud or (lambda: subprocess.run(args.stop_cmd, shell=True, check=True)),
            start_fraud or (lambda: subprocess.run(args.start_cmd, shell=True, check=True)),
        )
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
        report["error"] = str(exc)

    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps({
        **report,
        "phases": {k: v.get("outcome_counts") for k, v in report["phases"].items()},
        "out": args.out,
    }, indent=2))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
