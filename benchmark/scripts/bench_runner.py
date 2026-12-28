#!/usr/bin/env python3
"""Benchmark CLI: seed disjoint pairs, run smoke workload, reconcile k6 runs, and compare Kafka vs HTTP."""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import time
import uuid
from decimal import Decimal
from pathlib import Path
from typing import Any

import bench_lib as bl


def parse_number_map(raw: str | None) -> dict[str, int]:
    if not raw:
        return {}
    out: dict[str, int] = {}
    for part in raw.split(","):
        if "=" in part:
            k, v = part.split("=", 1)
            out[k.strip()] = int(v.strip())
    return out


def check_completed_events(report, compose_file):
    """Match transaction IDs in the final audit against the Kafka topic."""
    ids = {row["tx_id"] for row in report["pairs"] if row["tx_id"]}
    events = bl.read_kafka_completed_event_counts(compose_file, ids)
    audit = report["reconciliation"]
    duplicates = audit["duplicate_completed_events"]
    missing = audit["missing_completed_events"]
    for row in report["pairs"]:
        tx_id = row["tx_id"]
        count = events["counts"].get(tx_id, 0)
        row["completed_event_count"] = count
        if count > 1 or (count and row["tx_status"] != "COMPLETED"):
            duplicates.append({"pair_index": row["pair_index"], "tx_id": tx_id, "event_count": count})
        elif row["tx_status"] == "COMPLETED" and not count:
            missing.append(tx_id)
    audit["duplicate_completed_event_count"] = len(duplicates)
    audit["missing_completed_event_count"] = len(missing)
    if duplicates or missing or events["parse_errors"]:
        audit["per_account_clean"] = False
    return events


def outcomes_match(report, started):
    if not report["reconciliation"]["per_account_clean"] or started <= 0:
        return False
    for row in report["pairs"]:
        if row["pair_index"] >= started:
            expected = "UNUSED_MANIFEST_PAIR"
        elif row["expect_otp"]:
            expected = "PENDING_VERIFICATION_OTP"
        else:
            expected = "COMPLETED_AND_CREDITED"
        if row["classification"] != expected:
            return False
    return True


def valid_load(summary, metadata, pairs, mode):
    started = summary["iterations_started"]
    outcomes = summary["outcomes"]
    accepted = sum(outcomes[key] for key in (
        "accepted_processing", "accepted_completed", "accepted_pending_verification"))
    return (summary["mode"] == mode and summary["tag"] == metadata["tag"]
            and summary["profile"] == metadata.get("profile", summary["profile"])
            and summary["manifest_pairs"] == len(pairs)
            and 0 < started == accepted == summary["iterations_finished"] <= len(pairs)
            and not summary["dropped_iterations"] and not summary["manifest_exhausted"])


def cmd_seed(args: argparse.Namespace) -> int:
    marker = bl.preflight(args.account_url, args.tx_url, args.mode)
    tag = args.tag or uuid.uuid4().hex[:8]
    pairs = bl.seed_disjoint_pairs(
        account_url=args.account_url,
        count=args.count,
        sender_deposit=Decimal(str(args.sender_deposit)),
        receiver_deposit=Decimal(str(args.receiver_deposit)),
        amount=Decimal(str(args.amount)),
        tag=tag,
        phase=args.phase,
        concurrency=args.concurrency,
    )
    if args.otp_count > 0:
        otp_pairs = bl.seed_disjoint_pairs(
            account_url=args.account_url,
            count=args.otp_count,
            sender_deposit=Decimal("1000.00"),
            receiver_deposit=Decimal("1000.00"),
            amount=Decimal("950.00"),
            tag=f"{tag}-otp",
            phase="otp",
            expect_otp=True,
            concurrency=args.concurrency,
            start_index=len(pairs),
        )
        pairs.extend(otp_pairs)

    metadata = {
        "tag": tag,
        "mode": args.mode,
        "benchmarkId": marker["benchmarkId"],
        "created_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "account_url": args.account_url,
        "normal_pair_count": args.count,
        "otp_pair_count": args.otp_count,
        "amount": str(bl.dec(args.amount)),
        "sender_deposit": str(bl.dec(args.sender_deposit)),
        "receiver_deposit": str(bl.dec(args.receiver_deposit)),
    }
    bl.save_manifest(args.out, pairs, metadata)
    print(f"Seeded {len(pairs)} disjoint pairs ({args.count} normal, {args.otp_count} OTP) -> {args.out}")
    return 0


def cmd_smoke(args: argparse.Namespace) -> int:
    bl.preflight(args.account_url, args.tx_url, args.mode)
    tag = args.tag or f"{args.mode}-{uuid.uuid4().hex[:6]}"
    pids = parse_number_map(args.pids)
    prom_ports = parse_number_map(args.prom_ports)

    pairs = bl.seed_disjoint_pairs(
        account_url=args.account_url,
        count=args.count,
        sender_deposit=Decimal(str(args.sender_deposit)),
        receiver_deposit=Decimal(str(args.receiver_deposit)),
        amount=Decimal(str(args.amount)),
        tag=tag,
        phase="normal",
        concurrency=min(8, max(1, args.concurrency)),
    )
    if args.otp_count > 0:
        pairs.extend(
            bl.seed_disjoint_pairs(
                account_url=args.account_url,
                count=args.otp_count,
                sender_deposit=Decimal("1000.00"),
                receiver_deposit=Decimal("1000.00"),
                amount=Decimal("950.00"),
                tag=f"{tag}-otp",
                phase="otp",
                expect_otp=True,
                concurrency=min(8, max(1, args.concurrency)),
                start_index=len(pairs),
            )
        )

    lag_before = (
        bl.get_consumer_group_details(args.compose_file)
        if args.check_kafka
        else None
    )
    res_before = bl.sample_process_resources(pids)

    # Bounded concurrent burst against direct transaction-service endpoint
    start_burst = time.perf_counter()
    attempts: dict[int, dict[str, Any]] = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, args.concurrency)) as pool:
        futs = [
            pool.submit(
                bl.send_transfer,
                args.tx_url,
                pair,
                f"smoke-{tag}-pair-{pair['pair_index']}",
                args.request_timeout,
            )
            for pair in pairs
        ]
        for fut in futs:
            att = fut.result()
            attempts[att["pair_index"]] = att
    burst_elapsed_s = time.perf_counter() - start_burst

    accept_latencies = [
        a["accept_latency_ms"] for a in attempts.values()
        if a["http_status"] in (200, 201) and a["tx_id"] and a["accept_status"] == (
            "PROCESSING" if args.mode == "kafka" else
            "PENDING_VERIFICATION" if a["expect_otp"] else "COMPLETED")
    ]
    accept_http_counts: dict[str, int] = {}
    accept_status_counts: dict[str, int] = {}
    for a in attempts.values():
        hk = str(a["http_status"]) if a["http_status"] is not None else "NETWORK_ERROR"
        accept_http_counts[hk] = accept_http_counts.get(hk, 0) + 1
        sk = str(a["accept_status"]) if a["accept_status"] is not None else "NONE"
        accept_status_counts[sk] = accept_status_counts.get(sk, 0) + 1

    # Wait bounded drain window and reconcile per account
    reconcile_prelim = bl.wait_and_reconcile_pairs(
        account_url=args.account_url,
        tx_url=args.tx_url,
        pairs=pairs,
        attempts_by_pair=attempts,
        drain_timeout_s=args.drain_timeout,
        poll_interval_s=args.poll_interval,
    )

    res_after = bl.sample_process_resources(pids)
    completed_event_report = check_completed_events(reconcile_prelim, args.compose_file) if args.check_kafka else None
    lag_after = (
        bl.get_consumer_group_details(args.compose_file)
        if args.check_kafka
        else None
    )
    prom_snapshot = bl.scrape_prometheus_snapshot(prom_ports) if prom_ports else None

    end_to_end_s = max(0.001, burst_elapsed_s + reconcile_prelim["drain_elapsed_s"])
    credited_count = reconcile_prelim["outcome_counts"].get("COMPLETED_AND_CREDITED", 0)

    report = {
        "run_tag": tag,
        "passed": (len(accept_latencies) == len(pairs) and outcomes_match(reconcile_prelim, len(pairs))
                   and all(s["ok"] for s in (prom_snapshot or {}).values())),
        "mode": args.mode,
        "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "config": {
            "account_url": args.account_url,
            "tx_url": args.tx_url,
            "normal_pairs": args.count,
            "otp_pairs": args.otp_count,
            "concurrency": args.concurrency,
            "amount": str(bl.dec(args.amount)),
            "drain_timeout_s": args.drain_timeout,
            "note": "Disjoint sender/receiver pairs avoid AccountService lost-update contention.",
        },
        "acceptance": {
            "attempted": len(pairs),
            "accepted": len(accept_latencies),
            "dropped_iterations": 0,
            "burst_elapsed_s": round(burst_elapsed_s, 3),
            "throughput_req_per_s": round(len(accept_latencies) / max(0.001, burst_elapsed_s), 2),
            "http_status_counts": accept_http_counts,
            "status_counts": accept_status_counts,
            "latency_ms": bl.summarize_latencies(accept_latencies),
        },
        "settlement": {
            "timing": reconcile_prelim["timing"],
            "drain_elapsed_s": reconcile_prelim["drain_elapsed_s"],
            "drain_timeout_s": reconcile_prelim["drain_timeout_s"],
            "credited_count": credited_count,
            "end_to_end_credited_per_s": round(credited_count / end_to_end_s, 2),
            "outcome_counts": reconcile_prelim["outcome_counts"],
            "tx_complete_latency_ms": reconcile_prelim["tx_complete_latency_ms"],
            "credit_observed_latency_ms": reconcile_prelim["credit_observed_latency_ms"],
        },
        "reconciliation": reconcile_prelim["reconciliation"],
        "kafka_completed_events": (
            {
                "total_topic_messages_seen": completed_event_report["total_topic_messages_seen"],
                "matched_tx_ids": completed_event_report["matched_tx_ids"],
                "parse_errors": completed_event_report["parse_errors"],
                "note": "transaction.completed event emission precedes actual account-service receiver credit.",
            }
            if completed_event_report
            else None
        ),
        "consumer_lag_before": lag_before,
        "consumer_lag_after": lag_after,
        "process_resources": bl.compute_resource_delta(res_before, res_after) if pids else None,
        "prometheus_scrape": prom_snapshot,
        "pairs": reconcile_prelim["pairs"],
    }

    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(report, indent=2), encoding="utf-8")

    print(json.dumps(
        {
            "run_tag": report["run_tag"],
            "passed": report["passed"],
            "mode": report["mode"],
            "acceptance": report["acceptance"],
            "settlement": report["settlement"],
            "reconciliation_clean": report["reconciliation"]["per_account_clean"],
            "mismatched_senders": report["reconciliation"]["mismatched_sender_count"],
            "mismatched_receivers": report["reconciliation"]["mismatched_receiver_count"],
            "duplicate_completed_events": report["reconciliation"]["duplicate_completed_event_count"],
            "unresolved_at_timeout": report["reconciliation"]["unresolved_at_timeout_count"],
            "out": str(out_path),
        },
        indent=2,
    ))
    return 0 if report["passed"] else 1


def cmd_reconcile(args: argparse.Namespace) -> int:
    metadata, pairs = bl.load_manifest(args.manifest)
    marker = bl.preflight(args.account_url, args.tx_url, args.mode)
    if metadata.get("benchmarkId") != marker["benchmarkId"] or metadata.get("mode") != args.mode:
        raise RuntimeError("Manifest targets another benchmark instance or mode")
    k6_summary = None
    if args.k6_summary:
        k6_summary = json.loads(Path(args.k6_summary).read_text(encoding="utf-8"))

    started_hint = k6_summary.get("iterations_started") if k6_summary else None
    reconcile = bl.wait_and_reconcile_pairs(
        account_url=args.account_url,
        tx_url=args.tx_url,
        pairs=pairs,
        drain_timeout_s=args.drain_timeout,
        poll_interval_s=args.poll_interval,
        expected_started_count=int(started_hint) if started_hint is not None else None,
    )

    if args.check_kafka:
        check_completed_events(reconcile, args.compose_file)

    dropped = k6_summary.get("dropped_iterations", 0) if k6_summary else None
    started = k6_summary["iterations_started"] if k6_summary else len(pairs)

    report = {
        "mode": args.mode,
        "passed": (outcomes_match(reconcile, started) and
                   (k6_summary is None or valid_load(k6_summary, metadata, pairs, args.mode))),
        "profile": k6_summary.get("profile") if k6_summary else None,
        "manifest_metadata": metadata,
        "k6_summary": (
            {
                "manifest_pairs": k6_summary.get("manifest_pairs"),
                "iterations_started": started,
                "dropped_iterations": dropped,
                "manifest_exhausted": k6_summary.get("manifest_exhausted"),
                "outcomes": k6_summary.get("outcomes"),
                "accept_latency_ms": k6_summary.get("accept_latency_ms"),
                "http_req_rate": k6_summary.get("http_req_rate"),
                "accepted_per_s": k6_summary.get("accepted_per_s"),
                "http_req_failed_rate": k6_summary.get("http_req_failed_rate"),
            }
            if k6_summary
            else None
        ),
        "reconciliation_report": reconcile,
    }

    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(f"Reconciled {len(pairs)} pairs (passed={report['passed']}, dropped={dropped}) -> {out_path}")
    return 0 if report["passed"] else 1


def cmd_compare(args: argparse.Namespace) -> int:
    kafka_rep = json.loads(Path(args.kafka).read_text(encoding="utf-8"))
    http_rep = json.loads(Path(args.http).read_text(encoding="utf-8"))

    for rep, expected_mode in ((kafka_rep, "kafka"), (http_rep, "http")):
        if rep.get("mode") != expected_mode or not rep.get("passed"):
            raise ValueError(f"Expected a passing {expected_mode} smoke report")
    if kafka_rep["config"] != http_rep["config"]:
        raise ValueError("Compare matched workloads only")

    def fmt(v: Any) -> str:
        return "n/a" if v is None else str(v)

    ka, ks, kr = kafka_rep["acceptance"], kafka_rep["settlement"], kafka_rep["reconciliation"]
    ha, hs, hr = http_rep["acceptance"], http_rep["settlement"], http_rep["reconciliation"]

    lines = [
        "| Metric | Kafka mode | HTTP mode |",
        "| :--- | ---: | ---: |",
        f"| Pairs attempted | {ka['attempted']} | {ha['attempted']} |",
        f"| Dropped iterations | {ka['dropped_iterations']} | {ha['dropped_iterations']} |",
        f"| Acceptance throughput (req/s) | {ka['throughput_req_per_s']} | {ha['throughput_req_per_s']} |",
        f"| Accept latency p50 (ms) | {fmt(ka['latency_ms']['p50'])} | {fmt(ha['latency_ms']['p50'])} |",
        f"| Accept latency p95 (ms) | {fmt(ka['latency_ms']['p95'])} | {fmt(ha['latency_ms']['p95'])} |",
        f"| Accept latency p99 (ms) | {fmt(ka['latency_ms']['p99'])} | {fmt(ha['latency_ms']['p99'])} |",
        f"| Accept HTTP statuses | `{json.dumps(ka['http_status_counts'])}` | `{json.dumps(ha['http_status_counts'])}` |",
        f"| Accept response statuses | `{json.dumps(ka['status_counts'])}` | `{json.dumps(ha['status_counts'])}` |",
        f"| Post-burst completion observation bound p50 / p95 / p99 (ms) | {fmt(ks['tx_complete_latency_ms']['p50'])} / {fmt(ks['tx_complete_latency_ms']['p95'])} / {fmt(ks['tx_complete_latency_ms']['p99'])} | {fmt(hs['tx_complete_latency_ms']['p50'])} / {fmt(hs['tx_complete_latency_ms']['p95'])} / {fmt(hs['tx_complete_latency_ms']['p99'])} |",
        f"| Post-burst credit observation bound p50 / p95 / p99 (ms) | {fmt(ks['credit_observed_latency_ms']['p50'])} / {fmt(ks['credit_observed_latency_ms']['p95'])} / {fmt(ks['credit_observed_latency_ms']['p99'])} | {fmt(hs['credit_observed_latency_ms']['p50'])} / {fmt(hs['credit_observed_latency_ms']['p95'])} / {fmt(hs['credit_observed_latency_ms']['p99'])} |",
        f"| Completed and credited | {ks['credited_count']} | {hs['credited_count']} |",
        f"| Observed credited rate including polling (tx/s) | {ks['end_to_end_credited_per_s']} | {hs['end_to_end_credited_per_s']} |",
        f"| Drain elapsed / timeout (s) | {ks['drain_elapsed_s']} / {ks['drain_timeout_s']} | {hs['drain_elapsed_s']} / {hs['drain_timeout_s']} |",
        f"| Unresolved at timeout | {kr['unresolved_at_timeout_count']} | {hr['unresolved_at_timeout_count']} |",
        f"| Per-account reconciliation clean | {kr['per_account_clean']} | {hr['per_account_clean']} |",
        f"| Mismatched senders / receivers | {kr['mismatched_sender_count']} / {kr['mismatched_receiver_count']} | {hr['mismatched_sender_count']} / {hr['mismatched_receiver_count']} |",
        f"| Duplicate `transaction.completed` events | {kr['duplicate_completed_event_count']} | n/a (HTTP mode) |",
    ]
    md = "\n".join(lines) + "\n"
    if args.out:
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(md, encoding="utf-8")
    print(md)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Banking Kafka vs HTTP benchmark harness.")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_seed = sub.add_parser("seed", help="Create disjoint sender/receiver pairs manifest.")
    p_seed.add_argument("--account-url", default="http://127.0.0.1:28081")
    p_seed.add_argument("--mode", choices=["kafka", "http"], default="kafka")
    p_seed.add_argument("--tx-url", default="http://127.0.0.1:28082")
    p_seed.add_argument("--count", type=int, default=120)
    p_seed.add_argument("--otp-count", type=int, default=0)
    p_seed.add_argument("--sender-deposit", default="10000.00")
    p_seed.add_argument("--receiver-deposit", default="1000.00")
    p_seed.add_argument("--amount", default="10.00")
    p_seed.add_argument("--phase", default="main")
    p_seed.add_argument("--tag", default=None)
    p_seed.add_argument("--concurrency", type=int, default=8)
    p_seed.add_argument("--out", required=True)
    p_seed.set_defaults(func=cmd_seed)

    p_smoke = sub.add_parser("smoke", help="Run a bounded direct smoke benchmark.")
    p_smoke.add_argument("--mode", choices=["kafka", "http"], required=True)
    p_smoke.add_argument("--account-url", default="http://127.0.0.1:28081")
    p_smoke.add_argument("--tx-url", default="http://127.0.0.1:28082")
    p_smoke.add_argument("--compose-file", default="benchmark/docker-compose.bench.yml")
    p_smoke.add_argument("--count", type=int, default=12)
    p_smoke.add_argument("--otp-count", type=int, default=2)
    p_smoke.add_argument("--sender-deposit", default="10000.00")
    p_smoke.add_argument("--receiver-deposit", default="1000.00")
    p_smoke.add_argument("--amount", default="10.00")
    p_smoke.add_argument("--concurrency", type=int, default=4)
    p_smoke.add_argument("--request-timeout", type=float, default=15.0)
    p_smoke.add_argument("--drain-timeout", type=float, default=45.0)
    p_smoke.add_argument("--poll-interval", type=float, default=0.25)
    p_smoke.add_argument("--check-kafka", action="store_true")
    p_smoke.add_argument("--pids", default=None, help="Comma-separated name=pid list for CPU/RSS sampling.")
    p_smoke.add_argument("--prom-ports", default=None, help="Comma-separated service=port list for /actuator/prometheus check.")
    p_smoke.add_argument("--tag", default=None)
    p_smoke.add_argument("--out", required=True)
    p_smoke.set_defaults(func=cmd_smoke)

    p_rec = sub.add_parser("reconcile", help="Reconcile a seeded manifest after a k6 run.")
    p_rec.add_argument("--manifest", required=True)
    p_rec.add_argument("--k6-summary", default=None)
    p_rec.add_argument("--mode", choices=["kafka", "http"], default="kafka")
    p_rec.add_argument("--account-url", default="http://127.0.0.1:28081")
    p_rec.add_argument("--tx-url", default="http://127.0.0.1:28082")
    p_rec.add_argument("--compose-file", default="benchmark/docker-compose.bench.yml")
    p_rec.add_argument("--drain-timeout", type=float, default=60.0)
    p_rec.add_argument("--poll-interval", type=float, default=0.5)
    p_rec.add_argument("--check-kafka", action="store_true")
    p_rec.add_argument("--out", required=True)
    p_rec.set_defaults(func=cmd_reconcile)

    p_cmp = sub.add_parser("compare", help="Emit Markdown side-by-side comparison table.")
    p_cmp.add_argument("--kafka", required=True)
    p_cmp.add_argument("--http", required=True)
    p_cmp.add_argument("--out", default=None)
    p_cmp.set_defaults(func=cmd_compare)

    args = parser.parse_args()
    if getattr(args, "check_kafka", False) and args.mode != "kafka":
        parser.error("--check-kafka only applies to Kafka runs")
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
