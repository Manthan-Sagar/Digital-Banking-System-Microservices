#!/usr/bin/env python3
"""Compare one and three isolated fraud consumers with equal workloads and partitions."""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
import json
import os
from pathlib import Path
import socket
import subprocess
import time
import uuid

import bench_lib as bl

GROUP = "fraud-detection-group"


def spawn_fraud_replica(args, benchmark_id, port, log_path):
    env = {
        **os.environ,
        "SERVER_ADDRESS": "127.0.0.1",
        "SERVER_PORT": str(port),
        "BENCHMARK_META_ENABLED": "true",
        "BENCHMARK_ID": benchmark_id,
        "TRANSFER_MODE": "kafka",
        "SPRING_KAFKA_BOOTSTRAP_SERVERS": args.kafka_bootstrap,
        "SPRING_DATA_REDIS_HOST": args.redis_host,
        "SPRING_DATA_REDIS_PORT": str(args.redis_port),
        "ACCOUNT_SERVICE_URL": args.account_url,
        "MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_INCLUDE": "health,info,prometheus",
    }
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with log_path.open("w", encoding="utf-8") as log_file:
        return subprocess.Popen(
            [
                "java", "-Xmx160m", "-XX:ActiveProcessorCount=2", "-XX:+UseSerialGC",
                "-XX:TieredStopAtLevel=1", "-jar", Path(args.fraud_jar).resolve(),
                "--spring.kafka.consumer.properties[session.timeout.ms]=10000",
                "--spring.kafka.consumer.properties[heartbeat.interval.ms]=3000",
            ],
            env=env, cwd=log_path.parent, stdout=log_file, stderr=subprocess.STDOUT, text=True,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )


def stop_procs(procs):
    for p in procs:
        if p.poll() is None:
            p.terminate()
    deadline = time.monotonic() + 10.0
    for p in procs:
        try:
            p.wait(timeout=max(0.5, deadline - time.monotonic()))
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait(timeout=5)


def valid_assignment(group, replicas, partition_count):
    rows = group.get("partitions", [])
    owners = {r["consumer_id"] for r in rows}
    return (
        group.get("ok") and group.get("active_consumer_count") == replicas
        and group["total_lag"] == 0
        and len(owners) == replicas and owners.isdisjoint({"-", ""})
        and sorted(r["partition"] for r in rows) == list(range(partition_count))
        and all(r["topic"] == "transaction.initiated" and r["lag"] == 0 for r in rows)
    )


def wait_for_assignment(args, procs, timeout_s=45.0):
    deadline = time.monotonic() + timeout_s
    while True:
        if any(p.poll() is not None for p in procs):
            raise RuntimeError(f"A fraud process exited. Check {args.log_dir}")
        group = bl.get_consumer_group_details(args.compose_file, [GROUP]).get(GROUP, {})
        if valid_assignment(group, len(procs), args.partitions):
            return group
        if time.monotonic() >= deadline:
            raise RuntimeError(
                f"Expected {len(procs)} fraud consumers, {args.partitions} assigned partitions and zero lag. "
                f"Observed {group.get('partition_owners')}, lag {group.get('total_lag')}"
            )
        time.sleep(1.0)


def run_batch(args, tag, phase, count):
    pairs = bl.seed_disjoint_pairs(
        args.account_url, count, Decimal("10000"), Decimal("1000"), Decimal("10"),
        tag=tag, phase=phase,
    )

    def send(pair):
        return bl.send_transfer(args.tx_url, pair, f"{tag}-{phase}-{pair['pair_index']}", 15.0)

    start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        attempts = {a["pair_index"]: a for a in pool.map(send, pairs)}
    elapsed = time.perf_counter() - start
    rec = bl.wait_and_reconcile_pairs(
        args.account_url, args.tx_url, pairs, attempts, drain_timeout_s=args.drain_timeout
    )
    total_s = max(0.001, elapsed + rec["drain_elapsed_s"])
    accepted = [
        a["accept_latency_ms"] for a in attempts.values()
        if a["http_status"] == 201 and a["accept_status"] == "PROCESSING"
    ]
    credited = rec["outcome_counts"].get("COMPLETED_AND_CREDITED", 0)
    return {
        "pair_count": count,
        "accepted_count": len(accepted),
        "accept_latency_ms": bl.summarize_latencies(accepted),
        "burst_elapsed_s": round(elapsed, 3),
        "drain_elapsed_s": rec["drain_elapsed_s"],
        "total_elapsed_s": round(total_s, 3),
        "credited_count": credited,
        "observed_credited_per_s": round(credited / total_s, 2),
        "post_burst_credit_observed_ms": rec["credit_observed_latency_ms"],
        "outcome_counts": rec["outcome_counts"],
        "reconciliation": rec["reconciliation"],
        "passed": len(accepted) == credited == count and rec["reconciliation"]["per_account_clean"],
    }


def run_trial(args, benchmark_id, ports, results):
    replicas = len(ports)
    name = f"{replicas}_consumers"
    tag = f"scale-{replicas}c-{uuid.uuid4().hex[:6]}"
    procs = []
    try:
        for port in ports:
            logfile = Path(args.log_dir) / f"{tag}-fraud-{port}.log"
            procs.append(spawn_fraud_replica(args, benchmark_id, port, logfile))

        for port, process in zip(ports, procs):
            url = f"http://127.0.0.1:{port}"
            deadline = time.monotonic() + 180
            while process.poll() is None and time.monotonic() < deadline:
                if bl.wait_for_health(url, timeout_s=2):
                    break
            else:
                raise RuntimeError(f"Fraud replica on port {port} failed health check. See {args.log_dir}")
            bl.check_marker(url, "fraud-detection-service", "kafka", benchmark_id)

        assignment = wait_for_assignment(args, procs)
        # One sequential request per trial, excluded from measurements.
        if not run_batch(args, tag, "warmup", 1)["passed"]:
            raise RuntimeError(f"Warmup failed with {replicas} fraud consumers")

        pids = {f"fraud-{i+1}": p.pid for i, p in enumerate(procs)}
        before = bl.sample_process_resources(pids)
        batch = run_batch(args, tag, f"{replicas}c", args.pair_count)
        after = bl.sample_process_resources(pids)
        results[name] = {
            **batch,
            "replicas": replicas,
            "ports": ports,
            "partition_assignment": assignment,
            "process_resources": bl.compute_resource_delta(before, after),
        }
        if not batch["passed"]:
            raise RuntimeError(f"Transfers failed with {replicas} fraud consumers")
        results[name]["passed"] = False
        final = wait_for_assignment(args, procs)
        if assignment["partition_owners"] != final["partition_owners"]:
            raise RuntimeError("Partition ownership changed during measurement")
        results[name]["passed"] = True
    finally:
        stop_procs(procs)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fraud-jar", required=True)
    parser.add_argument("--account-url", default="http://127.0.0.1:28081")
    parser.add_argument("--tx-url", default="http://127.0.0.1:28082")
    parser.add_argument("--kafka-bootstrap", default="127.0.0.1:39092")
    parser.add_argument("--redis-host", default="127.0.0.1")
    parser.add_argument("--redis-port", type=int, default=36379)
    parser.add_argument("--compose-file", default=str(Path(__file__).resolve().parents[1] / "docker-compose.bench.yml"))
    parser.add_argument("--ports", default="28084,28086,28087")
    parser.add_argument("--partitions", type=int, default=int(os.getenv("BENCH_KAFKA_PARTITIONS", "6")))
    parser.add_argument("--pair-count", type=int, default=60)
    parser.add_argument("--concurrency", type=int, default=12)
    parser.add_argument("--drain-timeout", type=float, default=90.0)
    parser.add_argument("--log-dir", default="benchmark/results/scaling-logs")
    parser.add_argument("--out", required=True)
    args = parser.parse_args(argv)
    ports = [int(p.strip()) for p in args.ports.split(",") if p.strip()]
    if len(ports) != 3 or len(set(ports)) != 3 or args.partitions < 3:
        parser.error("Provide three distinct fraud ports and at least three partitions")
    if min(args.concurrency, args.pair_count, args.drain_timeout) <= 0:
        parser.error("Pair count, concurrency and drain timeout must be positive")

    results = {}
    try:
        tx = bl.preflight(args.account_url, args.tx_url, "kafka")
        if args.kafka_bootstrap != tx["kafkaBootstrapServers"]:
            raise RuntimeError("Fraud replica Kafka bootstrap differs from the transaction service")
        if args.redis_host not in ("127.0.0.1", "localhost") or args.redis_port != int(os.getenv("BENCH_REDIS_PORT", "36379")):
            raise RuntimeError("Expected local benchmark Redis on BENCH_REDIS_PORT")
        for port in ports:
            with socket.socket() as probe:
                probe.bind(("127.0.0.1", port))
        for replicas in (1, 3):
            run_trial(args, tx["benchmarkId"], ports[:replicas], results)
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
        results["error"] = str(exc)

    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(results, indent=2), encoding="utf-8")
    for name, trial in results.items():
        if name == "error":
            print(f"Scaling failed: {trial}")
        else:
            print(f"{name}: credited {trial['credited_count']}/{args.pair_count}, "
                  f"observed {trial['observed_credited_per_s']}/s, passed={trial['passed']}")
    return int("error" in results)


if __name__ == "__main__":
    raise SystemExit(main())
