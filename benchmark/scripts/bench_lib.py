#!/usr/bin/env python3
"""Shared helpers for isolated banking Kafka vs HTTP benchmarks (stdlib only)."""

from __future__ import annotations

import concurrent.futures
import json
import math
import os
import platform
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from decimal import Decimal
from pathlib import Path
from typing import Any

CONSUMER_GROUPS = [
    "fraud-detection-group",
    "transaction-service-group",
    "account-service-group",
    "notification-service-group",
]


def check_marker(url: str, service: str, mode: str | None = None, benchmark_id: str | None = None) -> dict:
    """Refuse unrelated applications, even if they expose compatible banking APIs."""
    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme != "http" or parsed.hostname not in {"127.0.0.1", "localhost"} or not parsed.port:
        raise ValueError(f"Expected a local benchmark URL, got {url}")
    status, info, _, _ = http_json("GET", f"{url.rstrip('/')}/internal/benchmark/info", timeout=4)
    expected_id = benchmark_id or os.getenv("BENCHMARK_ID")
    if (status != 200 or not isinstance(info, dict)
            or info.get("service") != service or info.get("isolated") is not True
            or info.get("port") != parsed.port or not info.get("benchmarkId", "").strip()
            or (expected_id and info["benchmarkId"] != expected_id)
            or (mode and info.get("transferMode") != mode)):
        raise RuntimeError(f"Refusing {url}: missing or mismatched benchmark marker for {service} ({mode})")
    if service in {"transaction-service", "fraud-detection-service"}:
        if (info.get("redisHost") not in {"127.0.0.1", "localhost"}
                or str(info.get("redisPort")) != os.getenv("BENCH_REDIS_PORT", "36379")):
            raise RuntimeError("Expected isolated Redis on BENCH_REDIS_PORT")
    return info


def preflight(account_url: str, tx_url: str, mode: str) -> dict:
    account = check_marker(account_url, "account-service", mode)
    tx = check_marker(tx_url, "transaction-service", mode, account["benchmarkId"])
    if tx.get("accountServiceUrl", "").rstrip("/") != account_url.rstrip("/"):
        raise RuntimeError("Transaction service points at a different account service")
    kafka_port = os.getenv("BENCH_KAFKA_PORT", "39092")
    db_port = os.getenv("BENCH_MYSQL_PORT", "33388")
    for marker, db in [(account, "account_db"), (tx, "transaction_db")]:
        if marker.get("kafkaBootstrapServers") not in {f"127.0.0.1:{kafka_port}", f"localhost:{kafka_port}"}:
            raise RuntimeError("Expected isolated Kafka bootstrap server on BENCH_KAFKA_PORT")
        if marker.get("datasourceUrl") not in {f"jdbc:mysql://{host}:{db_port}/{db}" for host in ("127.0.0.1", "localhost")}:
            raise RuntimeError(f"Expected isolated {db} on BENCH_MYSQL_PORT")
    return tx


def http_json(
    method: str,
    url: str,
    payload: dict[str, Any] | None = None,
    timeout: float = 15.0,
) -> tuple[int | None, Any, float, str | None]:
    data = None
    headers = {"Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"

    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    start = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            elapsed_ms = (time.perf_counter() - start) * 1000.0
            try:
                body = json.loads(raw) if raw else None
            except json.JSONDecodeError:
                body = raw
            return resp.status, body, elapsed_ms, None
    except urllib.error.HTTPError as err:
        raw = err.read().decode("utf-8", errors="replace") if err.fp else ""
        elapsed_ms = (time.perf_counter() - start) * 1000.0
        try:
            body = json.loads(raw) if raw else None
        except json.JSONDecodeError:
            body = raw
        return err.code, body, elapsed_ms, f"HTTP {err.code}"
    except Exception as exc:
        elapsed_ms = (time.perf_counter() - start) * 1000.0
        return None, None, elapsed_ms, f"{type(exc).__name__}: {exc}"


def http_text(url: str, timeout: float = 5.0) -> tuple[int | None, str, str | None]:
    req = urllib.request.Request(url, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace"), None
    except urllib.error.HTTPError as err:
        raw = err.read().decode("utf-8", errors="replace") if err.fp else ""
        return err.code, raw, f"HTTP {err.code}"
    except Exception as exc:
        return None, "", f"{type(exc).__name__}: {exc}"


def percentile(values: list[float], p: float) -> float | None:
    if not values:
        return None
    s = sorted(values)
    if len(s) == 1:
        return round(s[0], 3)
    k = (len(s) - 1) * (p / 100.0)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return round(s[int(k)], 3)
    return round(s[f] + (s[c] - s[f]) * (k - f), 3)


def summarize_latencies(values: list[float]) -> dict[str, float | int | None]:
    if not values:
        return {
            "count": 0,
            "min": None,
            "mean": None,
            "p50": None,
            "p95": None,
            "p99": None,
            "max": None,
        }
    return {
        "count": len(values),
        "min": round(min(values), 3),
        "mean": round(sum(values) / len(values), 3),
        "p50": percentile(values, 50),
        "p95": percentile(values, 95),
        "p99": percentile(values, 99),
        "max": round(max(values), 3),
    }


def dec(value: Any) -> Decimal:
    return Decimal(str(value)).quantize(Decimal("0.01"))


def wait_for_health(url: str, timeout_s: float = 180.0) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        status, body, _, _ = http_json("GET", f"{url.rstrip('/')}/actuator/health", timeout=3.0)
        if status == 200 and isinstance(body, dict) and body.get("status") == "UP":
            return True
        time.sleep(0.5)
    return False


def create_account(
    account_url: str,
    label: str,
    tag: str,
    deposit: Decimal,
) -> dict[str, Any]:
    payload = {
        "accountHolderName": f"Bench {label}",
        "email": f"bench-{tag}-{label}@example.invalid",
        "phone": "+910000000000",
        "accountType": "CURRENT",
        "initialDeposit": float(deposit),
    }
    status, body, _, err = http_json("POST", f"{account_url.rstrip('/')}/api/v1/accounts", payload)
    if status != 201 or not isinstance(body, dict) or "accountNumber" not in body:
        raise RuntimeError(f"Failed creating account {label}: status={status} err={err} body={body}")
    return body


def seed_disjoint_pairs(
    account_url: str,
    count: int,
    sender_deposit: Decimal,
    receiver_deposit: Decimal,
    amount: Decimal,
    tag: str,
    phase: str = "main",
    expect_otp: bool = False,
    concurrency: int = 8,
    start_index: int = 0,
) -> list[dict[str, Any]]:
    def make_pair(i: int) -> dict[str, Any]:
        idx = start_index + i
        sender_acc = create_account(account_url, f"{phase}-s{idx}", tag, sender_deposit)
        receiver_acc = create_account(account_url, f"{phase}-r{idx}", tag, receiver_deposit)
        return {
            "pair_index": idx,
            "phase": phase,
            "sender": sender_acc["accountNumber"],
            "receiver": receiver_acc["accountNumber"],
            "sender_initial": str(dec(sender_acc["balance"])),
            "receiver_initial": str(dec(receiver_acc["balance"])),
            "amount": str(dec(amount)),
            "expect_otp": expect_otp,
        }

    pairs: list[dict[str, Any]] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, concurrency)) as pool:
        futures = [pool.submit(make_pair, i) for i in range(count)]
        for fut in futures:
            pairs.append(fut.result())
    pairs.sort(key=lambda p: p["pair_index"])
    return pairs


def save_manifest(path: str | Path, pairs: list[dict[str, Any]], metadata: dict[str, Any]) -> None:
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(
        json.dumps({"metadata": metadata, "pairs": pairs}, indent=2),
        encoding="utf-8",
    )


def load_manifest(path: str | Path) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    return data.get("metadata", {}), data.get("pairs", [])


def send_transfer(
    tx_url: str,
    pair: dict[str, Any],
    description: str,
    timeout: float = 15.0,
) -> dict[str, Any]:
    sent_monotonic = time.perf_counter()
    sent_wall = time.time()
    status, body, latency_ms, err = http_json(
        "POST",
        f"{tx_url.rstrip('/')}/api/v1/transactions/transfer",
        {
            "senderAccountNumber": pair["sender"],
            "receiverAccountNumber": pair["receiver"],
            "amount": float(Decimal(pair["amount"])),
            "description": description,
        },
        timeout=timeout,
    )
    tx_id = body.get("id") if isinstance(body, dict) else None
    accept_status = body.get("status") if isinstance(body, dict) else None
    failure_reason = body.get("failureReason") if isinstance(body, dict) else None
    return {
        "pair_index": pair["pair_index"],
        "phase": pair.get("phase", "main"),
        "sender": pair["sender"],
        "receiver": pair["receiver"],
        "amount": pair["amount"],
        "expect_otp": pair.get("expect_otp", False),
        "description": description,
        "sent_monotonic": sent_monotonic,
        "sent_wall": sent_wall,
        "http_status": status,
        "accept_status": accept_status,
        "accept_latency_ms": round(latency_ms, 3),
        "tx_id": tx_id,
        "accept_failure_reason": failure_reason,
        "error": err,
    }


def get_balance(account_url: str, account_number: str, timeout: float = 10.0) -> Decimal:
    status, body, _, err = http_json(
        "GET", f"{account_url.rstrip('/')}/api/v1/accounts/{account_number}/balance", timeout=timeout
    )
    if status != 200:
        raise RuntimeError(f"Balance fetch failed for {account_number}: status={status} err={err}")
    return dec(body)


def get_tx_history(tx_url: str, sender: str, timeout: float = 10.0) -> list[dict[str, Any]]:
    status, body, _, err = http_json(
        "GET", f"{tx_url.rstrip('/')}/api/v1/transactions/account/{sender}", timeout=timeout
    )
    if status != 200 or not isinstance(body, list):
        raise RuntimeError(f"History fetch failed for {sender}: status={status} err={err}")
    return body


def wait_and_reconcile_pairs(
    account_url: str,
    tx_url: str,
    pairs: list[dict[str, Any]],
    attempts_by_pair: dict[int, dict[str, Any]] | None = None,
    drain_timeout_s: float = 60.0,
    poll_interval_s: float = 0.25,
    completed_event_counts: dict[str, int] | None = None,
    expected_started_count: int | None = None,
) -> dict[str, Any]:
    attempts = attempts_by_pair or {}
    drain_start = time.monotonic()
    deadline = drain_start + drain_timeout_s

    if drain_timeout_s <= 0 or poll_interval_s <= 0:
        raise ValueError("Drain timeout and poll interval must be positive")
    if expected_started_count is not None and not 0 <= expected_started_count <= len(pairs):
        raise ValueError("Started count outside manifest")

    def unused(idx: int) -> bool:
        return expected_started_count is not None and idx >= expected_started_count

    observed = {
        p["pair_index"]: {"tx_complete_ms": None, "credit_observed_ms": None}
        for p in pairs
    }

    def poll(pair):
        idx = pair["pair_index"]
        obs = observed[idx]
        att = attempts.get(idx, {})
        sent = att.get("sent_monotonic")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        try:
            history = get_tx_history(tx_url, pair["sender"], min(10.0, remaining))
            status = history[0]["status"] if history else None
            if status in ("FAILED", "FLAGGED", "PENDING_VERIFICATION"):
                return time.monotonic() <= deadline
            if not history and att.get("http_status") in (400, 404, 409, 429):
                return True
            if status != "COMPLETED":
                return False
            if sent is not None and obs["tx_complete_ms"] is None:
                obs["tx_complete_ms"] = round((time.perf_counter() - sent) * 1000, 3)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            balance = get_balance(account_url, pair["receiver"], min(10.0, remaining))
            if balance - dec(pair["receiver_initial"]) < dec(pair["amount"]):
                return False
            if sent is not None:
                obs["credit_observed_ms"] = round((time.perf_counter() - sent) * 1000, 3)
            return time.monotonic() <= deadline
        except RuntimeError:
            if time.monotonic() < deadline:
                raise
            return False

    pending = [p for p in pairs if not unused(p["pair_index"])]
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        while pending and time.monotonic() < deadline:
            pending = [p for p, settled in zip(pending, pool.map(poll, pending)) if not settled]
            if pending:
                time.sleep(max(0.0, min(poll_interval_s, deadline - time.monotonic())))
    timed_out = {p["pair_index"] for p in pending}
    drain_elapsed_s = round(time.monotonic() - drain_start, 3)

    # Final per-account sweep (catches late credits, duplicates, and sender state)
    pair_results = []
    outcome_counts: dict[str, int] = {}
    tx_complete_latencies: list[float] = []
    credit_observed_latencies: list[float] = []
    mismatched_senders: list[dict[str, Any]] = []
    mismatched_receivers: list[dict[str, Any]] = []
    duplicate_tx_records: list[dict[str, Any]] = []
    duplicate_completed_events: list[dict[str, Any]] = []
    missing_completed_events: list[str] = []
    unresolved_items: list[dict[str, Any]] = []

    total_sender_delta = Decimal("0.00")
    total_receiver_delta = Decimal("0.00")
    total_expected_credit = Decimal("0.00")

    def snapshot(pair):
        return (get_tx_history(tx_url, pair["sender"]),
                get_balance(account_url, pair["sender"]),
                get_balance(account_url, pair["receiver"]))

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        final = list(pool.map(snapshot, pairs))

    unexpected_otp = []
    identity_errors = []
    for pair, (hist, send_bal, recv_bal) in zip(pairs, final):
        idx = pair["pair_index"]
        obs = observed[idx]
        att = attempts.get(idx, {})
        expected_amt = dec(pair["amount"])
        send_init = dec(pair["sender_initial"])
        recv_init = dec(pair["receiver_initial"])

        if len(hist) > 1:
            duplicate_tx_records.append(
                {"pair_index": idx, "sender": pair["sender"], "tx_count": len(hist)}
            )
        tx = hist[0] if hist else {}
        tx_id = tx.get("id")
        tx_status = tx.get("status")
        if (att.get("tx_id") and att["tx_id"] != tx_id) or (hist and (
                unused(idx) or not tx_id or tx.get("senderAccountNumber") != pair["sender"]
                or tx.get("receiverAccountNumber") != pair["receiver"]
                or dec(tx["amount"]) != expected_amt)):
            identity_errors.append(idx)
        if not unused(idx) and pair.get("expect_otp", False) != (tx_status == "PENDING_VERIFICATION"):
            unexpected_otp.append(idx)

        send_delta = send_bal - send_init
        recv_delta = recv_bal - recv_init

        total_sender_delta += send_delta
        total_receiver_delta += recv_delta

        if tx_status == "COMPLETED":
            expected_sender_delta = -expected_amt
            expected_receiver_delta = expected_amt
            total_expected_credit += expected_amt
        elif tx_status == "PENDING_VERIFICATION":
            expected_sender_delta = -expected_amt
            expected_receiver_delta = Decimal("0.00")
        elif tx_status in ("FAILED", "FLAGGED"):
            expected_sender_delta = Decimal("0.00")
            expected_receiver_delta = Decimal("0.00")
        elif tx_status in ("PROCESSING", "PENDING"):
            expected_sender_delta = -expected_amt
            expected_receiver_delta = Decimal("0.00")
        else:
            expected_sender_delta = Decimal("0.00")
            expected_receiver_delta = Decimal("0.00")

        sender_ok = send_delta == expected_sender_delta
        receiver_ok = recv_delta == expected_receiver_delta

        if not sender_ok:
            mismatched_senders.append(
                {
                    "pair_index": idx,
                    "phase": pair.get("phase", "main"),
                    "sender": pair["sender"],
                    "tx_id": tx_id,
                    "tx_status": tx_status,
                    "expected_delta": str(expected_sender_delta),
                    "actual_delta": str(send_delta),
                }
            )
        if not receiver_ok:
            mismatched_receivers.append(
                {
                    "pair_index": idx,
                    "phase": pair.get("phase", "main"),
                    "receiver": pair["receiver"],
                    "tx_id": tx_id,
                    "tx_status": tx_status,
                    "expected_delta": str(expected_receiver_delta),
                    "actual_delta": str(recv_delta),
                }
            )

        # Check Kafka transaction.completed event count when provided
        event_count = None
        if completed_event_counts is not None and tx_id:
            event_count = completed_event_counts.get(tx_id, 0)
            if event_count > 1:
                duplicate_completed_events.append(
                    {"pair_index": idx, "tx_id": tx_id, "event_count": event_count}
                )
            elif tx_status == "COMPLETED" and event_count == 0:
                missing_completed_events.append(tx_id)

        # Classification
        if recv_delta > expected_receiver_delta:
            classification = "DUPLICATE_OR_OVER_CREDIT"
        elif tx_status == "COMPLETED" and recv_delta == expected_amt and sender_ok:
            classification = "COMPLETED_AND_CREDITED"
        elif tx_status == "COMPLETED" and recv_delta < expected_amt:
            classification = "UNCREDITED_AT_TIMEOUT"
        elif tx_status in ("PROCESSING", "PENDING"):
            classification = "STUCK_AT_TIMEOUT"
        elif tx_status == "PENDING_VERIFICATION":
            classification = "PENDING_VERIFICATION_OTP"
        elif tx_status == "FAILED":
            classification = "FAILED_REFUNDED" if sender_ok and receiver_ok else "FAILED_UNREFUNDED"
        elif tx_status == "FLAGGED":
            classification = "FLAGGED_REFUNDED" if sender_ok and receiver_ok else "FLAGGED_MISMATCH"
        elif tx_status is None:
            if send_delta == Decimal("0.00") and recv_delta == Decimal("0.00"):
                if expected_started_count is not None and idx >= expected_started_count:
                    classification = "UNUSED_MANIFEST_PAIR"
                else:
                    classification = "NOT_STARTED_OR_REJECTED_PRE_DEBIT"
            else:
                classification = "ORPHAN_BALANCE_CHANGE_NO_TX"
        else:
            classification = "BALANCE_DISCREPANCY"

        if idx in timed_out or classification in ("UNCREDITED_AT_TIMEOUT", "STUCK_AT_TIMEOUT"):
            unresolved_items.append({"pair_index": idx, "tx_id": tx_id, "label": classification})

        outcome_counts[classification] = outcome_counts.get(classification, 0) + 1
        if obs["tx_complete_ms"] is not None:
            tx_complete_latencies.append(obs["tx_complete_ms"])
        if obs["credit_observed_ms"] is not None:
            credit_observed_latencies.append(obs["credit_observed_ms"])

        pair_results.append(
            {
                "pair_index": idx,
                "phase": pair.get("phase", "main"),
                "sender": pair["sender"],
                "receiver": pair["receiver"],
                "amount": pair["amount"],
                "expect_otp": pair.get("expect_otp", False),
                "tx_id": tx_id,
                "http_status": att.get("http_status"),
                "accept_status": att.get("accept_status"),
                "accept_latency_ms": att.get("accept_latency_ms"),
                "tx_status": tx_status,
                "tx_failure_reason": tx.get("failureReason"),
                "tx_complete_ms": obs["tx_complete_ms"],
                "credit_observed_ms": obs["credit_observed_ms"],
                "sender_delta": str(send_delta),
                "receiver_delta": str(recv_delta),
                "expected_sender_delta": str(expected_sender_delta),
                "expected_receiver_delta": str(expected_receiver_delta),
                "completed_event_count": event_count,
                "classification": classification,
            }
        )

    return {
        "drain_timeout_s": drain_timeout_s,
        "drain_elapsed_s": drain_elapsed_s,
        "timing": "Post-burst observation upper bounds. The separate balance audit is excluded from drain time.",
        "pair_count": len(pairs),
        "outcome_counts": outcome_counts,
        "tx_complete_latency_ms": summarize_latencies(tx_complete_latencies),
        "credit_observed_latency_ms": summarize_latencies(credit_observed_latencies),
        "reconciliation": {
            "per_account_clean": (
                len(mismatched_senders) == 0
                and len(mismatched_receivers) == 0
                and len(duplicate_tx_records) == 0
                and len(duplicate_completed_events) == 0
                and not (missing_completed_events or unresolved_items or unexpected_otp or identity_errors)
            ),
            "unexpected_otp_pairs": unexpected_otp,
            "transaction_identity_errors": identity_errors,
            "mismatched_sender_count": len(mismatched_senders),
            "mismatched_receiver_count": len(mismatched_receivers),
            "mismatched_senders": mismatched_senders,
            "mismatched_receivers": mismatched_receivers,
            "duplicate_tx_record_count": len(duplicate_tx_records),
            "duplicate_tx_records": duplicate_tx_records,
            "duplicate_completed_event_count": len(duplicate_completed_events),
            "duplicate_completed_events": duplicate_completed_events,
            "missing_completed_event_count": len(missing_completed_events),
            "missing_completed_events": missing_completed_events,
            "unresolved_at_timeout_count": len(unresolved_items),
            "unresolved_at_timeout": unresolved_items,
            "aggregate_diagnostic_only": {
                "note": "Aggregate sums can hide offsetting per-account errors; rely on per_account_clean.",
                "total_sender_delta": str(total_sender_delta),
                "total_receiver_delta": str(total_receiver_delta),
                "total_expected_credit_for_completed": str(total_expected_credit),
                "aggregate_net_delta": str(total_sender_delta + total_receiver_delta),
            },
        },
        "pairs": pair_results,
    }


def get_consumer_group_details(
    compose_file: str,
    groups: list[str] | None = None,
    service: str = "bench-kafka",
    bootstrap: str = "localhost:9092",
) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for group in groups or CONSUMER_GROUPS:
        cmd = [
            "docker", "compose", "-f", compose_file,
            "exec", "-T", service,
            "kafka-consumer-groups",
            "--bootstrap-server", bootstrap,
            "--describe",
            "--group", group,
        ]
        proc = subprocess.run(cmd, text=True, capture_output=True, check=False, timeout=30)
        rows = []
        total_lag = 0
        owners: dict[str, list[int]] = {}
        if proc.returncode == 0:
            for line in proc.stdout.splitlines():
                parts = line.split()
                if len(parts) >= 6 and parts[0] == group and parts[2].isdigit():
                    if parts[5].isdigit():
                        lag_val = int(parts[5])
                    elif parts[3] == "-" and parts[4].isdigit():
                        # Uncommitted partition with messages present: lag equals log-end-offset.
                        lag_val = int(parts[4])
                    else:
                        lag_val = None
                    if lag_val is not None:
                        total_lag += lag_val
                    consumer_id = parts[6] if len(parts) >= 7 else "-"
                    partition = int(parts[2])
                    owners.setdefault(consumer_id, []).append(partition)
                    rows.append(
                        {
                            "topic": parts[1],
                            "partition": partition,
                            "current_offset": parts[3],
                            "log_end_offset": parts[4],
                            "lag": lag_val,
                            "consumer_id": consumer_id,
                        }
                    )
        result[group] = {
            "ok": proc.returncode == 0 and bool(rows) and all(r["lag"] is not None for r in rows),
            "total_lag": total_lag,
            "active_consumer_count": len([k for k in owners if k not in ("-", "")]),
            "partition_owners": {k: sorted(v) for k, v in owners.items()},
            "partitions": rows,
            "stderr": proc.stderr.strip() if proc.returncode != 0 else "",
        }
    return result


def read_kafka_completed_event_counts(
    compose_file: str,
    target_tx_ids: set[str],
    service: str = "bench-kafka",
    bootstrap: str = "localhost:9092",
    timeout_ms: int = 3500,
) -> dict[str, Any]:
    group_id = f"bench-verifier-{uuid.uuid4().hex[:8]}"
    cmd = [
        "docker", "compose", "-f", compose_file,
        "exec", "-T", service,
        "kafka-console-consumer",
        "--bootstrap-server", bootstrap,
        "--topic", "transaction.completed",
        "--from-beginning",
        "--timeout-ms", str(timeout_ms),
        "--group", group_id,
    ]
    proc = subprocess.run(cmd, text=True, capture_output=True, check=False, timeout=30)
    counts: dict[str, int] = {}
    parse_errors = 0
    total_messages = 0
    for line in proc.stdout.splitlines():
        line = line.strip()
        if not line or not line.startswith("{"):
            continue
        total_messages += 1
        try:
            payload = json.loads(line)
            tx_id = payload.get("transactionId")
            if tx_id and (not target_tx_ids or tx_id in target_tx_ids):
                counts[tx_id] = counts.get(tx_id, 0) + 1
        except json.JSONDecodeError:
            parse_errors += 1

    # Clean up ephemeral verifier group best-effort
    subprocess.run(
        [
            "docker", "compose", "-f", compose_file,
            "exec", "-T", service,
            "kafka-consumer-groups",
            "--bootstrap-server", bootstrap,
            "--delete", "--group", group_id,
        ],
        text=True,
        capture_output=True,
        check=False,
        timeout=30,
    )
    if proc.returncode:
        raise RuntimeError(f"Kafka event inspection failed: {proc.stderr.strip()}")
    return {
        "total_topic_messages_seen": total_messages,
        "matched_tx_ids": len(counts),
        "parse_errors": parse_errors,
        "counts": counts,
    }


def scrape_prometheus_snapshot(service_ports: dict[str, int]) -> dict[str, Any]:
    snapshot: dict[str, Any] = {}
    for name, port in service_ports.items():
        url = f"http://127.0.0.1:{port}/actuator/prometheus"
        status, text, err = http_text(url, timeout=4.0)
        if status != 200:
            snapshot[name] = {"ok": False, "url": url, "error": err or f"status {status}"}
            continue
        interesting: dict[str, list[str]] = {}
        for line in text.splitlines():
            if not line or line.startswith("#"):
                continue
            if line.startswith((
                "banking_",
                "process_cpu_usage",
                "jvm_memory_used_bytes{area=\"heap\"",
                "hikaricp_connections_active",
            )):
                key = line.split("{", 1)[0].split(" ", 1)[0]
                interesting.setdefault(key, []).append(line)
        snapshot[name] = {
            "ok": True,
            "url": url,
            "metric_families_matched": sorted(interesting.keys()),
            "sample_lines": {k: v[:12] for k, v in interesting.items()},
        }
    return snapshot


def sample_process_resources(pids: dict[str, int]) -> dict[str, Any]:
    if not pids:
        return {}
    if platform.system().lower().startswith("win"):
        id_list = ",".join(str(p) for p in pids.values())
        ps = (
            f"Get-Process -Id {id_list} -ErrorAction SilentlyContinue | "
            "Select-Object Id, WorkingSet64, CPU | ConvertTo-Json -Compress"
        )
        proc = subprocess.run(["pwsh", "-NoProfile", "-Command", ps], text=True, capture_output=True, check=False)
        by_id: dict[int, dict[str, Any]] = {}
        if proc.returncode == 0 and proc.stdout.strip():
            parsed = json.loads(proc.stdout)
            if isinstance(parsed, dict):
                parsed = [parsed]
            for item in parsed:
                by_id[int(item["Id"])] = {
                    "rss_mb": round(float(item.get("WorkingSet64") or 0) / (1024 * 1024), 2),
                    "cpu_seconds": round(float(item.get("CPU") or 0), 3),
                }
        return {name: by_id.get(pid) for name, pid in pids.items()}

    out: dict[str, Any] = {}
    clk = os.sysconf("SC_CLK_TCK") if hasattr(os, "sysconf") else 100
    for name, pid in pids.items():
        try:
            stat = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8").split()
            cpu_s = (int(stat[13]) + int(stat[14])) / clk
            rss_kb = 0
            for line in Path(f"/proc/{pid}/status").read_text(encoding="utf-8").splitlines():
                if line.startswith("VmRSS:"):
                    rss_kb = int(line.split()[1])
                    break
            out[name] = {"rss_mb": round(rss_kb / 1024.0, 2), "cpu_seconds": round(cpu_s, 3)}
        except Exception:
            out[name] = None
    return out


def compute_resource_delta(
    before: dict[str, Any], after: dict[str, Any]
) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for name in sorted(set(before.keys()) | set(after.keys())):
        b = before.get(name)
        a = after.get(name)
        if not b or not a:
            out[name] = {"before": b, "after": a, "cpu_seconds_delta": None}
            continue
        out[name] = {
            "before_rss_mb": b["rss_mb"],
            "after_rss_mb": a["rss_mb"],
            "rss_delta_mb": round(a["rss_mb"] - b["rss_mb"], 2),
            "cpu_seconds_delta": round(a["cpu_seconds"] - b["cpu_seconds"], 3),
        }
    return out
