"""Run with python -m unittest discover -s benchmark/tests."""

import argparse
import contextlib
import io
import json
import os
import sys
import tempfile
import time
import unittest
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

BENCH = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BENCH / "scripts"))
import bench_lib as bl
import bench_runner as runner


class TargetTests(unittest.TestCase):
    @patch.object(bl, "http_json", return_value=(503, {}, 0, "service unavailable"))
    def test_missing_account_marker_aborts_preflight(self, get):
        with self.assertRaisesRegex(RuntimeError, "account-service"):
            bl.preflight("http://127.0.0.1:28081", "http://127.0.0.1:28082", "kafka")
        self.assertEqual(get.call_count, 1)

    @patch.object(bl.subprocess, "run")
    def test_uncommitted_partition_lag_and_unknown_group(self, run):
        run.return_value.returncode = 0
        run.return_value.stdout = "fraud transaction.initiated 1 - 5 - - - -"
        lag = bl.get_consumer_group_details("compose-file", ["fraud", "unknown"])
        self.assertTrue(lag["fraud"]["ok"])
        self.assertEqual(lag["fraud"]["total_lag"], 5)
        self.assertFalse(lag["unknown"]["ok"])

    @patch.dict(os.environ, {"BENCHMARK_ID": "isolated", "BENCH_REDIS_PORT": "36379",
                             "BENCH_KAFKA_PORT": "39092", "BENCH_MYSQL_PORT": "33388"})
    @patch.object(bl, "http_json")
    def test_wrong_database_and_redis_are_rejected(self, get):
        url = "http://127.0.0.1:28081"
        tx_url = "http://127.0.0.1:28082"
        base = dict(benchmarkId="isolated", isolated=True, transferMode="http",
                    kafkaBootstrapServers="localhost:39092")
        account = dict(base, port=28081, service="account-service",
                       datasourceUrl="jdbc:mysql://localhost:33388/account_db")
        tx = dict(base, port=28082, service="transaction-service", accountServiceUrl=url,
                  datasourceUrl="jdbc:mysql://localhost:33388/transaction_db",
                  redisHost="localhost", redisPort=36379)
        for change in (dict(redisPort=6379), dict(datasourceUrl="jdbc:mysql://localhost:3388/transaction_db")):
            get.side_effect = [(200, account, 0, None), (200, dict(tx, **change), 0, None)]
            with self.assertRaises(RuntimeError):
                bl.preflight(url, tx_url, "http")
        get.side_effect = [(200, account, 0, None), (200, tx, 0, None)]
        self.assertEqual(bl.preflight(url, tx_url, "http"), tx)

    @patch.dict(os.environ, {"BENCHMARK_ID": "isolated"})
    @patch.object(bl, "seed_disjoint_pairs")
    @patch.object(bl, "http_json")
    def test_wrong_mode_before_seeding(self, get, seed):
        base = dict(benchmarkId="isolated", isolated=True)
        get.side_effect = [
            (200, dict(base, port=28081, service="account-service", transferMode="kafka"), 0, None),
            (200, dict(base, port=28082, service="transaction-service", transferMode="http"), 0, None),
        ]
        args = argparse.Namespace(account_url="http://127.0.0.1:28081",
                                  tx_url="http://127.0.0.1:28082", mode="kafka")
        with self.assertRaisesRegex(RuntimeError, "marker"):
            runner.cmd_smoke(args)
        seed.assert_not_called()

    def test_spike_manifest_covers_integral(self):
        profile = json.loads((BENCH / "k6/profiles/spike.json").read_text())
        rate = profile["startRate"]
        area = 0
        for stage in profile["stages"]:
            area += (rate + stage["target"]) * int(stage["duration"][:-1]) / 2
            rate = stage["target"]
        self.assertGreater(profile["suggestedPairs"], area)

    def test_reject_partial_k6_runs(self):
        metadata = dict(tag="target", profile="normal", mode="http")
        accepted = dict(accepted_processing=0, accepted_completed=1, accepted_pending_verification=0)
        summary = dict(metadata, manifest_pairs=1, dropped_iterations=0, manifest_exhausted=0,
                       iterations_started=1, iterations_finished=1, outcomes=accepted)
        self.assertTrue(runner.valid_load(summary, metadata, [{}], "http"))
        for flag in (dict(dropped_iterations=1), dict(manifest_exhausted=1),
                     dict(iterations_finished=0), dict(tag="different"),
                     dict(outcomes=dict(accepted, accepted_completed=0))):
            with self.subTest(flag=flag):
                self.assertFalse(runner.valid_load(dict(summary, **flag), metadata, [{}], "http"))


class ObservationTests(unittest.TestCase):
    pair = dict(pair_index=0, sender="A", receiver="B", amount="10.00",
                sender_initial="50.00", receiver_initial="10.00")
    tx = dict(id="tx1", senderAccountNumber="A", receiverAccountNumber="B",
              amount=10, status="COMPLETED")

    def observe(self, history, credit="20.00", **options):
        def balance(url, account, timeout=10):
            return Decimal("40.00" if account == "A" else credit)

        with (patch.object(bl, "get_tx_history", side_effect=history),
              patch.object(bl, "get_balance", side_effect=balance)):
            return bl.wait_and_reconcile_pairs("account", "tx", [self.pair],
                                               {0: {"sent_monotonic": time.perf_counter()}},
                                               **options)

    def test_timestamps_after_reads(self):
        with patch.object(bl.time, "perf_counter", side_effect=[10.0, 10.04, 10.09]):
            result = self.observe([[self.tx], [self.tx]])
        self.assertEqual(result["tx_complete_latency_ms"]["p50"], 40.0)
        self.assertEqual(result["credit_observed_latency_ms"]["p50"], 90.0)
        self.assertTrue(runner.outcomes_match(result, 1))

    def test_late_success_cannot_erase_timeout(self):
        now = [0.]
        with patch.object(bl, "time", wraps=time) as clock:
            clock.monotonic.side_effect = lambda: now[0]
            clock.sleep.side_effect = lambda interval: now.__setitem__(0, now[0] + interval)
            result = self.observe([[dict(self.tx, status="PROCESSING")], [self.tx]],
                                  drain_timeout_s=0.03, poll_interval_s=1.0)
        self.assertEqual(result["drain_elapsed_s"], 0.03)
        self.assertEqual(result["pairs"][0]["tx_status"], "COMPLETED")
        self.assertEqual(result["reconciliation"]["unresolved_at_timeout_count"], 1)
        self.assertFalse(runner.outcomes_match(result, 1))

    def test_verification_on_normal_pair_fails(self):
        otp = dict(self.tx, status="PENDING_VERIFICATION")
        result = self.observe([[otp], [otp]], credit="10.00")
        self.assertEqual(result["reconciliation"]["unexpected_otp_pairs"], [0])
        self.assertFalse(runner.outcomes_match(result, 1))

    def test_missing_and_duplicate_events(self):
        for count in (0, 1, 2):
            result = self.observe([[self.tx], [self.tx]])
            events = dict(counts={"tx1": count}, parse_errors=0)
            with patch.object(bl, "read_kafka_completed_event_counts", return_value=events):
                runner.check_completed_events(result, "compose-file")
            self.assertEqual(runner.outcomes_match(result, 1), count == 1)

    def test_history_failure_is_not_an_empty_result(self):
        with patch.object(bl, "http_json", return_value=(500, None, 2.0, "server error")):
            with self.assertRaisesRegex(RuntimeError, "History fetch failed"):
                bl.get_tx_history("tx", "A")

    def test_rejection_excluded_from_throughput_and_latency(self):
        attempt = dict(pair_index=0, http_status=429, accept_status=None, tx_id=None,
                       accept_latency_ms=100, sent_monotonic=time.perf_counter())
        with (tempfile.TemporaryDirectory() as folder,
              patch.object(bl, "preflight"),
              patch.object(bl, "seed_disjoint_pairs", return_value=[self.pair]),
              patch.object(bl, "send_transfer", return_value=attempt),
              patch.object(bl, "get_tx_history", return_value=[]),
              patch.object(bl, "get_balance", side_effect=[Decimal(50), Decimal(10)]),
              contextlib.redirect_stdout(io.StringIO())):
            output = Path(folder) / "smoke.json"
            argv = ["runner", "smoke", "--mode", "kafka", "--count", "1",
                    "--otp-count", "0", "--out", str(output)]
            with patch.object(sys, "argv", argv):
                self.assertEqual(runner.main(), 1)
            result = json.loads(output.read_text())
            self.assertEqual(result["acceptance"]["throughput_req_per_s"], 0)
            self.assertEqual(result["acceptance"]["latency_ms"]["count"], 0)
