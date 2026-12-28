"""Exercise outage and scaling controls without starting Java, Docker or network clients."""

import json
from contextlib import redirect_stdout
import io
from pathlib import Path
from types import SimpleNamespace
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import run_outage_recovery as outage
import run_scaling_benchmark as scaling


def group(replicas=1, lag=0):
    return {
        "ok": True,
        "active_consumer_count": replicas,
        "total_lag": lag,
        "partitions": [
            {"topic": "transaction.initiated", "partition": i, "consumer_id": f"consumer-{i % replicas}",
             "lag": lag if i == 0 else 0}
            for i in range(6)
        ],
    }


class OutageTest(unittest.TestCase):
    def test_target_mismatch_prevents_seeding_or_stopping(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "out.json"
            stop = Mock()
            with redirect_stdout(io.StringIO()), \
                    patch.object(outage.bl, "preflight", return_value={"fraudServiceUrl": "http://localhost:8084"}), \
                    patch.object(outage.bl, "seed_disjoint_pairs") as seed:
                code = outage.main(["--mode", "kafka", "--out", str(path)], stop_fraud=stop, start_fraud=Mock())
            self.assertEqual(code, 1)
            self.assertFalse(json.loads(path.read_text())["passed"])
            seed.assert_not_called()
            stop.assert_not_called()

    def test_still_listening_aborts_without_sending(self):
        with patch.object(outage.socket, "create_connection"), self.assertRaises(RuntimeError):
            outage.wait_until_offline("http://127.0.0.1:28084", timeout_s=0)

    def test_restarts_even_if_workload_or_lag_inspection_fails(self):
        args = SimpleNamespace(mode="kafka", compose_file="bench", tx_url="tx", fraud_url="fraud",
                               outage_seconds=0, concurrency=2)
        for failed_step in ("run_burst", "sample_lag"):
            with self.subTest(failed_step=failed_step), patch.object(outage, "wait_until_offline"), \
                    patch.object(outage, "run_burst") as send, patch.object(outage, "sample_lag") as lag:
                (send if failed_step == "run_burst" else lag).side_effect = RuntimeError("injected")
                start, stop = Mock(), Mock()
                with self.assertRaisesRegex(RuntimeError, "injected"):
                    outage.outage_burst(args, [], "tag", stop, start)
                stop.assert_called_once()
                start.assert_called_once()

    def test_missing_lag_is_not_zero(self):
        with patch.object(outage.bl, "get_consumer_group_details", return_value={outage.GROUP: {
            "ok": True, "partitions": [], "total_lag": 0
        }}), self.assertRaises(RuntimeError):
            outage.sample_lag("bench")

    def test_http_outage_requires_503_and_refunded_balances(self):
        args = SimpleNamespace(mode="http", account_url="a", tx_url="t", drain_timeout=20)
        pairs = [{"phase": "outage"}]
        attempts = {0: {"http_status": 503, "accept_status": "FAILED", "accept_latency_ms": 10}}
        rec = {"outcome_counts": {"FAILED_REFUNDED": 1}, "reconciliation": {"per_account_clean": True},
               "drain_elapsed_s": 1}
        with patch.object(outage.bl, "wait_and_reconcile_pairs", return_value=rec):
            self.assertTrue(outage.phase_report(args, pairs, attempts)["passed"])
            self.assertFalse(outage.phase_report(args, [{"phase": "recovery"}], attempts)["passed"])
            rec["outcome_counts"] = {"FAILED_UNREFUNDED": 1}
            self.assertFalse(outage.phase_report(args, pairs, attempts)["passed"])

    def test_kafka_run_requires_healthy_phases_and_visible_lag_that_drains(self):
        def seed(*args, phase, **kwargs):
            return [{"phase": phase}]

        for during, after in [(1, 0), (0, 0), (1, 1)]:
            with self.subTest(during=during, after=after), tempfile.TemporaryDirectory() as directory:
                target = {"fraudServiceUrl": "http://127.0.0.1:28084", "benchmarkId": "test"}
                path = Path(directory) / "out.json"
                phases = [{outage.GROUP: group(lag=n)} for n in [0, during, after]]
                stop, start = Mock(), Mock()
                with redirect_stdout(io.StringIO()), patch.object(outage.bl, "preflight", return_value=target), \
                        patch.object(outage.bl, "check_marker"), patch.object(outage.bl, "wait_for_health", return_value=True), \
                        patch.object(outage.bl, "seed_disjoint_pairs", side_effect=seed), \
                        patch.object(outage, "wait_until_offline"), patch.object(outage, "run_burst", return_value={}), \
                        patch.object(outage, "sample_lag", side_effect=phases), \
                        patch.object(outage, "phase_report", side_effect=lambda *a: {"passed": True}):
                    result = outage.main(["--mode", "kafka", "--out", str(path)], stop_fraud=stop, start_fraud=start)
                self.assertEqual(result, 0 if during == 1 and after == 0 else 1)
                stop.assert_called_once()
                start.assert_called_once()


class ScalingTest(unittest.TestCase):
    def test_require_all_partitions_and_correct_number_of_owners(self):
        self.assertTrue(scaling.valid_assignment(group(3), 3, 6))
        self.assertFalse(scaling.valid_assignment(group(1), 3, 6))
        self.assertFalse(scaling.valid_assignment(group(3, lag=1), 3, 6))
        data = group(3)
        data["partitions"][-1]["partition"] = 0
        self.assertFalse(scaling.valid_assignment(data, 3, 6))
        data = group(3)
        data["partitions"][0]["consumer_id"] = "-"
        self.assertFalse(scaling.valid_assignment(data, 3, 6))

    def test_failed_assignment_never_starts_workload_and_cleans_up(self):
        args = SimpleNamespace(log_dir="test", compose_file="bench", partitions=6)
        process = Mock()
        process.poll.return_value = None
        with patch.object(scaling, "spawn_fraud_replica", return_value=process), \
                patch.object(scaling.bl, "wait_for_health", return_value=True), \
                patch.object(scaling.bl, "check_marker"), \
                patch.object(scaling, "wait_for_assignment", side_effect=RuntimeError("assignment")), \
                patch.object(scaling, "run_batch") as batch, patch.object(scaling, "stop_procs") as stop:
            with self.assertRaisesRegex(RuntimeError, "assignment"):
                scaling.run_trial(args, "id", [28084], {})
            batch.assert_not_called()
            stop.assert_called_once_with([process])


if __name__ == "__main__":
    unittest.main()
