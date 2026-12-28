import argparse
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import call, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import run_suite as suite


class SuiteTests(unittest.TestCase):
    @patch.dict(os.environ, {"COMPOSE_PROJECT_NAME": "existing-project", "SPRING_DATASOURCE_URL": "user-db",
                             "BENCH_MYSQL_PORT": "3306", "RATE": "9999"})
    def test_uses_private_stack_and_fixed_load(self):
        suite.configure("isolated-test")
        self.assertEqual(os.environ["COMPOSE_PROJECT_NAME"], "isolated-test")
        self.assertEqual(os.environ["BENCHMARK_ID"], "isolated-test")
        self.assertEqual(os.environ["BENCH_MYSQL_PORT"], "33388")
        self.assertNotIn("SPRING_DATASOURCE_URL", os.environ)
        self.assertNotIn("RATE", os.environ)

    @patch.object(suite, "script", side_effect=RuntimeError("warmup failed"))
    @patch.object(suite, "Service")
    def test_failure_stops_started_services(self, service, script):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(RuntimeError, "warmup failed"):
                suite.run_mode("kafka", Path(tmp), argparse.Namespace())
        self.assertEqual(service.return_value.start.call_count, 4)
        self.assertEqual(service.return_value.stop.call_count, 4)
        self.assertEqual(script.call_count, 1)

    def test_both_modes_share_stack_and_cleanup_on_failure(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ), \
                patch.object(suite, "HERE", Path(tmp) / "scripts"), \
                patch.object(suite, "command") as command, patch.object(suite, "script"), \
                patch.object(suite.socket, "socket"), patch.object(suite.os, "chdir"), \
                patch.object(suite, "run_mode", side_effect=[None, RuntimeError("test failed")]) as run, \
                patch.object(sys, "argv", ["run_suite", "--http-first", "--skip-build", "--observe"]):
            with self.assertRaisesRegex(RuntimeError, "test failed"):
                suite.main()
            self.assertEqual([c.args[0] for c in run.call_args_list], ["http", "kafka"])
            project = os.environ["COMPOSE_PROJECT_NAME"]
            self.assertTrue(project.startswith("banking-bench-"))
            base = ["docker", "compose", "-p", project, "-f", suite.COMPOSE, "--profile", "observability"]
            command.assert_has_calls([call(*base, "up", "-d", "--wait", "--wait-timeout", "180"),
                                      call(*base, "down", "--volumes", "--timeout", "8")])
