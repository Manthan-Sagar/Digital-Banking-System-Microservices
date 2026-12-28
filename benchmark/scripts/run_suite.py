"""Build, warm and compare both transfer implementations on disposable local services."""
from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import time
import uuid
from contextlib import ExitStack
from pathlib import Path

import bench_lib as bl

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
COMPOSE = HERE.parent / "docker-compose.bench.yml"
PORTS = {"account": 28081, "transaction": 28082, "fraud-detection": 28084, "notification": 28085}


def url(name):
    return f"http://127.0.0.1:{PORTS[name]}"


def command(*args):
    subprocess.run(args, cwd=ROOT, check=True)


def script(name, *args):
    command(sys.executable, HERE / f"{name}.py", *args)


def jar(name):
    matches = list((ROOT / f"{name}-service" / "target").glob("*.jar"))
    if len(matches) != 1:
        raise RuntimeError(f"Expected one packaged JAR for {name}-service, got {matches}")
    return matches[0]


def configure(run_id):
    # Pin private ports even if the parent shell has a different Compose project or Spring profile.
    for key in list(os.environ):
        if key.upper().startswith(("SPRING_", "BENCH_", "COMPOSE_")) and key != "BENCH_GRAFANA_PASSWORD":
            del os.environ[key]
    for key in ("RATE", "START_RATE", "DURATION", "MAX_VUS", "PRE_ALLOCATED_VUS", "REQUEST_TIMEOUT"):
        os.environ.pop(key, None)
    os.environ.update(
        COMPOSE_PROJECT_NAME=run_id, BENCHMARK_ID=run_id, BENCHMARK_META_ENABLED="true",
        BENCH_MYSQL_PORT="33388", BENCH_REDIS_PORT="36379", BENCH_KAFKA_PORT="39092",
        BENCH_KAFKA_PARTITIONS="6", BENCH_PROMETHEUS_PORT="39090", BENCH_GRAFANA_PORT="33000",
        BENCH_KAFKA_EXPORTER_PORT="39308",
        SERVER_ADDRESS="127.0.0.1", MYSQL_HOST_PORT="33388",
        SPRING_KAFKA_BOOTSTRAP_SERVERS="127.0.0.1:39092",
        SPRING_DATA_REDIS_HOST="127.0.0.1", SPRING_DATA_REDIS_PORT="36379",
        ACCOUNT_SERVICE_URL=url("account"), FRAUD_SERVICE_URL=url("fraud-detection"),
        NOTIFICATION_SERVICE_URL=url("notification"),
        MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_INCLUDE="health,info,prometheus",
        SPRING_JPA_SHOW_SQL="false",
        SPRING_CLOUD_OPENFEIGN_CLIENT_CONFIG_DEFAULT_CONNECT_TIMEOUT="2000",
        SPRING_CLOUD_OPENFEIGN_CLIENT_CONFIG_DEFAULT_READ_TIMEOUT="5000",
    )


class Service:
    def __init__(self, name, mode, out):
        self.name = name
        self.mode = mode
        self.log = out / f"{mode}-{name}.log"
        self.proc = None

    def start(self):
        name = self.name
        env = dict(os.environ, SERVER_PORT=str(PORTS[name]), TRANSFER_MODE=self.mode,
                   SPRING_KAFKA_LISTENER_AUTO_STARTUP=str(self.mode == "kafka").lower())
        if name in ("account", "transaction"):
            env["SPRING_DATASOURCE_URL"] = f"jdbc:mysql://127.0.0.1:33388/{name}_db"
        with self.log.open("ab") as log:
            self.proc = subprocess.Popen([
                "java", "-XX:ActiveProcessorCount=2", "-XX:+UseSerialGC", "-XX:TieredStopAtLevel=1", "-Xmx160m",
                "-jar", jar(name),
                "--spring.kafka.consumer.properties[session.timeout.ms]=10000",
                "--spring.kafka.consumer.properties[heartbeat.interval.ms]=3000",
            ], cwd=self.log.parent, env=env, stdout=log, stderr=subprocess.STDOUT,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))

    def ready(self):
        deadline = time.monotonic() + 180
        while self.proc.poll() is None and time.monotonic() < deadline:
            if bl.wait_for_health(url(self.name), timeout_s=2):
                bl.check_marker(url(self.name), f"{self.name}-service",
                                self.mode if self.name != "account" else None)
                return
        raise RuntimeError(f"{self.name} did not start. See {self.log}")

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()


def run_mode(mode, out, args):
    print(f"Starting {mode} services. Logs in {out}", flush=True)
    with ExitStack() as cleanup:
        services = {name: Service(name, mode, out) for name in PORTS}
        for service in services.values():
            service.start()
            cleanup.callback(service.stop)
        for service in services.values():
            service.ready()

        common = ["--mode", mode]
        if mode == "kafka":
            common.append("--check-kafka")
        script("bench_runner", "smoke", "--mode", mode, "--count", "1", "--otp-count", "0",
               "--concurrency", "1", "--out", out / f"warmup-{mode}.json")
        script("bench_runner", "smoke", *common, "--count", "10", "--otp-count", "2",
               "--prom-ports", ",".join(f"{n}={port}" for n, port in PORTS.items()),
               "--pids", ",".join(f"{n}={s.proc.pid}" for n, s in services.items()),
               "--out", out / f"smoke-{mode}.json")

        for profile in args.profiles:
            script("run_k6_scenario", *common, "--profile", profile, "--out-dir", out)
        fraud = services["fraud-detection"]
        if args.outage:
            import run_outage_recovery
            status = run_outage_recovery.main(
                ["--mode", mode, "--outage-seconds", str(args.outage_seconds),
                 "--out", str(out / f"outage-{mode}.json")],
                stop_fraud=fraud.stop, start_fraud=fraud.start)
            if status:
                raise RuntimeError(f"{mode} outage validation failed. See {out}")
        if args.scaling and mode == "kafka":
            import run_scaling_benchmark
            fraud.stop()
            status = run_scaling_benchmark.main([
                "--fraud-jar", str(jar("fraud-detection")), "--pair-count", "24",
                "--concurrency", "6", "--log-dir", str(out), "--out", str(out / "scaling.json")])
            if status:
                raise RuntimeError(f"Scaling validation failed. See {out}")


def compare(out, args):
    """Summarize only the matched measurements from this invocation."""
    output = out / "comparison.md"
    script("bench_runner", "compare", "--kafka", out / "smoke-kafka.json",
           "--http", out / "smoke-http.json", "--out", output)
    summary = ["# Kafka and synchronous HTTP", "",
               "Kafka acknowledges submission. HTTP waits for receiver credit on clean transfers. "
               "Client response times therefore measure different stages.", ""]

    def read(name):
        return json.loads((out / name).read_text(encoding="utf-8"))

    if args.profiles:
        summary.extend(["## k6 transfer requests", "",
                        "| Load | Mode | Credited / sent | Dropped | Accepted/s | p50 ms | p95 ms | p99 ms |",
                        "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |"])
        for profile in args.profiles:
            for mode in ("kafka", "http"):
                path, = out.glob(f"{mode}-{profile}-*-report.json")
                run = read(path)
                if not run["passed"]:
                    raise ValueError(f"Invalid measurement in {path}")
                stats = run["k6_summary"]
                times = stats["accept_latency_ms"]
                credited = run["reconciliation_report"]["outcome_counts"]["COMPLETED_AND_CREDITED"]
                summary.append(f"| {profile} | {mode} | {credited} / {stats['iterations_started']} | "
                               f"{stats['dropped_iterations']} | {stats['accepted_per_s']:.2f} | "
                               f"{times['p50']:.1f} | {times['p95']:.1f} | {times['p99']:.1f} |")
        summary.append("")
    if args.outage:
        kafka = read("outage-kafka.json")
        http = read("outage-http.json")
        refunds = http["phases"]["outage"]["outcome_counts"]["FAILED_REFUNDED"]
        summary.extend(["## Fraud service offline", "",
            f"Kafka buffered {kafka['observed_outage_fraud_lag']} transfers. All recipients were credited "
            f"within {kafka['outage_recovery_elapsed_s']:.2f} seconds of starting recovery, including JVM startup "
            f"and balance checks. HTTP rejected and refunded {refunds} transfers.", ""])
    if args.scaling:
        trials = read("scaling.json")
        summary.extend(["## Fraud consumer scaling", "",
                        "| Consumers | Credited | Observed credits/s including polling |",
                        "| ---: | ---: | ---: |"])
        for n in (1, 3):
            trial = trials[f"{n}_consumers"]
            summary.append(f"| {n} | {trial['credited_count']} | {trial['observed_credited_per_s']} |")
        summary.append("")
    summary.extend(["## Smoke run", "", output.read_text(encoding="utf-8")])
    output.write_text("\n".join(summary), encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profiles", nargs="+", choices=["normal", "heavy", "spike"], default=[])
    parser.add_argument("--outage", action="store_true", help="Stop and restart only the benchmark fraud process")
    parser.add_argument("--outage-seconds", type=float, default=0, help="Minimum downtime after stopping fraud detection")
    parser.add_argument("--scaling", action="store_true", help="Compare one and three Kafka fraud consumers")
    parser.add_argument("--observe", action="store_true", help="Run Prometheus, Grafana and Kafka exporter")
    parser.add_argument("--hold", action="store_true", help="Keep dashboards until Enter after both modes")
    parser.add_argument("--skip-build", action="store_true", help="Reuse previously packaged service jars")
    parser.add_argument("--http-first", action="store_true", help="Reverse run order for repeat measurements")
    args = parser.parse_args()
    if args.outage_seconds < 0 or (args.outage_seconds and not args.outage):
        parser.error("--outage-seconds requires --outage and a nonnegative duration")
    if len(set(args.profiles)) != len(args.profiles):
        parser.error("Specify each load profile once")
    if args.hold and not args.observe:
        parser.error("--hold needs --observe")
    os.chdir(ROOT)
    run_id = "banking-bench-" + uuid.uuid4().hex[:10]
    out = HERE.parent / "results" / run_id
    out.mkdir(parents=True)
    configure(run_id)
    ports = [*PORTS.values(), 33388, 36379, 39092]
    if args.observe:
        ports += [33000, 39090, 39308]
    if args.scaling:
        ports += [28086, 28087]
    for port in ports:
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", port))
    if not args.skip_build:
        for name in PORTS:
            command(shutil.which("mvn") or "mvn", "-q", "-B", "-f", f"{name}-service/pom.xml",
                    "-DskipTests", "package")
    compose = ["docker", "compose", "-p", run_id, "-f", COMPOSE]
    if args.observe:
        compose += ["--profile", "observability"]
    try:
        command(*compose, "up", "-d", "--wait", "--wait-timeout", "180")
        script("init_topics")
        if args.observe:
            print("Grafana: http://127.0.0.1:33000/d/banking-kafka-benchmark", flush=True)
        for mode in (["http", "kafka"] if args.http_first else ["kafka", "http"]):
            run_mode(mode, out, args)
        compare(out, args)
        print(f"Reports saved in {out}", flush=True)
        if args.hold:
            input("Press Enter to stop the dashboards and remove the test stack.")
    finally:
        command(*compose, "down", "--volumes", "--timeout", "8")


if __name__ == "__main__":
    main()
