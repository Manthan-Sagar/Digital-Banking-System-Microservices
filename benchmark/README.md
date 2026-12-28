# Comparing Kafka and synchronous HTTP transfers

Run the same transfer workload through two versions of the banking flow. Kafka returns `201 PROCESSING` after submitting an event. HTTP waits for fraud screening, receiver credit and an attempted notification. Both use the same account, transaction, fraud and notification services. Both debit the sender before screening.

**The most informative experiment is the fraud-service outage.** Watch the fraud consumer lag while the process is down, then check the recipient balances after it restarts. In HTTP mode the transaction service should return `503` and refund each debit when screening is unavailable.

[See the measured results](RESULTS.md) for a local run across all three load profiles, the outage and both consumer counts.

## Run from the repository root

Install Java 25, Maven 3.9+, Python 3.10+ and Docker Desktop with Compose v2. The load profiles use a local k6 executable from PATH or the Docker image `grafana/k6:0.54.0`. The Python runner uses the standard library. On Windows install PowerShell 7 for JVM resource sampling.

```powershell
# Build four services and run a small comparison
python benchmark/scripts/run_suite.py

# Include a sustained load, fraud-service restart and the live dashboard
python benchmark/scripts/run_suite.py --skip-build --profiles normal --outage --observe --hold

# Run all bounded workloads and compare one fraud consumer with three
python benchmark/scripts/run_suite.py --skip-build --profiles normal heavy spike --outage --scaling --observe
```

Omit `--skip-build` after changing Java code. Use `--http-first` on a repeat run to check order effects. Add `--outage-seconds 60` to `--outage` for at least a minute offline. The default restarts fraud detection after the offline requests and lag sample. The scripts take several minutes on a laptop. Run one suite at a time. They refuse occupied ports before starting services.

The runner names its Compose project and output directory `banking-bench-<run ID>`. It creates temporary MySQL databases, Redis, ZooKeeper and Kafka with six partitions per test topic. It starts fresh Java processes per mode with `benchmark.meta.enabled=true`, a matching benchmark ID and loopback-only bindings. The services use a 160 MiB maximum heap, two active processors, serial GC and tier 1 JIT for comparable local startup costs. The direct transaction endpoint bypasses gateway throttling for both modes. No payment or Razorpay configuration is required.

The runner stops its Java processes and removes its own Compose stack on exit. With `--hold`, press Enter after inspecting Grafana. If the host shuts down mid-run, use `docker compose ls` to find the exact generated project name and run `docker compose -p <generated-project-name> -f benchmark/docker-compose.bench.yml --profile observability down --volumes` for that project only.

## Workloads

| Workload | Offered load | What to check |
| --- | --- | --- |
| Warmup | One sequential transfer per mode, reported separately | Both balances settle before starting concurrent work |
| Smoke | Ten normal transfers and two intentional OTP challenges, four concurrent clients | Ten recipient credits and two pending verifications |
| Normal | 5 requests/s for 20 seconds | Baseline API latency and settlement counts |
| Heavy | 20 requests/s for 20 seconds | Errors, lag, CPU and throughput |
| Spike | Ramp from 5 to 40 and back to 5 requests/s over 30 seconds | Dropped iterations and remaining backlog |
| Outage | Four baseline, eight while offline, four after recovery | Kafka backlog and eventual credits versus HTTP refunds |
| Scaling | 24 transfers with one fraud consumer, then 24 with three | Confirm ownership of all six partitions and compare observed rates |

Each transfer uses a fresh sender and receiver. This avoids concurrent read-modify-write races on shared accounts and keeps the five-transfers-per-minute rule active. Ordinary payments send ₹10 from ₹10,000. The two smoke challenges send ₹950 from ₹1,000. They must enter `PENDING_VERIFICATION`; the runner deliberately leaves their OTPs unanswered. New accounts cannot model contention on a popular recipient.

## Read the reports

Open `benchmark/results/<run ID>/`. Only compare runs that pass validation. A nonzero exit means a scenario or prerequisite failed. Inspect the latest JSON and service logs before repeating it.

- `comparison.md` compares the two smoke runs and summarizes any extra workloads you selected. `smoke-*.json` includes per-pair results, JVM CPU time and resident memory, service metrics and Kafka checks. CPU deltas include the observation window.
- `*-k6-summary.json` contains client-side transfer request metrics. Its companion `*-report.json` reconciles balances and transaction statuses for each pair. Spare manifest pairs do not count as attempts. Check dropped iterations and request failures before comparing percentiles.
- `outage-*.json` records each phase. Lag is sampled while fraud detection is offline. Recovery time includes JVM restart and validation. `scaling.json` records the actual partition owners and the results for each consumer count.
- Logs can contain temporary account numbers and OTPs. Keep raw logs and manifests local.

**API latency and settlement measure different events.** A Kafka response can precede the fraud check. Even `transaction.completed` precedes the credit. The smoke runner reads the transaction status and the receiver balance after the submission burst. Those observation times include queueing and polling delay and are upper bounds. The credited rate includes the drain window. k6 has no per-pair settlement clock. Use its response percentiles to compare how long clients wait for the API.

The runner checks sender and receiver deltas individually because opposing errors can cancel out in the total. Kafka smoke and load runs count matching completion events by transaction ID. Reconciliation detects missing or double credits visible during the observation window. A stopped consumer tests buffering. Existing listeners can catch processing errors and commit offsets, so successful recovery from a stopped process does not establish recovery from every handler failure.

## Observability and ports

With `--observe`, open [Grafana](http://127.0.0.1:33000/d/banking-kafka-benchmark) as `admin` with the default local password `bench-admin`. Set `BENCH_GRAFANA_PASSWORD` before starting to override it. [Prometheus targets](http://127.0.0.1:39090/targets) and [Kafka exporter](http://127.0.0.1:39308/metrics) are local. The two additional fraud targets appear offline outside the three-consumer trial. The service targets go offline at the end of each mode. Use Grafana’s time picker to inspect earlier intervals.

| Component | Loopback port |
| --- | --- |
| Account, transaction, fraud, notification | 28081, 28082, 28084, 28085 |
| Additional fraud replicas | 28086, 28087 |
| MySQL, Redis, Kafka | 33388, 36379, 39092 |
| Prometheus, Grafana, Kafka exporter | 39090, 33000, 39308 |

The suite pins these ports to avoid other applications. The Compose file also supports manual infrastructure setup with `.env.bench.example`. Docker Desktop provides `host.docker.internal` for container-to-host scraping. The default application configuration still uses Kafka and leaves benchmark endpoints disabled.

## Regression tests

```powershell
python -m unittest discover -s benchmark/tests -v
mvn -f account-service/pom.xml -Dtest=AccountCreditMetricsTest test
mvn -f transaction-service/pom.xml -Dtest=TransactionServiceHttpModeTest test
```
