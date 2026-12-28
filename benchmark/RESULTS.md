# Kafka and synchronous HTTP on one machine

**Kafka kept the transfer API available during a fraud-service outage.** It accepted eight requests as `201 PROCESSING`. Fraud consumer lag rose from zero to eight. After restart, all eight recipients received the correct amount and lag returned to zero. HTTP returned `503` for all eight and refunded each sender. Both modes completed all four baseline transfers and all four post-recovery transfers.

The Kafka outage check confirmed all credits within 18.28 seconds of starting recovery, including 17.23 seconds waiting for the fraud service to become healthy. The offline windows differed because the Kafka test also sampled lag. The fraud service was offline for 4.67 seconds with Kafka and 2.44 seconds with HTTP. Both tests submitted eight requests during that window.

## Client response times

The API returns at different points. Kafka responds after submitting the event. HTTP waits for screening, receiver credit and a notification attempt. The times below measure when the caller received an answer. Each credit was checked separately against the recipient balance.

| Load | Mode | Credited / submitted | Accepted per second | p50 ms | p95 ms | p99 ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Normal | Kafka | 101 / 101 | 5.04 | 42.1 | 404.7 | 1,204.6 |
| Normal | HTTP | 101 / 101 | 4.99 | 130.5 | 226.2 | 248.3 |
| Heavy | Kafka | 400 / 400 | 19.99 | 27.8 | 50.5 | 72.5 |
| Heavy | HTTP | 401 / 401 | 19.94 | 115.8 | 365.8 | 556.1 |
| Spike | Kafka | 762 / 762 | 25.45 | 32.6 | 107.8 | 271.2 |
| Spike | HTTP | 762 / 762 | 25.25 | 93.2 | 256.8 | 370.9 |

All 2,527 transfers reconciled. There were no dropped iterations, duplicate transaction records, mismatched balances or unresolved transfers. Each completed Kafka transfer had one matching completion event.

Kafka had lower median response times in all three workloads, but its normal-load p95 and p99 were higher. Both modes kept up with the offered load. These results do not establish maximum throughput or faster settlement. k6 scheduled a different number of requests at the end of the two heavy runs.

## Consumer scaling

One fraud consumer owned all six partitions and processed 24 of 24 transfers at an observed 28.48 credits/s. Three consumers owned two partitions each and processed 24 of 24 at 15.79 credits/s. These short trials include polling time. The account and transaction consumer groups still had one instance each. The data shows no scaling benefit in this run.

## Reproduce the experiment

The 27 December 2026 run used Windows, Docker Desktop, Java 25 and k6 0.54.0. HTTP ran first. Each mode had a sequential warmup, then a smoke run with ten ordinary transfers and two intentional OTP challenges. Smoke and outage transfers are excluded from the k6 table. Each request used a fresh pair of accounts. The k6 target rates were 5/s for 20 seconds, 20/s for 20 seconds, then 5 to 40 and back to 5/s over 30 seconds.

Run this equivalent suite from the repository root with the [documented prerequisites](README.md). Repeat in the opposite order by removing `--http-first` to check for host load and warmup effects.

```powershell
python benchmark/scripts/run_suite.py --http-first --profiles normal heavy spike --outage --scaling --observe
```
