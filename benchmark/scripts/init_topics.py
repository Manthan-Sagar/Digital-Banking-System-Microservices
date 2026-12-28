#!/usr/bin/env python3
"""Create and verify benchmark Kafka topics with explicit partition counts."""

import argparse
import re
import subprocess
import sys

TOPICS = [
    "transaction.initiated",
    "fraud.check.clean",
    "verification.required",
    "transaction.completed",
    "transaction.otp.generated",
    "fraud.detected",
    "transaction.refunded",
]


def run(cmd):
    return subprocess.run(cmd, text=True, capture_output=True, check=False, timeout=90)


def main():
    parser = argparse.ArgumentParser(description="Create benchmark Kafka topics.")
    parser.add_argument("--compose-file", default="benchmark/docker-compose.bench.yml")
    parser.add_argument("--service", default="bench-kafka")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--partitions", type=int, default=6)
    parser.add_argument("--replication-factor", type=int, default=1)
    args = parser.parse_args()

    for topic in TOPICS:
        cmd = [
            "docker", "compose", "-f", args.compose_file,
            "exec", "-T", args.service,
            "kafka-topics",
            "--bootstrap-server", args.bootstrap,
            "--create", "--if-not-exists",
            "--topic", topic,
            "--partitions", str(args.partitions),
            "--replication-factor", str(args.replication_factor),
        ]
        res = run(cmd)
        if res.returncode != 0:
            print(f"Failed creating {topic}: {res.stderr.strip()}", file=sys.stderr)
            return res.returncode

    desc = run([
        "docker", "compose", "-f", args.compose_file,
        "exec", "-T", args.service,
        "kafka-topics",
        "--bootstrap-server", args.bootstrap,
        "--describe",
    ])
    if desc.returncode != 0:
        print(desc.stderr, file=sys.stderr)
        return desc.returncode
    counts = dict(re.findall(r"Topic:\s+(\S+).*?PartitionCount:\s+(\d+)", desc.stdout))
    for topic in TOPICS:
        if counts.get(topic) != str(args.partitions):
            print(f"{topic}: expected {args.partitions} partitions, got {counts.get(topic)}", file=sys.stderr)
            return 1
    print(f"Verified {len(TOPICS)} topics with {args.partitions} partitions each.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
