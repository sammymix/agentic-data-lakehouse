#!/usr/bin/env python3
"""
verify_setup.py — Environment health check for the Agentic Data Lakehouse.

Checks: Kafka, MinIO, PostgreSQL (pgvector), Redis, Spark, Grafana.
Exits with code 1 if any check fails.

Usage:
    python scripts/verify_setup.py
    python scripts/verify_setup.py --timeout 10
"""

import argparse
import os
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from typing import Callable

# ── Terminal colors ───────────────────────────────────────────
RESET  = "\033[0m"
GREEN  = "\033[0;32m"
RED    = "\033[0;31m"
YELLOW = "\033[0;33m"
CYAN   = "\033[0;36m"
BOLD   = "\033[1m"
DIM    = "\033[2m"


def _ok(msg: str) -> str:
    return f"  {GREEN}✓ PASS{RESET}  {msg}"


def _fail(msg: str) -> str:
    return f"  {RED}✗ FAIL{RESET}  {msg}"


def _info(msg: str) -> str:
    return f"  {DIM}{msg}{RESET}"


# ── Config from environment (mirrors .env defaults) ───────────
CFG = {
    "KAFKA_HOST":      os.getenv("KAFKA_HOST", "localhost"),
    "KAFKA_PORT":      int(os.getenv("KAFKA_PORT", "29092")),
    "MINIO_HOST":      os.getenv("MINIO_HOST", "localhost"),
    "MINIO_PORT":      int(os.getenv("MINIO_PORT", "9000")),
    "MINIO_ROOT_USER": os.getenv("MINIO_ROOT_USER", "minioadmin"),
    "MINIO_ROOT_PASSWORD": os.getenv("MINIO_ROOT_PASSWORD", "minioadmin_secret"),
    "POSTGRES_HOST":   os.getenv("POSTGRES_HOST", "localhost"),
    "POSTGRES_PORT":   int(os.getenv("POSTGRES_PORT", "5432")),
    "POSTGRES_USER":   os.getenv("POSTGRES_USER", "lakehouse"),
    "POSTGRES_PASSWORD": os.getenv("POSTGRES_PASSWORD", "lakehouse_secret"),
    "POSTGRES_DB":     os.getenv("POSTGRES_DB", "lakehouse"),
    "REDIS_HOST":      os.getenv("REDIS_HOST", "localhost"),
    "REDIS_PORT":      int(os.getenv("REDIS_PORT", "6379")),
    "REDIS_PASSWORD":  os.getenv("REDIS_PASSWORD", "redis_secret"),
    "SPARK_HOST":      os.getenv("SPARK_HOST", "localhost"),
    "SPARK_UI_PORT":   int(os.getenv("SPARK_UI_PORT", "8181")),
    "GRAFANA_HOST":    os.getenv("GRAFANA_HOST", "localhost"),
    "GRAFANA_PORT":    int(os.getenv("GRAFANA_PORT", "3000")),
}

REQUIRED_KAFKA_TOPICS = {"raw-events", "raw-transactions", "raw-signals", "dlq-events"}
REQUIRED_MINIO_BUCKETS = {"bronze", "silver", "gold"}


# ── Result container ──────────────────────────────────────────
@dataclass
class CheckResult:
    service:  str
    passed:   bool
    details:  list[str] = field(default_factory=list)
    duration: float = 0.0


# ── Individual checks ─────────────────────────────────────────

def check_kafka(timeout: int) -> CheckResult:
    details: list[str] = []
    start = time.monotonic()

    try:
        from kafka import KafkaAdminClient, KafkaConsumer  # type: ignore
        from kafka.errors import NoBrokersAvailable        # type: ignore
    except ImportError:
        return CheckResult(
            "Kafka", False,
            ["kafka-python not installed — run: pip install kafka-python"],
            time.monotonic() - start,
        )

    broker = f"{CFG['KAFKA_HOST']}:{CFG['KAFKA_PORT']}"
    try:
        admin = KafkaAdminClient(
            bootstrap_servers=broker,
            request_timeout_ms=timeout * 1000,
            api_version_auto_timeout_ms=timeout * 1000,
        )
        existing = set(admin.list_topics())
        admin.close()
    except NoBrokersAvailable:
        return CheckResult(
            "Kafka", False,
            [f"Cannot reach broker at {broker}"],
            time.monotonic() - start,
        )
    except Exception as exc:
        return CheckResult("Kafka", False, [str(exc)], time.monotonic() - start)

    details.append(f"Broker reachable at {broker}")

    missing = REQUIRED_KAFKA_TOPICS - existing
    if missing:
        details.append(f"Missing topics: {', '.join(sorted(missing))}")
        details.append(f"Run: make kafka-create-topics")
        return CheckResult("Kafka", False, details, time.monotonic() - start)

    details.append(f"Topics present: {', '.join(sorted(REQUIRED_KAFKA_TOPICS))}")
    return CheckResult("Kafka", True, details, time.monotonic() - start)


def check_minio(timeout: int) -> CheckResult:
    details: list[str] = []
    start = time.monotonic()

    try:
        import boto3                        # type: ignore
        from botocore.exceptions import (   # type: ignore
            ClientError, EndpointResolutionError,
        )
        from botocore.config import Config  # type: ignore
    except ImportError:
        return CheckResult(
            "MinIO", False,
            ["boto3 not installed — run: pip install boto3"],
            time.monotonic() - start,
        )

    endpoint = f"http://{CFG['MINIO_HOST']}:{CFG['MINIO_PORT']}"
    try:
        s3 = boto3.client(
            "s3",
            endpoint_url=endpoint,
            aws_access_key_id=CFG["MINIO_ROOT_USER"],
            aws_secret_access_key=CFG["MINIO_ROOT_PASSWORD"],
            config=Config(connect_timeout=timeout, read_timeout=timeout),
        )
        response = s3.list_buckets()
        existing = {b["Name"] for b in response.get("Buckets", [])}
    except Exception as exc:
        return CheckResult(
            "MinIO", False,
            [f"Cannot reach MinIO at {endpoint}: {exc}"],
            time.monotonic() - start,
        )

    details.append(f"MinIO reachable at {endpoint}")

    missing = REQUIRED_MINIO_BUCKETS - existing
    if missing:
        details.append(f"Missing buckets: {', '.join(sorted(missing))}")
        details.append("Run: make minio-setup")
        return CheckResult("MinIO", False, details, time.monotonic() - start)

    details.append(f"Buckets present: {', '.join(sorted(REQUIRED_MINIO_BUCKETS))}")
    return CheckResult("MinIO", True, details, time.monotonic() - start)


def check_postgres(timeout: int) -> CheckResult:
    details: list[str] = []
    start = time.monotonic()

    try:
        import psycopg2  # type: ignore
    except ImportError:
        return CheckResult(
            "PostgreSQL", False,
            ["psycopg2 not installed — run: pip install psycopg2-binary"],
            time.monotonic() - start,
        )

    dsn = (
        f"host={CFG['POSTGRES_HOST']} port={CFG['POSTGRES_PORT']} "
        f"dbname={CFG['POSTGRES_DB']} user={CFG['POSTGRES_USER']} "
        f"password={CFG['POSTGRES_PASSWORD']} "
        f"connect_timeout={timeout}"
    )
    try:
        conn = psycopg2.connect(dsn)
        conn.set_session(readonly=True, autocommit=True)
        cur = conn.cursor()
    except Exception as exc:
        return CheckResult(
            "PostgreSQL", False,
            [f"Connection failed: {exc}"],
            time.monotonic() - start,
        )

    details.append(
        f"Connected to {CFG['POSTGRES_DB']} at "
        f"{CFG['POSTGRES_HOST']}:{CFG['POSTGRES_PORT']}"
    )

    # Check pgvector extension
    try:
        cur.execute("SELECT extname, extversion FROM pg_extension WHERE extname = 'vector';")
        row = cur.fetchone()
        if row:
            details.append(f"pgvector extension installed (version {row[1]})")
        else:
            cur.close()
            conn.close()
            details.append("pgvector extension NOT found")
            details.append(
                "Run: docker exec -it postgres "
                "psql -U lakehouse -d lakehouse -c \"CREATE EXTENSION vector;\""
            )
            return CheckResult("PostgreSQL", False, details, time.monotonic() - start)
    except Exception as exc:
        cur.close()
        conn.close()
        return CheckResult("PostgreSQL", False, [str(exc)], time.monotonic() - start)

    # Check server version
    cur.execute("SELECT version();")
    version_row = cur.fetchone()
    if version_row:
        # Extract short version string
        version_str = version_row[0].split(",")[0]
        details.append(version_str)

    cur.close()
    conn.close()
    return CheckResult("PostgreSQL", True, details, time.monotonic() - start)


def check_redis(timeout: int) -> CheckResult:
    details: list[str] = []
    start = time.monotonic()

    try:
        import redis as redis_lib  # type: ignore
    except ImportError:
        return CheckResult(
            "Redis", False,
            ["redis not installed — run: pip install redis"],
            time.monotonic() - start,
        )

    try:
        client = redis_lib.Redis(
            host=CFG["REDIS_HOST"],
            port=CFG["REDIS_PORT"],
            password=CFG["REDIS_PASSWORD"],
            socket_connect_timeout=timeout,
            socket_timeout=timeout,
            decode_responses=True,
        )
        pong = client.ping()
        if not pong:
            raise RuntimeError("PING returned falsy")
        info = client.info("server")
        version = info.get("redis_version", "unknown")
        details.append(
            f"Connected at {CFG['REDIS_HOST']}:{CFG['REDIS_PORT']}, "
            f"version {version}"
        )
        client.close()
    except Exception as exc:
        return CheckResult(
            "Redis", False,
            [f"Connection failed: {exc}"],
            time.monotonic() - start,
        )

    return CheckResult("Redis", True, details, time.monotonic() - start)


def check_spark(timeout: int) -> CheckResult:
    details: list[str] = []
    start = time.monotonic()

    url = f"http://{CFG['SPARK_HOST']}:{CFG['SPARK_UI_PORT']}"
    try:
        req = urllib.request.Request(url, method="GET")
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            status = resp.status
            body = resp.read().decode("utf-8", errors="replace")
    except Exception as exc:
        return CheckResult(
            "Spark", False,
            [f"Spark UI unreachable at {url}: {exc}"],
            time.monotonic() - start,
        )

    if status != 200:
        return CheckResult(
            "Spark", False,
            [f"Spark UI returned HTTP {status}"],
            time.monotonic() - start,
        )

    details.append(f"Spark UI reachable at {url} (HTTP {status})")

    # Detect at least one worker from the HTML
    worker_count = body.lower().count("worker")
    if worker_count > 0:
        details.append("At least one worker node detected")
    else:
        details.append(f"{YELLOW}Warning: no worker nodes visible in UI{RESET}")

    return CheckResult("Spark", True, details, time.monotonic() - start)


def check_grafana(timeout: int) -> CheckResult:
    details: list[str] = []
    start = time.monotonic()

    url = f"http://{CFG['GRAFANA_HOST']}:{CFG['GRAFANA_PORT']}/api/health"
    try:
        req = urllib.request.Request(url, method="GET")
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            status = resp.status
            import json as _json
            body = _json.loads(resp.read().decode())
    except Exception as exc:
        return CheckResult(
            "Grafana", False,
            [f"Grafana unreachable at {url}: {exc}"],
            time.monotonic() - start,
        )

    if status != 200:
        return CheckResult(
            "Grafana", False,
            [f"Health endpoint returned HTTP {status}"],
            time.monotonic() - start,
        )

    db_state = body.get("database", "unknown")
    details.append(
        f"Grafana healthy at "
        f"{CFG['GRAFANA_HOST']}:{CFG['GRAFANA_PORT']} "
        f"(db: {db_state})"
    )
    return CheckResult("Grafana", True, details, time.monotonic() - start)


# ── Runner ────────────────────────────────────────────────────

CHECKS: list[tuple[str, Callable[[int], CheckResult]]] = [
    ("Kafka",      check_kafka),
    ("MinIO",      check_minio),
    ("PostgreSQL", check_postgres),
    ("Redis",      check_redis),
    ("Spark",      check_spark),
    ("Grafana",    check_grafana),
]


def run_checks(timeout: int, verbose: bool) -> list[CheckResult]:
    results: list[CheckResult] = []

    col_width = max(len(name) for name, _ in CHECKS) + 2

    for name, fn in CHECKS:
        label = f"{name:<{col_width}}"
        sys.stdout.write(f"  {CYAN}◌{RESET}  Checking {label}...")
        sys.stdout.flush()

        result = fn(timeout)
        results.append(result)

        # Overwrite the "Checking..." line
        elapsed = f"{DIM}({result.duration:.2f}s){RESET}"
        if result.passed:
            line = f"\r{_ok(label)}{elapsed}\n"
        else:
            line = f"\r{_fail(label)}{elapsed}\n"

        sys.stdout.write(line)

        if verbose or not result.passed:
            for detail in result.details:
                print(_info(f"   └─ {detail}"))

    return results


def print_summary(results: list[CheckResult]) -> None:
    passed = sum(1 for r in results if r.passed)
    total  = len(results)
    failed = total - passed

    print()
    print(f"{CYAN}{'─' * 50}{RESET}")
    if failed == 0:
        print(
            f"  {BOLD}{GREEN}All {total}/{total} checks passed.{RESET}  "
            f"Your environment is ready."
        )
    else:
        failed_names = [r.service for r in results if not r.passed]
        print(
            f"  {BOLD}{RED}{failed}/{total} checks failed:{RESET}  "
            f"{', '.join(failed_names)}"
        )
        print(f"  {YELLOW}Run 'make up' and wait ~60s, then retry.{RESET}")
    print(f"{CYAN}{'─' * 50}{RESET}")
    print()


# ── Entry point ───────────────────────────────────────────────

def main() -> None:
    parser = argparse.ArgumentParser(
        description="Verify the Agentic Data Lakehouse environment."
    )
    parser.add_argument(
        "--timeout", type=int, default=8,
        help="Connection timeout in seconds per check (default: 8)"
    )
    parser.add_argument(
        "--verbose", "-v", action="store_true",
        help="Show details for passing checks too"
    )
    args = parser.parse_args()

    print()
    print(f"{BOLD}{CYAN}  Agentic Data Lakehouse — Environment Verification{RESET}")
    print(f"{CYAN}  {'─' * 48}{RESET}")
    print()

    results = run_checks(timeout=args.timeout, verbose=args.verbose)
    print_summary(results)

    if any(not r.passed for r in results):
        sys.exit(1)


if __name__ == "__main__":
    main()
