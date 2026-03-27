"""
dlq_consumer.py — Kafka consumer that routes messages to MinIO bronze layer or DLQ.

Behaviour
---------
* Subscribes to: raw-events, raw-transactions, raw-signals
* Valid messages   → MinIO  s3://bronze/{topic}/{YYYY}/{MM}/{DD}/{HH}/{uuid}.json.gz
  Batched: flush when 100 messages accumulated OR 30 s have elapsed (whichever first).
  Format: newline-delimited JSON (one envelope JSON object per line), gzip-compressed.
* Invalid messages → Kafka topic dlq-events as a DLQRecord JSON envelope.
* Stats logged every 60 seconds via structlog.

Usage
-----
    python -m src.ingestion.dlq_consumer
    python -m src.ingestion.dlq_consumer --bootstrap-servers localhost:29092
"""

from __future__ import annotations

import argparse
import gzip
import io
import json
import os
import signal
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

import boto3
import structlog
from confluent_kafka import Consumer, KafkaException, Message, Producer
from pydantic import BaseModel, ValidationError

from src.ingestion.producers.base_producer import configure_logging
from src.ingestion.schemas import SignalEvent, Transaction, UserEvent


# ── Constants ─────────────────────────────────────────────────────────────────

_TOPICS          = ["raw-events", "raw-transactions", "raw-signals"]
_DLQ_TOPIC       = "dlq-events"
_BATCH_SIZE      = 100     # flush after this many messages per topic
_FLUSH_INTERVAL  = 30.0    # flush after this many seconds even if batch not full
_STATS_INTERVAL  = 60.0    # print stats every N seconds

_SCHEMA_MAP: dict[str, type] = {
    "raw-events":        UserEvent,
    "raw-transactions":  Transaction,
    "raw-signals":       SignalEvent,
}

_BRONZE_BUCKET = "bronze"


# ── DLQ record schema ─────────────────────────────────────────────────────────

class DLQRecord(BaseModel):
    """Payload written to the dlq-events topic for any unprocessable message."""

    original_message: str        # raw bytes decoded as UTF-8 (best-effort)
    error_details:    str
    failed_at:        datetime
    topic:            str
    partition:        int
    offset:           int

    def to_kafka_bytes(self) -> bytes:
        return self.model_dump_json().encode("utf-8")


# ── Stats ─────────────────────────────────────────────────────────────────────

@dataclass
class _ConsumerStats:
    valid_count:  int = 0
    dlq_count:    int = 0
    s3_writes:    int = 0
    errors:       int = 0
    started_at:   float = field(default_factory=time.monotonic)

    def uptime_s(self) -> int:
        return int(time.monotonic() - self.started_at)

    def dlq_rate_pct(self) -> float:
        total = self.valid_count + self.dlq_count
        return round(self.dlq_count / total * 100, 2) if total > 0 else 0.0


# ── Consumer ──────────────────────────────────────────────────────────────────

class DLQConsumer:
    """
    Consume from all raw-* topics, validate, and route to MinIO or DLQ.

    Dependencies (consumer, producer, s3 client) can be injected for testing.
    When omitted they are created from environment variables.
    """

    def __init__(
        self,
        bootstrap_servers: str,
        minio_endpoint:    str,
        minio_access_key:  str,
        minio_secret_key:  str,
        *,
        consumer_override: Consumer | None  = None,
        producer_override: Producer | None  = None,
        s3_override:       Any     | None  = None,
    ) -> None:
        self._log    = structlog.get_logger(self.__class__.__name__)
        self._running = False
        self._stats   = _ConsumerStats()

        # Kafka consumer
        self._consumer: Consumer = consumer_override or Consumer(
            self._build_consumer_config(bootstrap_servers)
        )

        # DLQ producer
        self._producer: Producer = producer_override or Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "acks":              "1",
                "linger.ms":         5,
                "compression.type":  "snappy",
                "log_level":         3,
            }
        )

        # S3 / MinIO client
        self._s3 = s3_override or boto3.client(
            "s3",
            endpoint_url=minio_endpoint,
            aws_access_key_id=minio_access_key,
            aws_secret_access_key=minio_secret_key,
        )

        # Per-topic in-memory batches: topic → list of raw envelope dicts
        self._buffers:     dict[str, list[dict[str, Any]]] = {t: [] for t in _TOPICS}
        self._last_flush:  dict[str, float]                = {t: time.monotonic() for t in _TOPICS}

    # ── Config ────────────────────────────────────────────────────────────────

    @staticmethod
    def _build_consumer_config(bootstrap_servers: str) -> dict[str, Any]:
        return {
            "bootstrap.servers":  bootstrap_servers,
            "group.id":           "dlq-consumer-group",
            "auto.offset.reset":  "earliest",
            "enable.auto.commit": False,
            "log_level":          3,
        }

    # ── Validation ────────────────────────────────────────────────────────────

    def _validate_payload(
        self, raw_bytes: bytes, topic: str
    ) -> dict[str, Any]:
        """
        Parse and validate a Kafka message value.

        Returns the full envelope dict on success.
        Raises ValueError or ValidationError on any problem.
        """
        try:
            envelope = json.loads(raw_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError(f"JSON decode failed: {exc}") from exc

        if not isinstance(envelope, dict):
            raise ValueError("envelope is not a JSON object")

        if "schema_version" not in envelope or "payload" not in envelope:
            raise ValueError(
                f"missing required envelope keys; got {list(envelope.keys())}"
            )

        schema_cls = _SCHEMA_MAP.get(topic)
        if schema_cls is None:
            raise ValueError(f"unknown topic '{topic}'")

        # Raises ValidationError on invalid payload
        schema_cls.model_validate(envelope["payload"])

        return envelope

    # ── S3 flush ──────────────────────────────────────────────────────────────

    def _s3_key(self, topic: str) -> str:
        now = datetime.now(timezone.utc)
        return (
            f"{topic}/"
            f"{now.year:04d}/{now.month:02d}/{now.day:02d}/{now.hour:02d}/"
            f"{uuid.uuid4()}.json.gz"
        )

    def _flush_buffer(self, topic: str) -> None:
        """Write the current buffer for *topic* to MinIO as gzip JSON Lines."""
        records = self._buffers[topic]
        if not records:
            return

        # Serialize as newline-delimited JSON, then gzip
        lines = "\n".join(json.dumps(r, ensure_ascii=False) for r in records)
        buf = io.BytesIO()
        with gzip.GzipFile(fileobj=buf, mode="wb") as gz:
            gz.write(lines.encode("utf-8"))
        buf.seek(0)

        key = self._s3_key(topic)
        try:
            self._s3.put_object(
                Bucket=_BRONZE_BUCKET,
                Key=key,
                Body=buf.read(),
                ContentEncoding="gzip",
                ContentType="application/json",
            )
            self._stats.s3_writes  += 1
            self._stats.valid_count += len(records)
            self._log.info(
                "s3_flush",
                topic=topic,
                records=len(records),
                key=key,
            )
        except Exception as exc:
            self._stats.errors += 1
            self._log.error("s3_flush_failed", topic=topic, error=str(exc))

        # Always clear the buffer and reset the flush timer
        self._buffers[topic].clear()
        self._last_flush[topic] = time.monotonic()

    # ── DLQ send ──────────────────────────────────────────────────────────────

    def _send_to_dlq(self, msg: Message, error_details: str) -> None:
        """Produce a DLQRecord to dlq-events for *msg*."""
        raw = msg.value() or b""
        try:
            original = raw.decode("utf-8")
        except UnicodeDecodeError:
            original = raw.hex()

        record = DLQRecord(
            original_message=original,
            error_details=error_details,
            failed_at=datetime.now(timezone.utc),
            topic=msg.topic() or "",
            partition=msg.partition() if msg.partition() is not None else -1,
            offset=msg.offset()   if msg.offset()    is not None else -1,
        )

        try:
            self._producer.produce(
                _DLQ_TOPIC,
                value=record.to_kafka_bytes(),
                on_delivery=self._dlq_delivery_callback,
            )
            self._producer.poll(0)
            self._stats.dlq_count += 1
        except KafkaException as exc:
            self._stats.errors += 1
            self._log.error("dlq_produce_failed", error=str(exc))

    def _dlq_delivery_callback(self, err: Any, msg: Message) -> None:
        if err is not None:
            self._stats.errors += 1
            self._log.error("dlq_delivery_failed", error=err.str())

    # ── Signal handling ───────────────────────────────────────────────────────

    def _handle_shutdown(self, signum: int, frame: Any) -> None:
        self._log.info("shutdown_signal_received", signum=signum)
        self._running = False

    # ── Stats ─────────────────────────────────────────────────────────────────

    def _print_stats(self) -> None:
        self._log.info(
            "consumer_stats",
            valid_count=self._stats.valid_count,
            dlq_count=self._stats.dlq_count,
            dlq_rate_pct=self._stats.dlq_rate_pct(),
            s3_writes=self._stats.s3_writes,
            errors=self._stats.errors,
            uptime_s=self._stats.uptime_s(),
        )

    # ── Main loop ─────────────────────────────────────────────────────────────

    def run(self) -> None:
        """Start consuming.  Blocks until SIGTERM / SIGINT received."""
        signal.signal(signal.SIGTERM, self._handle_shutdown)
        signal.signal(signal.SIGINT,  self._handle_shutdown)

        self._consumer.subscribe(_TOPICS)
        self._running   = True
        last_stats_time = time.monotonic()

        self._log.info("consumer_starting", topics=_TOPICS)

        try:
            while self._running:
                messages: list[Message] = self._consumer.consume(
                    num_messages=50, timeout=1.0
                )

                for msg in messages:
                    # Transport-level error (e.g., partition EOF)
                    if msg.error() is not None:
                        self._log.warning(
                            "consumer_error",
                            error=msg.error().str(),
                            code=msg.error().code(),
                        )
                        continue

                    topic = msg.topic()

                    try:
                        envelope = self._validate_payload(msg.value() or b"", topic)
                        self._buffers[topic].append(envelope)
                    except (ValueError, ValidationError) as exc:
                        self._send_to_dlq(msg, str(exc))
                        continue

                    # Flush on size threshold
                    if len(self._buffers[topic]) >= _BATCH_SIZE:
                        self._flush_buffer(topic)

                    self._consumer.commit(msg)

                # Time-based flush check for every topic
                now = time.monotonic()
                for topic in _TOPICS:
                    if (
                        self._buffers[topic]
                        and now - self._last_flush[topic] >= _FLUSH_INTERVAL
                    ):
                        self._flush_buffer(topic)

                # Periodic stats
                if time.monotonic() - last_stats_time >= _STATS_INTERVAL:
                    self._print_stats()
                    last_stats_time = time.monotonic()

        finally:
            # Flush remaining buffers
            for topic in _TOPICS:
                self._flush_buffer(topic)

            self._producer.flush(timeout=10)
            self._consumer.close()
            self._print_stats()
            self._log.info("consumer_stopped")


# ── CLI ───────────────────────────────────────────────────────────────────────

def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="DLQ consumer — routes Kafka messages to MinIO or DLQ.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092"),
        help="Kafka bootstrap servers (env: KAFKA_BOOTSTRAP_SERVERS)",
    )
    parser.add_argument(
        "--minio-endpoint",
        default=os.getenv("MINIO_ENDPOINT", "http://localhost:9000"),
        help="MinIO endpoint URL (env: MINIO_ENDPOINT)",
    )
    parser.add_argument(
        "--minio-access-key",
        default=os.getenv("MINIO_ROOT_USER", "minioadmin"),
        help="MinIO access key (env: MINIO_ROOT_USER)",
    )
    parser.add_argument(
        "--minio-secret-key",
        default=os.getenv("MINIO_ROOT_PASSWORD", "minioadmin"),
        help="MinIO secret key (env: MINIO_ROOT_PASSWORD)",
    )
    return parser.parse_args()


def main() -> None:
    args = _parse_args()
    configure_logging()
    consumer = DLQConsumer(
        bootstrap_servers=args.bootstrap_servers,
        minio_endpoint=args.minio_endpoint,
        minio_access_key=args.minio_access_key,
        minio_secret_key=args.minio_secret_key,
    )
    consumer.run()


if __name__ == "__main__":
    main()
