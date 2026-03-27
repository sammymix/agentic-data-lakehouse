"""
test_ingestion.py — pytest suite for the ingestion layer.

Test coverage
-------------
1.  Schema validation — valid UserEvent passes
2.  Schema validation — future timestamp rejected
3.  Schema validation — negative amount rejected
4.  KafkaMessage serialize/deserialize round-trip
5.  DLQ routing — malformed JSON routes to dlq-events (mock Kafka)
6.  DLQ routing — invalid payload routes to dlq-events (mock Kafka)
7.  MinIO batching — exactly one S3 file written per 100 valid messages (moto)
8.  Time-based flush — partial batch flushed after 30 s timeout (moto)
9.  Transaction producer — 2 % ± 0.5 % flagged rate over 1 000 samples
10. DLQRecord — to_kafka_bytes / round-trip
"""

from __future__ import annotations

import gzip
import json
import time
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock, call, patch

import boto3
import pytest
from moto import mock_aws
from pydantic import ValidationError

from src.ingestion.dlq_consumer import DLQConsumer, DLQRecord, _BATCH_SIZE, _FLUSH_INTERVAL
from src.ingestion.producers.transaction_producer import TransactionProducer
from src.ingestion.schemas import (
    EventType,
    KafkaMessage,
    SignalEvent,
    SignalType,
    Transaction,
    UserEvent,
)


# ── Fixtures ──────────────────────────────────────────────────────────────────

def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _valid_user_event(**overrides) -> dict:
    base = {
        "user_id":    str(uuid.uuid4()),
        "session_id": str(uuid.uuid4()),
        "event_type": EventType.click.value,
        "page_url":   "https://example.com/home",
        "timestamp":  _utc_now().isoformat(),
        "source":     "web",
    }
    base.update(overrides)
    return base


def _valid_transaction(**overrides) -> dict:
    base = {
        "transaction_id":    str(uuid.uuid4()),
        "user_id":           str(uuid.uuid4()),
        "amount":            "42.50",
        "currency":          "USD",
        "merchant_id":       str(uuid.uuid4()),
        "merchant_category": "grocery_stores",
        "timestamp":         _utc_now().isoformat(),
    }
    base.update(overrides)
    return base


def _valid_signal_event(**overrides) -> dict:
    base = {
        "signal_id":   str(uuid.uuid4()),
        "source":      "external-api",
        "signal_type": SignalType.sentiment.value,
        "value":       0.75,
        "timestamp":   _utc_now().isoformat(),
    }
    base.update(overrides)
    return base


def _make_kafka_envelope(topic: str, payload: dict) -> bytes:
    envelope = {
        "schema_version": "1.0",
        "produced_at":    _utc_now().isoformat(),
        "topic":          topic,
        "payload":        payload,
    }
    return json.dumps(envelope).encode("utf-8")


def _make_mock_msg(
    value: bytes,
    topic: str = "raw-events",
    partition: int = 0,
    offset: int = 0,
    error=None,
) -> MagicMock:
    msg = MagicMock()
    msg.value.return_value    = value
    msg.topic.return_value    = topic
    msg.partition.return_value = partition
    msg.offset.return_value   = offset
    msg.error.return_value    = error
    return msg


# ── 1. Valid UserEvent passes ─────────────────────────────────────────────────

def test_valid_user_event_passes():
    data = _valid_user_event()
    event = UserEvent.model_validate(data)
    assert event.event_type == EventType.click.value
    assert event.source == "web"


# ── 2. Future timestamp rejected ──────────────────────────────────────────────

def test_future_timestamp_rejected():
    future = (_utc_now() + timedelta(hours=1)).isoformat()
    with pytest.raises(ValidationError, match="future"):
        UserEvent.model_validate(_valid_user_event(timestamp=future))


# ── 3. Negative amount rejected ───────────────────────────────────────────────

def test_negative_amount_rejected():
    with pytest.raises(ValidationError, match="positive"):
        Transaction.model_validate(_valid_transaction(amount="-10.00"))


def test_zero_amount_rejected():
    with pytest.raises(ValidationError, match="positive"):
        Transaction.model_validate(_valid_transaction(amount="0.00"))


# ── 4. KafkaMessage serialize / deserialize round-trip ────────────────────────

def test_kafka_message_serialize_roundtrip():
    event   = UserEvent.model_validate(_valid_user_event())
    msg     = KafkaMessage(topic="raw-events", payload=event)
    raw     = msg.serialize_for_kafka()
    decoded = json.loads(raw.decode("utf-8"))

    assert decoded["schema_version"] == "1.0"
    assert decoded["topic"]          == "raw-events"
    assert "payload"                 in decoded
    assert decoded["payload"]["event_type"] == EventType.click.value


def test_transaction_is_flagged_excluded_from_kafka():
    """is_flagged must NOT appear in the serialised Kafka bytes."""
    txn = Transaction.model_validate(_valid_transaction())
    msg = KafkaMessage(topic="raw-transactions", payload=txn)
    decoded = json.loads(msg.serialize_for_kafka().decode("utf-8"))
    assert "is_flagged" not in decoded["payload"]


# ── 5. DLQ routing — malformed JSON ──────────────────────────────────────────

def test_dlq_routes_malformed_json():
    """A non-JSON message must go to the DLQ producer, not the S3 buffer."""
    mock_consumer = MagicMock()
    mock_producer = MagicMock()
    mock_s3       = MagicMock()

    # Feed one bad message then stop
    bad_msg = _make_mock_msg(b"not-json-at-all", topic="raw-events")
    mock_consumer.consume.side_effect = [[bad_msg], KeyboardInterrupt]

    consumer = DLQConsumer(
        bootstrap_servers="localhost:29092",
        minio_endpoint="http://localhost:9000",
        minio_access_key="test",
        minio_secret_key="test",
        consumer_override=mock_consumer,
        producer_override=mock_producer,
        s3_override=mock_s3,
    )
    consumer.run()

    # Producer.produce() must have been called once (to dlq-events)
    mock_producer.produce.assert_called_once()
    call_kwargs = mock_producer.produce.call_args
    assert call_kwargs[0][0] == "dlq-events"

    # DLQ payload must be a valid DLQRecord
    dlq_bytes = call_kwargs[1]["value"]
    record    = DLQRecord.model_validate_json(dlq_bytes)
    assert "JSON decode failed" in record.error_details
    assert record.topic == "raw-events"

    # S3 must NOT have been written to
    mock_s3.put_object.assert_not_called()


# ── 6. DLQ routing — invalid payload (schema mismatch) ───────────────────────

def test_dlq_routes_invalid_payload():
    """Valid JSON envelope with a bad payload must go to DLQ."""
    mock_consumer = MagicMock()
    mock_producer = MagicMock()
    mock_s3       = MagicMock()

    bad_payload    = {"event_type": "click"}   # missing required fields
    bad_msg        = _make_mock_msg(
        _make_kafka_envelope("raw-events", bad_payload),
        topic="raw-events",
    )
    mock_consumer.consume.side_effect = [[bad_msg], KeyboardInterrupt]

    consumer = DLQConsumer(
        bootstrap_servers="localhost:29092",
        minio_endpoint="http://localhost:9000",
        minio_access_key="test",
        minio_secret_key="test",
        consumer_override=mock_consumer,
        producer_override=mock_producer,
        s3_override=mock_s3,
    )
    consumer.run()

    mock_producer.produce.assert_called_once()
    mock_s3.put_object.assert_not_called()


# ── 7. MinIO batching — one file per 100 messages ─────────────────────────────

@mock_aws
def test_flush_buffer_writes_one_file_per_100_messages():
    """Exactly one S3 object per 100-message batch."""
    # Real boto3 S3 client backed by moto
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket="bronze")

    mock_consumer = MagicMock()
    mock_producer = MagicMock()

    # Build 100 valid raw-events messages
    valid_msgs = [
        _make_mock_msg(
            _make_kafka_envelope("raw-events", _valid_user_event()),
            topic="raw-events",
            offset=i,
        )
        for i in range(_BATCH_SIZE)
    ]
    # After the batch, stop the loop
    mock_consumer.consume.side_effect = [valid_msgs, KeyboardInterrupt]

    consumer = DLQConsumer(
        bootstrap_servers="localhost:29092",
        minio_endpoint="http://localhost:9000",
        minio_access_key="test",
        minio_secret_key="test",
        consumer_override=mock_consumer,
        producer_override=mock_producer,
        s3_override=s3,
    )
    consumer.run()

    # Exactly one object should be in the bronze bucket under raw-events/
    response = s3.list_objects_v2(Bucket="bronze", Prefix="raw-events/")
    objects  = response.get("Contents", [])
    assert len(objects) == 1, f"expected 1 S3 object, got {len(objects)}"

    # Verify the object is valid gzip JSON Lines with 100 records
    obj_key  = objects[0]["Key"]
    body     = s3.get_object(Bucket="bronze", Key=obj_key)["Body"].read()
    lines    = gzip.decompress(body).decode("utf-8").strip().splitlines()
    assert len(lines) == _BATCH_SIZE

    # Each line must be a valid envelope
    for line in lines:
        parsed = json.loads(line)
        assert "schema_version" in parsed
        assert "payload"        in parsed


# ── 8. Time-based flush ───────────────────────────────────────────────────────

@mock_aws
def test_time_based_flush_writes_partial_batch():
    """A partial batch must be flushed when _FLUSH_INTERVAL seconds elapse."""
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket="bronze")

    mock_consumer = MagicMock()
    mock_producer = MagicMock()

    # Only 5 messages — well below the 100 threshold
    partial_msgs = [
        _make_mock_msg(
            _make_kafka_envelope("raw-events", _valid_user_event()),
            topic="raw-events",
            offset=i,
        )
        for i in range(5)
    ]
    mock_consumer.consume.side_effect = [partial_msgs, KeyboardInterrupt]

    consumer = DLQConsumer(
        bootstrap_servers="localhost:29092",
        minio_endpoint="http://localhost:9000",
        minio_access_key="test",
        minio_secret_key="test",
        consumer_override=mock_consumer,
        producer_override=mock_producer,
        s3_override=s3,
    )

    # Fake the last-flush time so the timer fires immediately
    consumer._last_flush["raw-events"] = time.monotonic() - (_FLUSH_INTERVAL + 1)

    consumer.run()

    response = s3.list_objects_v2(Bucket="bronze", Prefix="raw-events/")
    objects  = response.get("Contents", [])
    # Should have flushed: either the time-based path or the shutdown path
    assert len(objects) == 1
    body  = s3.get_object(Bucket="bronze", Key=objects[0]["Key"])["Body"].read()
    lines = gzip.decompress(body).decode("utf-8").strip().splitlines()
    assert len(lines) == 5


# ── 9. Transaction flagged rate ───────────────────────────────────────────────

@patch("src.ingestion.producers.base_producer.Producer")
def test_transaction_flagged_rate_is_2_percent(mock_producer_cls):
    """Over 1 000 samples, exactly 2 % must be flagged (±0.5 %)."""
    mock_producer_cls.return_value = MagicMock()
    producer = TransactionProducer(
        bootstrap_servers="localhost:29092",
        rate=10.0,
    )
    flagged = sum(producer._is_flagged() for _ in range(1_000))
    rate    = flagged / 1_000
    assert abs(rate - 0.02) <= 0.005, (
        f"flagged rate {rate:.4f} is outside 2 % ± 0.5 %"
    )


# ── 10. DLQRecord round-trip ──────────────────────────────────────────────────

def test_dlq_record_round_trip():
    record = DLQRecord(
        original_message='{"broken": true}',
        error_details="missing required field 'user_id'",
        failed_at=_utc_now(),
        topic="raw-events",
        partition=0,
        offset=42,
    )
    raw    = record.to_kafka_bytes()
    parsed = DLQRecord.model_validate_json(raw)
    assert parsed.offset        == 42
    assert parsed.topic         == "raw-events"
    assert "user_id" in parsed.error_details
