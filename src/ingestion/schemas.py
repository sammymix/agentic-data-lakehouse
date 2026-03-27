"""
schemas.py — Pydantic v2 event schemas for the Agentic Data Lakehouse ingestion layer.

Three core schemas:
    UserEvent     → topic: raw-events
    Transaction   → topic: raw-transactions
    SignalEvent   → topic: raw-signals

KafkaMessage wraps any of the three with routing metadata and provides
serialize_for_kafka() → UTF-8 bytes for direct use by producers.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from decimal import ROUND_DOWN, Decimal
from enum import Enum
from typing import Any, Union
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator


# ── Enumerations ──────────────────────────────────────────────────────────────

class EventType(str, Enum):
    click    = "click"
    view     = "view"
    search   = "search"
    purchase = "purchase"
    signup   = "signup"
    logout   = "logout"


class SignalType(str, Enum):
    sentiment = "sentiment"
    trend     = "trend"
    alert     = "alert"
    metric    = "metric"


# ── Shared config ─────────────────────────────────────────────────────────────

_BASE_CONFIG = ConfigDict(
    use_enum_values=True,       # store "click" not EventType.click
    str_strip_whitespace=True,
    populate_by_name=True,
)


# ── UserEvent ─────────────────────────────────────────────────────────────────

class UserEvent(BaseModel):
    """Clickstream event from web, mobile, or API clients."""

    model_config = _BASE_CONFIG

    user_id:    UUID
    session_id: UUID
    event_type: EventType
    page_url:   str
    timestamp:  datetime
    properties: dict[str, Any] = Field(default_factory=dict)
    source:     str  # validated below to Literal["web", "mobile", "api"]

    @field_validator("timestamp")
    @classmethod
    def timestamp_must_be_utc_and_not_future(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            raise ValueError("timestamp must be timezone-aware (UTC required)")
        v_utc = v.astimezone(timezone.utc)
        if v_utc > datetime.now(timezone.utc):
            raise ValueError(
                f"timestamp {v_utc.isoformat()} is in the future"
            )
        return v_utc

    @field_validator("source")
    @classmethod
    def source_must_be_valid(cls, v: str) -> str:
        allowed = {"web", "mobile", "api"}
        if v not in allowed:
            raise ValueError(f"source must be one of {allowed}, got '{v}'")
        return v

    def serialize_for_kafka(self) -> bytes:
        """Return UTF-8 JSON bytes suitable for a Kafka message value."""
        return self.model_dump_json().encode("utf-8")


# ── Transaction ───────────────────────────────────────────────────────────────

class Transaction(BaseModel):
    """Payment or commerce transaction event."""

    model_config = _BASE_CONFIG

    transaction_id:    UUID
    user_id:           UUID
    amount:            Decimal
    currency:          str
    merchant_id:       str
    merchant_category: str
    timestamp:         datetime
    # is_flagged is an internal risk field — excluded from Kafka serialization
    is_flagged: bool = Field(default=False, exclude=True)

    @field_validator("amount")
    @classmethod
    def amount_must_be_positive_with_two_decimals(cls, v: Decimal) -> Decimal:
        if v <= 0:
            raise ValueError(f"amount must be positive, got {v}")
        # Reject more than 2 decimal places
        quantized = v.quantize(Decimal("0.01"), rounding=ROUND_DOWN)
        if quantized != v:
            raise ValueError(
                f"amount must have at most 2 decimal places, got {v}"
            )
        return v

    @field_validator("currency")
    @classmethod
    def currency_must_be_iso_3_letter(cls, v: str) -> str:
        v = v.strip().upper()
        if len(v) != 3 or not v.isalpha():
            raise ValueError(
                f"currency must be a 3-letter ISO 4217 code (e.g. USD), got '{v}'"
            )
        return v

    @field_validator("timestamp")
    @classmethod
    def timestamp_must_be_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            raise ValueError("timestamp must be timezone-aware (UTC required)")
        return v.astimezone(timezone.utc)

    def serialize_for_kafka(self) -> bytes:
        """Return UTF-8 JSON bytes — is_flagged is excluded (internal field)."""
        return self.model_dump_json(exclude={"is_flagged"}).encode("utf-8")


# ── SignalEvent ───────────────────────────────────────────────────────────────

class SignalEvent(BaseModel):
    """External signal — sentiment score, market trend, system alert, metric."""

    model_config = _BASE_CONFIG

    signal_id:   UUID
    source:      str
    signal_type: SignalType
    value:       float
    timestamp:   datetime
    metadata:    dict[str, Any] = Field(default_factory=dict)

    @field_validator("timestamp")
    @classmethod
    def timestamp_must_be_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            raise ValueError("timestamp must be timezone-aware (UTC required)")
        return v.astimezone(timezone.utc)

    def serialize_for_kafka(self) -> bytes:
        """Return UTF-8 JSON bytes suitable for a Kafka message value."""
        return self.model_dump_json().encode("utf-8")


# ── KafkaMessage wrapper ──────────────────────────────────────────────────────

EventPayload = Union[UserEvent, Transaction, SignalEvent]


class KafkaMessage(BaseModel):
    """
    Envelope that wraps any event payload with routing and versioning metadata.

    Usage:
        msg = KafkaMessage(
            topic="raw-events",
            payload=user_event,
        )
        kafka_producer.produce(topic=msg.topic, value=msg.serialize_for_kafka())
    """

    model_config = ConfigDict(arbitrary_types_allowed=True)

    schema_version: str      = "1.0"
    produced_at:    datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc)
    )
    topic:   str
    payload: EventPayload

    def serialize_for_kafka(self) -> bytes:
        """
        Return UTF-8 JSON bytes with the full envelope.

        The payload is serialized using the payload's own serialize_for_kafka()
        so per-schema exclusion rules (e.g. is_flagged on Transaction) are
        respected automatically.
        """
        payload_bytes = self.payload.serialize_for_kafka()
        payload_dict  = json.loads(payload_bytes)

        envelope = {
            "schema_version": self.schema_version,
            "produced_at":    self.produced_at.isoformat(),
            "topic":          self.topic,
            "payload":        payload_dict,
        }
        return json.dumps(envelope, ensure_ascii=False).encode("utf-8")
