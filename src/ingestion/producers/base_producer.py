"""
base_producer.py — Abstract base class for all Kafka producers.

Provides:
  - confluent-kafka Producer setup from environment variables
  - Exponential backoff retry on BufferError (max 5 attempts)
  - Async delivery callback tracking (messages_produced / errors / dlq_sends)
  - 30-second stats loop (structlog JSON)
  - Graceful SIGTERM / SIGINT shutdown
  - Rate-limited main loop driven by subclass._generate_message()

Subclasses must implement:
  _generate_message() -> tuple[bytes | None, bytes]   # (key, value)
  TOPIC: str                                          # class-level constant
"""

from __future__ import annotations

import asyncio
import os
import signal
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

import structlog
from confluent_kafka import KafkaError, KafkaException, Message, Producer


# ── Logging ───────────────────────────────────────────────────────────────────

def configure_logging() -> None:
    """Configure structlog for JSON output to stdout."""
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.stdlib.add_log_level,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            structlog.processors.StackInfoRenderer(),
            structlog.processors.ExceptionRenderer(),
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.BoundLogger,
        context_class=dict,
        logger_factory=structlog.PrintLoggerFactory(),
        cache_logger_on_first_use=True,
    )


# ── Stats ─────────────────────────────────────────────────────────────────────

@dataclass
class _Stats:
    messages_produced: int = 0
    errors:            int = 0
    dlq_sends:         int = 0          # messages dropped after all retries
    started_at: datetime = field(
        default_factory=lambda: datetime.now(timezone.utc)
    )

    def elapsed_seconds(self) -> float:
        return (datetime.now(timezone.utc) - self.started_at).total_seconds()

    def actual_rate(self) -> float:
        secs = self.elapsed_seconds()
        return round(self.messages_produced / secs, 2) if secs > 0 else 0.0


# ── Base producer ─────────────────────────────────────────────────────────────

class BaseProducer(ABC):
    """
    Abstract async Kafka producer.

    Usage:
        producer = ConcreteProducer(bootstrap_servers="localhost:29092", rate=100.0)
        asyncio.run(producer.start())
    """

    #: Subclasses set this at the class level.
    TOPIC: str = ""

    _MAX_RETRIES:    int   = 5
    _BASE_BACKOFF:   float = 0.1   # seconds
    _MAX_BACKOFF:    float = 30.0  # seconds
    _STATS_INTERVAL: int   = 30    # seconds

    def __init__(self, bootstrap_servers: str, rate: float) -> None:
        self._rate             = rate
        self._running          = False
        self._stats            = _Stats()
        self._log: Any         = structlog.get_logger(self.__class__.__name__)
        self._producer         = Producer(self._build_config(bootstrap_servers))

    # ── Kafka config ──────────────────────────────────────────────────────────

    @staticmethod
    def _build_config(bootstrap_servers: str) -> dict[str, Any]:
        return {
            "bootstrap.servers": bootstrap_servers,
            "acks":              "1",
            "linger.ms":         5,
            "batch.size":        16_384,
            "compression.type":  "snappy",
            # Reduce noise from internal librdkafka logs
            "log_level":         3,
        }

    # ── Delivery callback ─────────────────────────────────────────────────────

    def _delivery_callback(self, err: KafkaError | None, msg: Message) -> None:
        """Called by librdkafka in the poll() thread for every produced message."""
        if err is not None:
            self._stats.errors += 1
            self._log.error(
                "delivery_failed",
                topic=msg.topic(),
                partition=msg.partition(),
                offset=msg.offset(),
                error=err.str(),
                error_code=err.code(),
            )
        else:
            self._stats.messages_produced += 1

    # ── Produce with retry ────────────────────────────────────────────────────

    async def _produce_with_retry(
        self, key: bytes | None, value: bytes
    ) -> None:
        """
        Enqueue a message, retrying up to _MAX_RETRIES times on BufferError
        (queue full) with exponential backoff.

        After all retries fail the message is discarded and dlq_sends
        is incremented (a downstream DLQ consumer handles malformed messages).
        """
        backoff = self._BASE_BACKOFF
        last_exc: Exception | None = None

        for attempt in range(self._MAX_RETRIES + 1):
            try:
                self._producer.produce(
                    self.TOPIC,
                    key=key,
                    value=value,
                    on_delivery=self._delivery_callback,
                )
                # Non-blocking poll to trigger pending callbacks.
                self._producer.poll(0)
                return
            except BufferError as exc:
                last_exc = exc
                self._log.warning(
                    "buffer_full_retrying",
                    attempt=attempt + 1,
                    max_retries=self._MAX_RETRIES,
                    backoff_s=round(backoff, 2),
                )
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, self._MAX_BACKOFF)
            except KafkaException as exc:
                last_exc = exc
                self._log.warning(
                    "kafka_error_retrying",
                    attempt=attempt + 1,
                    error=str(exc),
                    backoff_s=round(backoff, 2),
                )
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, self._MAX_BACKOFF)

        # All retries exhausted — count as a DLQ candidate.
        self._stats.dlq_sends += 1
        self._log.error(
            "produce_dropped_after_retries",
            retries=self._MAX_RETRIES,
            error=str(last_exc),
        )

    # ── Abstract message factory ──────────────────────────────────────────────

    @abstractmethod
    async def _generate_message(self) -> tuple[bytes | None, bytes]:
        """
        Build the next Kafka message.

        Returns:
            (key, value) as raw bytes.  key may be None.
        """

    # ── Stats loop ────────────────────────────────────────────────────────────

    async def _stats_loop(self) -> None:
        """Background task: log a stats summary every _STATS_INTERVAL seconds."""
        while self._running:
            await asyncio.sleep(self._STATS_INTERVAL)
            self._log.info(
                "producer_stats",
                messages_produced=self._stats.messages_produced,
                errors=self._stats.errors,
                dlq_sends=self._stats.dlq_sends,
                rate_target=self._rate,
                rate_actual=self._stats.actual_rate(),
                uptime_s=round(self._stats.elapsed_seconds()),
            )

    # ── Signal handling ───────────────────────────────────────────────────────

    def _handle_shutdown(self) -> None:
        self._log.info("shutdown_signal_received")
        self._running = False

    def _setup_signal_handlers(self) -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, self._handle_shutdown)

    # ── Main loop ─────────────────────────────────────────────────────────────

    async def _run_loop(self) -> None:
        """Rate-limited produce loop: calls _generate_message() at self._rate/sec."""
        interval = 1.0 / self._rate

        while self._running:
            tick = asyncio.get_event_loop().time()

            try:
                key, value = await self._generate_message()
                await self._produce_with_retry(key=key, value=value)
            except Exception as exc:           # pragma: no cover
                self._stats.errors += 1
                self._log.error("unexpected_error", error=str(exc), exc_info=True)

            elapsed = asyncio.get_event_loop().time() - tick
            await asyncio.sleep(max(0.0, interval - elapsed))

    # ── Entry point ───────────────────────────────────────────────────────────

    async def start(self) -> None:
        """
        Start the producer.  Blocks until SIGTERM / SIGINT is received.

        Sets up signal handlers, launches the stats background task,
        then runs the produce loop.  Flushes pending messages on exit.
        """
        self._running = True
        self._setup_signal_handlers()

        self._log.info(
            "producer_starting",
            topic=self.TOPIC,
            rate_target=self._rate,
        )

        stats_task = asyncio.create_task(self._stats_loop())

        try:
            await self._run_loop()
        finally:
            stats_task.cancel()
            # Flush remaining messages (blocking — run in executor so we
            # don't block the event loop during shutdown).
            loop = asyncio.get_event_loop()
            await loop.run_in_executor(
                None, lambda: self._producer.flush(timeout=10)
            )
            self._log.info(
                "producer_stopped",
                messages_produced=self._stats.messages_produced,
                errors=self._stats.errors,
                dlq_sends=self._stats.dlq_sends,
                uptime_s=round(self._stats.elapsed_seconds()),
            )
