"""
transaction_producer.py — Simulated payment transaction producer for raw-transactions.

Behaviour
---------
* Default rate: 10 msg/sec  (--rate to override)
* Amount distribution: LogNormal(mu=ln(50), sigma=1.2) → median ~$50,
  long right-tail simulates realistic commerce (micro-transactions to
  large purchases).
* Exactly 2 % of transactions are flagged (is_flagged=True).
  Flagging is deterministic: every 50th message is marked, guaranteeing
  a precise 2 % rate over any window.  is_flagged is an internal field
  excluded from the Kafka payload (serialized by the Transaction schema).
* Merchant pool: 500 unique merchant IDs drawn from realistic MCC categories.
* Currency pool: USD (60 %), EUR (20 %), GBP (10 %), CAD (10 %).

Usage
-----
    python -m src.ingestion.producers.transaction_producer
    python -m src.ingestion.producers.transaction_producer --rate 20
"""

from __future__ import annotations

import argparse
import asyncio
import math
import os
import random
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal

from faker import Faker

from src.ingestion.producers.base_producer import BaseProducer, configure_logging
from src.ingestion.schemas import KafkaMessage, Transaction


# ── Merchant pool ─────────────────────────────────────────────────────────────

_MERCHANT_CATEGORIES = [
    "grocery_stores",
    "eating_places_restaurants",
    "service_stations",
    "drug_stores_pharmacies",
    "clothing_stores",
    "electronics_stores",
    "entertainment",
    "airlines",
    "hotels_motels",
    "healthcare",
    "online_retail",
    "home_improvement",
    "auto_parts",
    "fitness_clubs",
    "education",
]

_CURRENCY_POPULATION = ["USD", "EUR", "GBP", "CAD"]
_CURRENCY_WEIGHTS    = [0.60, 0.20, 0.10, 0.10]

_MERCHANT_POOL_SIZE = 500
_USER_POOL_SIZE     = 1_000
_FLAGGED_EVERY      = 50        # 1 / 50 = exactly 2 %


@dataclass(frozen=True)
class _Merchant:
    merchant_id:       str
    merchant_category: str


# ── Producer ──────────────────────────────────────────────────────────────────

class TransactionProducer(BaseProducer):
    """Produces simulated Transaction messages to the raw-transactions Kafka topic."""

    TOPIC = "raw-transactions"

    def __init__(self, bootstrap_servers: str, rate: float) -> None:
        super().__init__(bootstrap_servers=bootstrap_servers, rate=rate)
        self._faker = Faker()
        self._log   = self._log.bind(topic=self.TOPIC)

        # Synthetic user and merchant pools
        self._user_ids: list[uuid.UUID] = [
            uuid.uuid4() for _ in range(_USER_POOL_SIZE)
        ]
        self._merchants: list[_Merchant] = [
            _Merchant(
                merchant_id=str(uuid.uuid4()),
                merchant_category=random.choice(_MERCHANT_CATEGORIES),
            )
            for _ in range(_MERCHANT_POOL_SIZE)
        ]

        # Counter for deterministic 2 % flagging
        self._message_counter: int = 0
        # Running tally of flagged transactions (for stats)
        self._flagged_count:   int = 0

    # ── Helpers ───────────────────────────────────────────────────────────────

    def _generate_amount(self) -> Decimal:
        """
        Draw from LogNormal(mu=ln(50), sigma=1.2).

        mu=ln(50) ≈ 3.912 → median ≈ $50.
        sigma=1.2 produces a realistic long right-tail (occasional large txns).
        Result is clamped to [0.01, 99_999.99] and rounded to 2 dp.
        """
        raw = random.lognormvariate(math.log(50), 1.2)
        raw = max(0.01, min(raw, 99_999.99))
        return Decimal(str(round(raw, 2)))

    def _is_flagged(self) -> bool:
        """Return True exactly once every _FLAGGED_EVERY calls (2 %)."""
        self._message_counter += 1
        if self._message_counter % _FLAGGED_EVERY == 0:
            self._flagged_count += 1
            return True
        return False

    # ── Message factory ───────────────────────────────────────────────────────

    async def _generate_message(self) -> tuple[bytes | None, bytes]:
        user_id  = random.choice(self._user_ids)
        merchant = random.choice(self._merchants)
        amount   = self._generate_amount()
        flagged  = self._is_flagged()
        currency = random.choices(
            _CURRENCY_POPULATION, weights=_CURRENCY_WEIGHTS, k=1
        )[0]

        txn = Transaction(
            transaction_id=uuid.uuid4(),
            user_id=user_id,
            amount=amount,
            currency=currency,
            merchant_id=merchant.merchant_id,
            merchant_category=merchant.merchant_category,
            timestamp=datetime.now(timezone.utc),
            is_flagged=flagged,   # internal only — excluded from Kafka payload
        )

        msg   = KafkaMessage(topic=self.TOPIC, payload=txn)
        key   = str(txn.user_id).encode("utf-8")
        value = msg.serialize_for_kafka()
        return key, value

    # ── Override stats loop to include flagged rate ───────────────────────────

    async def _stats_loop(self) -> None:
        """Extends base stats with fraud-simulation metrics."""
        while self._running:
            await asyncio.sleep(self._STATS_INTERVAL)
            produced = self._stats.messages_produced
            flagged_rate = (
                round(self._flagged_count / self._message_counter * 100, 2)
                if self._message_counter > 0 else 0.0
            )
            self._log.info(
                "producer_stats",
                messages_produced=produced,
                errors=self._stats.errors,
                dlq_sends=self._stats.dlq_sends,
                flagged_count=self._flagged_count,
                flagged_rate_pct=flagged_rate,
                rate_target=self._rate,
                rate_actual=self._stats.actual_rate(),
                uptime_s=round(self._stats.elapsed_seconds()),
            )


# ── CLI ───────────────────────────────────────────────────────────────────────

def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Transaction Kafka producer — simulates payment events.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=10.0,
        help="Messages per second",
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092"),
        help="Kafka bootstrap servers (env: KAFKA_BOOTSTRAP_SERVERS)",
    )
    return parser.parse_args()


def main() -> None:
    args = _parse_args()
    configure_logging()
    producer = TransactionProducer(
        bootstrap_servers=args.bootstrap_servers,
        rate=args.rate,
    )
    asyncio.run(producer.start())


if __name__ == "__main__":
    main()
