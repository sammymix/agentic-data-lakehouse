"""
user_event_producer.py — Simulated clickstream producer for the raw-events topic.

Behaviour
---------
* Default rate: 100 msg/sec  (--rate to override)
* Maintains a pool of 50 concurrent sessions drawn from 200 synthetic users.
  Each session lasts between 2 and 15 minutes; expired sessions are replaced
  transparently.
* Event-type distribution matches a realistic e-commerce funnel:

      click     60 %
      view      20 %
      search    10 %
      purchase   8 %
      signup     2 %

Usage
-----
    python -m src.ingestion.producers.user_event_producer
    python -m src.ingestion.producers.user_event_producer --rate 50
"""

from __future__ import annotations

import argparse
import asyncio
import os
import random
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from faker import Faker

from src.ingestion.producers.base_producer import BaseProducer, configure_logging
from src.ingestion.schemas import EventType, KafkaMessage, UserEvent


# ── Session pool ──────────────────────────────────────────────────────────────

@dataclass
class _Session:
    user_id:    uuid.UUID
    session_id: uuid.UUID
    expires_at: datetime


_EVENT_POPULATION = [
    EventType.click,
    EventType.view,
    EventType.search,
    EventType.purchase,
    EventType.signup,
]
_EVENT_WEIGHTS = [0.60, 0.20, 0.10, 0.08, 0.02]

_SOURCE_POPULATION = ["web", "mobile", "api"]
_SOURCE_WEIGHTS    = [0.55, 0.35, 0.10]

# Pool dimensions
_USER_POOL_SIZE    = 200
_SESSION_POOL_SIZE = 50


# ── Producer ──────────────────────────────────────────────────────────────────

class UserEventProducer(BaseProducer):
    """Produces simulated UserEvent messages to the raw-events Kafka topic."""

    TOPIC = "raw-events"

    def __init__(self, bootstrap_servers: str, rate: float) -> None:
        super().__init__(bootstrap_servers=bootstrap_servers, rate=rate)
        self._faker   = Faker()
        self._log     = self._log.bind(topic=self.TOPIC)

        # Stable synthetic user pool
        self._user_ids: list[uuid.UUID] = [
            uuid.uuid4() for _ in range(_USER_POOL_SIZE)
        ]

        # Active session pool: start with _SESSION_POOL_SIZE live sessions
        self._sessions: list[_Session] = [
            self._new_session(uid)
            for uid in random.sample(self._user_ids, _SESSION_POOL_SIZE)
        ]

    # ── Session helpers ───────────────────────────────────────────────────────

    def _new_session(self, user_id: uuid.UUID) -> _Session:
        duration_minutes = random.uniform(2.0, 15.0)
        return _Session(
            user_id=user_id,
            session_id=uuid.uuid4(),
            expires_at=datetime.now(timezone.utc) + timedelta(minutes=duration_minutes),
        )

    def _pick_session(self) -> _Session:
        """Return a random active session, refreshing expired ones on the fly."""
        idx     = random.randrange(len(self._sessions))
        session = self._sessions[idx]
        if datetime.now(timezone.utc) >= session.expires_at:
            new_user               = random.choice(self._user_ids)
            self._sessions[idx]    = self._new_session(new_user)
            session                = self._sessions[idx]
        return session

    # ── Message factory ───────────────────────────────────────────────────────

    async def _generate_message(self) -> tuple[bytes | None, bytes]:
        session = self._pick_session()
        now     = datetime.now(timezone.utc)

        event_type: str = random.choices(
            _EVENT_POPULATION, weights=_EVENT_WEIGHTS, k=1
        )[0].value

        source: str = random.choices(
            _SOURCE_POPULATION, weights=_SOURCE_WEIGHTS, k=1
        )[0]

        properties: dict[str, Any] = {}
        if event_type == EventType.search.value:
            properties["query"] = self._faker.catch_phrase()
        elif event_type == EventType.purchase.value:
            properties["order_id"]  = str(uuid.uuid4())
            properties["item_count"] = random.randint(1, 6)
        elif event_type == EventType.signup.value:
            properties["referral_source"] = random.choice(
                ["organic", "email", "paid_ads", "referral"]
            )

        event = UserEvent(
            user_id=session.user_id,
            session_id=session.session_id,
            event_type=event_type,
            page_url=self._faker.uri(),
            timestamp=now,
            properties=properties,
            source=source,
        )

        msg   = KafkaMessage(topic=self.TOPIC, payload=event)
        key   = str(event.user_id).encode("utf-8")
        value = msg.serialize_for_kafka()
        return key, value


# ── CLI ───────────────────────────────────────────────────────────────────────

def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="UserEvent Kafka producer — simulates website clickstream traffic.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=100.0,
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
    producer = UserEventProducer(
        bootstrap_servers=args.bootstrap_servers,
        rate=args.rate,
    )
    asyncio.run(producer.start())


if __name__ == "__main__":
    main()
