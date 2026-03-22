# Phase 1 — Kafka + S3 + REST Ingestion

> **Goal:** Three ingestion pipelines — Kafka for real-time events, S3/MinIO for file drops, and REST API polling — all writing raw data to the bronze layer.
> **Duration:** Weeks 1–2

---

## ✅ Checklist

- [ ] Pydantic schemas for UserEvent, Transaction, and SignalEvent
- [ ] Kafka producer for UserEvent (simulated clickstream, 100 msg/sec)
- [ ] Kafka producer for Transaction (2% fraud rate simulation)
- [ ] Dead-letter queue (DLQ) consumer for malformed messages
- [ ] S3/MinIO connector that monitors a bucket and moves files to bronze layer
- [ ] REST API poller that hits a mock external API and publishes to Kafka
- [ ] Schema registry integration (Avro or JSON Schema)
- [ ] Unit tests for all producers and the DLQ consumer

---

## 📖 Read First

- **Kafka: The Definitive Guide** — Chapters 1–4
- **Confluent Kafka 101** YouTube series — all 10 videos (watch while coding)
- LangGraph is not involved yet — focus entirely on data movement

---

## 🧠 Concepts to Understand Before Coding

**Why Kafka?**  
Kafka is a distributed log. Producers write messages; consumers read them at their own pace. This decoupling is what lets the ingestion layer scale independently from the processing layer.

**Why a dead-letter queue (DLQ)?**  
Malformed messages should never block the main pipeline. They go to a separate topic where you can inspect, fix, and replay them.

**Why Pydantic for schemas?**  
Pydantic validates every message before it enters the system. A bad record caught at ingestion costs milliseconds. A bad record discovered in a dbt model costs hours.

---

## 🤖 Claude Code Prompts — Phase 1

### Prompt P1-1 — Event Schemas

```
Create Pydantic v2 schemas in src/ingestion/schemas.py for a data lakehouse ingestion layer.

Three schemas:

1. UserEvent:
   - user_id: UUID
   - session_id: UUID  
   - event_type: Enum (click, view, search, purchase, signup, logout)
   - page_url: str
   - timestamp: datetime (must be UTC, reject future timestamps with a validator)
   - properties: dict[str, Any] (optional metadata)
   - source: Literal["web", "mobile", "api"]

2. Transaction:
   - transaction_id: UUID
   - user_id: UUID
   - amount: Decimal (must be positive, max 2 decimal places)
   - currency: str (3-letter ISO code)
   - merchant_id: str
   - merchant_category: str
   - timestamp: datetime (UTC)
   - is_flagged: bool = False (internal field, excluded from serialization to Kafka)

3. SignalEvent:
   - signal_id: UUID
   - source: str
   - signal_type: Enum (sentiment, trend, alert, metric)
   - value: float
   - timestamp: datetime (UTC)
   - metadata: dict[str, Any]

Add a KafkaMessage wrapper schema that wraps any of the three with: schema_version (str), produced_at (datetime), topic (str).

Include a serialize_for_kafka() method on each schema that returns UTF-8 bytes.
```

---

### Prompt P1-2 — Kafka Producers

```
Create three asyncio Kafka producers in src/ingestion/producers/ using confluent-kafka-python.

File structure:
- base_producer.py: abstract base class with connection, retry logic (exponential backoff, max 5 retries), and a produce() method that serializes with the KafkaMessage wrapper
- user_event_producer.py: generates realistic UserEvents using Faker at 100 msg/sec. Simulate a realistic distribution: 60% clicks, 20% views, 10% searches, 8% purchases, 2% signups. Sessions last 2–15 minutes.
- transaction_producer.py: generates Transactions. Normal amounts follow LogNormal(mean=50, sigma=1.2). Exactly 2% of transactions should be flagged. Merchants drawn from a pool of 500 IDs.
- signal_producer.py: polls a mock REST endpoint (httpbin.org/json or similar) every 10 seconds, transforms the response into a SignalEvent, publishes to raw-signals topic.

Each producer should:
- Accept a --rate flag to override default message rate
- Log to stdout with structured JSON logs (using structlog)
- Gracefully handle SIGTERM for clean shutdown
- Track and print messages_produced, errors, dlq_sends counters every 30 seconds
```

---

### Prompt P1-3 — Dead-Letter Queue Consumer

```
Create a DLQ consumer in src/ingestion/dlq_consumer.py.

This consumer reads from the raw-events, raw-transactions, and raw-signals Kafka topics.
For each message it:
1. Attempts to deserialize and validate against the appropriate Pydantic schema
2. If valid: writes to MinIO bucket 'bronze' at path /{topic}/{YYYY}/{MM}/{DD}/{HH}/{message_id}.json
3. If invalid: writes to the dlq-events topic with a DLQRecord containing: original_message, error_details, failed_at, topic, partition, offset

The MinIO writer should:
- Batch messages and write in groups of 100 or every 30 seconds (whichever comes first)
- Use snappy compression for the batch file
- Return the S3 path written

Add a DLQ dashboard print function that shows every 60 seconds: valid_count, dlq_count, dlq_rate_%, last_error.
```

---

### Prompt P1-4 — Tests

```
Write pytest tests in tests/test_ingestion.py for the ingestion layer.

Test cases:
1. Schema validation: valid UserEvent passes, future timestamp rejected, negative amount rejected, invalid event_type rejected
2. serialize_for_kafka() produces valid UTF-8 bytes that round-trip correctly
3. DLQ consumer correctly routes a malformed message to dlq topic (mock Kafka)
4. MinIO writer batches 100 messages and writes exactly one file (mock MinIO with moto)
5. Transaction producer generates ~2% flagged transactions over 1000 samples (statistical test, allow ±0.5%)

Use pytest-asyncio for async tests. Mock all external services with unittest.mock and moto for S3/MinIO.
```

---

### Prompt P1-5 — Ingestion README

```
Write src/ingestion/README.md documenting the ingestion layer.

Include:
- Architecture diagram (ASCII) showing producers → Kafka topics → DLQ consumer → MinIO bronze layer
- How to run each producer locally: python -m src.ingestion.producers.user_event_producer --rate 50
- How to run the DLQ consumer
- The Kafka topic schema table (topic name, schema, partition key, retention policy)
- How to check the DLQ: Redpanda Console screenshot description + kafka-console-consumer command
- Environment variables required
- How to run tests: pytest tests/test_ingestion.py -v
```

---

## 🔍 Verification

```bash
# Terminal 1: start producers
python -m src.ingestion.producers.user_event_producer &
python -m src.ingestion.producers.transaction_producer &

# Terminal 2: start DLQ consumer
python -m src.ingestion.dlq_consumer

# Check Redpanda Console at http://localhost:8080
# You should see messages flowing into raw-events and raw-transactions

# Check MinIO at http://localhost:9001
# bronze/ bucket should show JSON files appearing under the topic folders

# Run tests
pytest tests/test_ingestion.py -v
```

---

## 📝 Commit Checkpoint

```bash
git add src/ingestion/ tests/test_ingestion.py
git commit -m "phase-1: ingestion layer — Kafka producers + DLQ consumer + MinIO bronze sink"
git push origin main
```

---

**← [Phase 0](./phase-0-setup.md)** | **[Phase 2 →](./phase-2-delta-lake.md)**
