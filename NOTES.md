# Payment Ingestion + Repayment System Architecture

## System Overview

This system processes payment events through an API → Kafka → Worker → PostgreSQL pipeline. It is designed for high-throughput ingestion with at-least-once delivery semantics and idempotent processing at the database layer.

* **API Service**: Receives payment events, validates them, performs best-effort deduplication, and publishes to Kafka.
* **Worker Service**: Consumes events from Kafka, processes them inside database transactions, and updates customer balances.
* **Kafka**: Acts as the event backbone with at-least-once delivery guarantees.
* **PostgreSQL**: Source of truth for payments and customer balances.

---

## Core Assumptions

* Customers may not exist at the time of payment ingestion. The worker creates a customer record with default values if missing.
* API-level idempotency is best-effort only; correctness is enforced at the database level.
* Kafka operates in at-least-once mode; duplicates are expected and handled safely downstream.
* The system is designed for horizontal scaling via Kafka partitions and worker replicas.

---

## Data Flow

### 1. API Service (`POST /payments`)

* Validates incoming payload.
* Rejects payments where `payment_status !== COMPLETE`.
* Performs optional Redis-based deduplication using:

  * `SET NX ingest:<transaction_reference>`
* Publishes valid events to Kafka topic: `payments.received`
* Message key: `customer_id`
* Returns `202 Accepted` regardless of downstream processing state.

---

### 2. Kafka Layer

* Topic: `payments.received`
* Partition key: `customer_id`
* Ensures ordering per customer via partition affinity.
* Enables horizontal scaling of consumers.

---

### 3. Worker Service

* Consumes `payments.received` as part of a consumer group.
* Processes each event inside a PostgreSQL transaction.
* Updates:

  * `payments` table
  * `customers` table balance fields
* Ensures idempotency via:

  * Unique constraint on `payments.transaction_reference`

If a duplicate transaction is encountered, it is safely ignored.

---

## Idempotency Strategy

Correctness is guaranteed through the database.

### Primary Mechanism

* `UNIQUE(transaction_reference)` constraint on `payments`

### Worker Behavior

* Insert payment record inside a transaction.
* If conflict occurs, treat as already processed.
* Prevent double updates to customer balances.

### API Optimization (Best Effort Only)

* Redis `SET NX ingest:<transaction_reference>` with TTL.
* Prevents duplicate event publishing in normal conditions.

---

## Consistency Model

* System is **at-least-once delivery**.
* Duplicate events are expected.
* Exactly-once semantics are not guaranteed.
* Correctness is enforced via:

  * database constraints
  * transactional worker processing

---

## Failure Handling

### Worker

* Retries transient failures using exponential backoff (in-process).
* After max retries:

  * Event is published to `payments.received.dlq`.
  * Original payload is preserved.
* Kafka offset is committed only after:

  * successful processing OR
  * successful DLQ publishing

---

## Kafka Design Decisions

* Partition key: `customer_id`

### Guarantees

* Per-customer ordering.
* Single consumer processing per partition at a time.

### Scaling

* Increase partitions + worker replicas for throughput.

---

## Database Design

* Primary table: `payments`
* Unique constraint: `transaction_reference`

### Transactional Updates

* Payment insert and customer update occur in a single transaction.

### Customer Fields Updated

* `amount_paid`
* `outstanding_balance`

### Indexes

* `payments(transaction_reference)` (unique)
* `payments(customer_id, transaction_date)`

---

## Concurrency Model

* Each Kafka message is processed inside a single DB transaction.
* Kafka partitioning ensures per-customer ordering.
* Worker guarantees atomicity of payment + balance update.

---

## Performance Considerations

### API

* No database writes during request lifecycle.
* Kafka producer used for async ingestion.
* Redis reduces duplicate traffic.

### Worker

* Consumer group scaling via partitions.
* Controlled concurrency per partition.
* PostgreSQL connection pooling used for throughput.

### Database

* Primary scalability constraint under high write load.

---

## Observability

* Structured JSON logs (pino).
* Metrics exposed via `/metrics`:

  * request counts
  * Kafka produce/consume rates
  * processing latency
  * failure and DLQ counts

### Health Endpoints

* `/healthz` → liveness
* `/readyz` → readiness checks for dependencies

Kafka lag is monitored externally via broker tooling or exporters.

---

## Security & Validation

* Strict schema validation using Zod.
* Only `COMPLETE` payments are processed.
* Invalid payloads return `400`.
* Optional Redis-based rate limiting (token bucket approach).

---

## Local Setup

1. Copy environment variables:

   ```bash
   cp .env.example .env
   ```

2. Start system:

   ```bash
   docker compose up --build
   ```

3. Test API:

   * `POST /payments`

4. Metrics:

   * `GET /metrics`

---

## Testing Strategy

### Unit Tests

* Payload validation
* Kafka producer logic (mocked)
* Worker idempotency logic

### Integration Tests

* Full Docker Compose environment
* Migrations + Kafka + DB flow validation

### Concurrency Tests

* Send identical `transaction_reference` concurrently.
* Verify:

  * Single DB row created
  * Single balance update applied

---

## Load Testing

* Tools: k6 or artillery
* Target: 1,600+ RPS on `/payments`

### Validation Metrics

* Stable API latency (p95)
* Kafka lag bounded
* Worker throughput matches ingestion rate
* Postgres resource stability

---

## Tradeoffs

* In-process retry logic does not persist across restarts.
* Redis deduplication is an optimization, not a correctness guarantee.
* System prioritizes correctness and stability over exactly-once delivery semantics.
