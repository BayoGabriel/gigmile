# Payment ingestion + repayment system notes

## Assumptions

- Customers may or may not exist at payment time. The worker will create a customer row with defaults if missing, to avoid dropping payments.
- Ingestion idempotency at API level is best-effort. Correctness is guaranteed at the worker level with database-enforced uniqueness on `payments.transaction_reference`.
- The API and worker run as separate services and scale independently.
- Kafka is configured for at-least-once delivery; idempotent processing ensures correctness under retries and rebalances.

## Architecture overview

- **API service** accepts `POST /payments`, validates payload, rejects non-`COMPLETE`, performs best-effort de-duplication using Redis (optional), publishes to Kafka topic `payments.received` keyed by `customer_id`, and returns `202`.
- **Worker service** consumes `payments.received` as a consumer group, processes each event inside a PostgreSQL transaction, enforces idempotency via a unique constraint on `transaction_reference`, and updates customer balances atomically.

## Kafka topic + partitioning decisions

- Topic: `payments.received`
- Partition key: `customer_id`
- Reasoning:
  - Ordering is guaranteed per partition, therefore per `customer_id`.
  - Horizontal scaling is achieved by adding partitions and scaling consumer replicas in the same group.
  - Using `customer_id` prevents cross-customer hot-spotting from affecting ordering within a customer.

## Idempotency strategy

- **Authoritative**: PostgreSQL uniqueness on `payments.transaction_reference`.
- Worker processing inserts a `payments` row and updates `customers` in the same transaction. If the insert fails with a unique violation, the worker treats it as already-processed and commits.
- **Best-effort at ingestion**: Redis `SET NX` on `ingest:<transaction_reference>` with TTL. If the key exists, the API returns `202` without producing, reducing Kafka/DB load.

## Concurrency + consistency

- Each consumed payment is processed in a single DB transaction with:
  - `INSERT INTO payments ... ON CONFLICT DO NOTHING` (or error-handled unique insert)
  - `UPDATE customers SET amount_paid = amount_paid + $amount, outstanding_balance = GREATEST(outstanding_balance - $amount, 0)`
- Partitioning by `customer_id` ensures that for a single customer, events are processed in order by a single consumer instance at a time within the same consumer group.
- Even if duplicates or reprocessing occurs, the unique constraint ensures no double-credit.

## Failure handling, retries, DLQ

- The worker uses at-least-once processing.
- On transient errors, the worker retries with exponential backoff in-process.
- After `WORKER_MAX_RETRIES`, the message is published to `payments.received.dlq` with the last error attached in headers and the original payload preserved.
- Offsets are committed only after successful processing or after DLQ publish succeeds.

## Performance + scaling considerations

- API:
  - No database writes in request lifecycle.
  - Kafka producer uses batching + compression.
  - Redis de-dup reduces duplicate traffic.
- Worker:
  - Consumer runs with controlled concurrency per partition; scaling is done by increasing partitions and adding worker replicas.
  - PostgreSQL connection pooling configured for high throughput.
- Database:
  - Indexes on `payments(transaction_reference)` unique, and `payments(customer_id, transaction_date)` for query patterns.

## Observability

- Structured JSON logs (pino).
- Metrics via Prometheus endpoint `/metrics` (API + worker) covering:
  - request counts/latency
  - Kafka produce/consume counts
  - processing latency
  - failures + DLQ count
- Health endpoints:
  - `/healthz` liveness
  - `/readyz` readiness (Kafka + DB + Redis connectivity)
- Kafka consumer lag should be monitored using broker tooling (e.g., Burrow, Confluent Control Center) or Prometheus exporters.

## Security + validation

- Strict schema validation (Zod).
- Only `payment_status=COMPLETE` accepted.
- Payloads with invalid date/amount/reference rejected with 400.
- Optional API rate limiting using Redis-backed token bucket.

## Local setup

1. Copy env:
   - `copy .env.example .env`
2. Start everything:
   - `docker compose up --build`
3. API:
   - `POST http://localhost:3000/payments`
4. Metrics:
   - `GET http://localhost:3000/metrics`

## Testing

- Unit tests:
  - Payload validation
  - Producer publish logic (mock Kafka)
  - Worker idempotency logic (mock DB layer)
- Integration tests (recommended):
  - Bring up Docker Compose, run migrations, produce messages, and assert balances.
- Concurrent/idempotency testing:
  - Send the same `transaction_reference` many times concurrently and assert only one payment row exists and balance updates once.

## Load testing approach

- Use k6 or artillery to drive `POST /payments` at 1,600+ RPS.
- Validate:
  - API stays under low p95 latency and returns `202`.
  - Kafka lag remains bounded.
  - Worker throughput matches ingress.
  - Postgres CPU/IO and connection pool saturation remain within limits.

## Tradeoffs

- In-process retry/backoff is simple and fast, but does not provide delayed retries across restarts. For production, consider adding a dedicated retry topic and a delayed reprocessor.
- Best-effort Redis ingestion de-dup is an optimization, not a correctness mechanism.
