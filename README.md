# Payments Platform

## Prerequisites

- Node.js 20+
- Docker Desktop

## Local run

1. Create env file:

- Copy `.env.example` to `.env`

2. Start stack:

- `docker compose up --build`

## API

- Endpoint: `POST http://localhost:3000/payments`

Example payload:

```json
{
  "customer_id": "GIGXXXXX",
  "payment_status": "COMPLETE",
  "transaction_amount": "10000",
  "transaction_date": "2025-11-07 14:54:16",
  "transaction_reference": "VPAY25110713542114478761522000"
}
```

## Health + metrics

- API:
  - `GET /healthz`
  - `GET /readyz`
  - `GET /metrics`

- Worker:
  - `GET http://localhost:3100/healthz`
  - `GET http://localhost:3100/readyz`
  - `GET http://localhost:3100/metrics`
