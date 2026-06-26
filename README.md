# MeterFlow

MeterFlow is an event-driven **usage-metering microservice** that models a cloud
consumption platform (the kind of thing that powers usage-based billing). Clients send
usage events — "tenant `acme` used 5 `api_calls`" — to a REST API, which validates them and
publishes them to a message queue. A separate async worker consumes those events, dedupes
them by a client-supplied idempotency key, and aggregates per-tenant, per-metric totals into
DynamoDB using atomic, commutative updates. A REST API then answers "how much has this
tenant consumed?" and "is this tenant over its quota?". It runs entirely locally with **no
cloud account** via LocalStack, but uses **real boto3** throughout, so pointing it at real
AWS is a one-env-var change.

## Architecture

```
                 POST /events                       long-poll (batch of 10)
   client ───────────────────────►  ┌──────────┐  ───────────────────────►  ┌──────────┐
                                     │   API    │      SQS  queue             │  worker  │
   GET /usage, /quota, /metrics ◄──  │ (FastAPI)│  ◄───────────────────────  │ (consumer)│
                 ▲                   └────┬─────┘     (meterflow-events)      └────┬─────┘
                 │ reads                  │ publishes                              │ dedupe + atomic ADD
                 │                        ▼                                        ▼
                 │                  ┌─────────────────────── DynamoDB ──────────────────────┐
                 └──────────────────│  meterflow_rollups        meterflow_processed (TTL)   │
                                    │  (tenant_id, metric)      (event_id -> expires_at)     │
                                    │   total_quantity          dedupe / idempotency keys    │
                                    └────────────────────────────────────────────────────────┘
```

- **API service** (`app/`): validates events, publishes to SQS, returns `202`; serves
  usage/quota/metrics/health reads from DynamoDB.
- **Worker** (`worker/`): long-polls SQS in batches, dedupes by `event_id`, atomically
  aggregates rollups, batch-deletes handled messages.
- **Storage** (DynamoDB): a rollups table and a processed-ids table (TTL-bounded).
- **LocalStack** emulates SQS + DynamoDB; **real boto3** talks to it via `AWS_ENDPOINT_URL`.

## API

| Method | Path | Description |
| --- | --- | --- |
| `POST` | `/events` | Accepts `{tenant_id, metric, quantity, event_id, timestamp?}`, publishes to SQS, returns `202`. `event_id` is the idempotency key. |
| `GET` | `/usage/{tenant_id}?metric=` | Aggregated `{total, last_updated}` for that tenant+metric. |
| `GET` | `/usage/{tenant_id}/quota?metric=&limit=` | `{allowed, current, limit}` — `allowed=false` when over limit. |
| `GET` | `/metrics` | Prometheus text: `events_ingested_total`, `events_processed_total`, `duplicate_events_total`, request-latency histogram. The worker's processed/duplicate counts are persisted in DynamoDB so the API reports them on one endpoint (see design notes). |
| `GET` | `/health` | Liveness check. |

## Run it with docker-compose

```bash
# Builds images and starts: localstack, bootstrap (creates queue+tables), api, worker.
docker compose up --build
```

The `bootstrap` service creates the SQS queue and both DynamoDB tables (idempotently) before
`api` and `worker` start.

### Send a few sample events

```bash
# Two valid events for the same tenant/metric.
curl -s -XPOST localhost:8000/events -H 'content-type: application/json' \
  -d '{"tenant_id":"acme","metric":"api_calls","quantity":10,"event_id":"evt-1","timestamp":"2026-06-26T10:00:00Z"}'

curl -s -XPOST localhost:8000/events -H 'content-type: application/json' \
  -d '{"tenant_id":"acme","metric":"api_calls","quantity":5,"event_id":"evt-2","timestamp":"2026-06-26T09:00:00Z"}'

# A DUPLICATE event_id (evt-1) — must be counted once.
curl -s -XPOST localhost:8000/events -H 'content-type: application/json' \
  -d '{"tenant_id":"acme","metric":"api_calls","quantity":10,"event_id":"evt-1","timestamp":"2026-06-26T10:00:00Z"}'
```

### Watch the worker process them

```bash
docker compose logs -f worker
# look for "event_processed" and "duplicate_skipped" JSON log lines
```

### Query the aggregated total

```bash
curl -s 'localhost:8000/usage/acme?metric=api_calls'
# -> {"tenant_id":"acme","metric":"api_calls","total":15.0,"last_updated":"..."}
#    (10 + 5; the duplicate evt-1 was NOT double-counted)

curl -s 'localhost:8000/usage/acme/quota?metric=api_calls&limit=12'
# -> {"tenant_id":"acme","metric":"api_calls","current":15.0,"limit":12.0,"allowed":false}

curl -s localhost:8000/metrics
```

## Run the tests

Tests use **moto** to mock AWS in-process — no LocalStack or AWS account needed.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
ruff check .
pytest -q
```

## Point at real AWS

No code change required — only env vars (see `.env.example`):

1. Clear the endpoint override: `AWS_ENDPOINT_URL=` (empty).
2. Supply real `AWS_REGION` and credentials (env, profile, or instance role).
3. Run `python -m scripts.bootstrap` once to create the queue/tables, then start the API and
   worker. boto3 now talks to real SQS + DynamoDB.

## Design notes

### Idempotency (exactly-once counting)
`event_id` is a **client-supplied idempotency key**. Before aggregating, the worker performs
a conditional `PutItem` into `meterflow_processed` with
`ConditionExpression="attribute_not_exists(event_id)"`. If the condition fails, the event_id
was already counted: the worker skips aggregation and increments `duplicate_events_total`.
This makes redeliveries (SQS is at-least-once) and client retries safe.

### Out-of-order handling
Aggregation uses an atomic DynamoDB `ADD total_quantity :q` update expression. Addition is
**commutative**, so the final total is independent of the order events are processed in —
there is no read-modify-write and no last-write-wins on the total. `last_updated` simply
records the most recently applied event's timestamp and is informational; the total is the
source of truth.

### Cost-aware design
- **Batched SQS receive** (up to 10 messages per poll) and **batched delete** amortise
  per-request SQS costs.
- **TTL** (`expires_at`) on the processed-ids table auto-expires dedupe records, so that
  table stays cost-bounded instead of growing forever.
- **Idempotent conditional writes** mean duplicates/replays never trigger redundant
  aggregation work.
- DynamoDB tables use **PAY_PER_REQUEST** billing — no idle provisioned capacity.

### Cross-process metrics
The API and worker are separate processes, so an in-memory counter in one is invisible to
the other. `events_ingested_total` and the latency histogram are produced by the API and
kept in-process. `events_processed_total` and `duplicate_events_total` are produced by the
worker and persisted in DynamoDB (an atomic `ADD` under a reserved partition key in the
rollups table — same cheap, commutative mechanism as usage aggregation, no extra table), so
the API's `/metrics` endpoint reports all four counters together.

## Repo layout

```
app/        FastAPI service, config, boto3 factories, storage helpers, metrics, logging
worker/     SQS consumer: dedupe + atomic aggregation
scripts/    bootstrap.py — idempotent queue/table creation + TTL
tests/      pytest suite (moto-mocked AWS)
docker-compose.yml, Dockerfile, .env.example, .github/workflows/ci.yml
```
