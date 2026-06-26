"""FastAPI service: ingest events, query usage, check quotas, expose metrics."""

from __future__ import annotations

import json
import logging
import time

from fastapi import FastAPI, Query, Request, Response

from app.aws import dynamodb_resource, get_queue_url, sqs_client
from app.config import load_settings
from app.logging_config import setup_logging
from app.metrics import METRICS
from app.models import EventIn, QuotaOut, UsageOut
from app.storage import get_usage, read_counters

setup_logging()
logger = logging.getLogger("meterflow.api")

settings = load_settings()
app = FastAPI(title="MeterFlow", description="Event-driven usage metering service")


@app.middleware("http")
async def latency_middleware(request: Request, call_next):
    """Observe request latency for the Prometheus histogram + structured access log."""
    start = time.perf_counter()
    response = await call_next(request)
    elapsed = time.perf_counter() - start
    METRICS.observe_latency(elapsed)
    logger.info(
        "request",
        extra={
            "method": request.method,
            "path": request.url.path,
            "status": response.status_code,
            "latency_ms": round(elapsed * 1000, 2),
        },
    )
    return response


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


@app.post("/events", status_code=202)
def post_event(event: EventIn) -> dict:
    """Validate the event and publish it to SQS. Returns 202 (accepted, async-processed)."""
    queue_url = get_queue_url(settings)
    # event_id is the SQS dedupe/idempotency key; the worker enforces exactly-once counting.
    body = event.model_dump(mode="json")
    sqs_client(settings).send_message(QueueUrl=queue_url, MessageBody=json.dumps(body))
    METRICS.inc("events_ingested_total")
    logger.info(
        "event_ingested",
        extra={
            "tenant_id": event.tenant_id,
            "event_id": event.event_id,
            "metric": event.metric,
            "quantity": event.quantity,
        },
    )
    return {"status": "accepted", "event_id": event.event_id}


@app.get("/usage/{tenant_id}", response_model=UsageOut)
def usage(tenant_id: str, metric: str = Query(...)) -> UsageOut:
    data = get_usage(dynamodb_resource(settings), settings, tenant_id, metric)
    return UsageOut(**data)


@app.get("/usage/{tenant_id}/quota", response_model=QuotaOut)
def quota(
    tenant_id: str,
    metric: str = Query(...),
    limit: float = Query(..., ge=0),
) -> QuotaOut:
    data = get_usage(dynamodb_resource(settings), settings, tenant_id, metric)
    current = data["total"]
    return QuotaOut(
        tenant_id=tenant_id,
        metric=metric,
        current=current,
        limit=limit,
        allowed=current <= limit,
    )


@app.get("/metrics")
def metrics() -> Response:
    # Merge the API's in-process counters/histogram with the worker's DynamoDB-backed
    # processed/duplicate counts so a single endpoint reports all four metrics.
    worker_counters = read_counters(dynamodb_resource(settings), settings)
    return Response(
        content=METRICS.render(worker_counters),
        media_type="text/plain; version=0.0.4",
    )
