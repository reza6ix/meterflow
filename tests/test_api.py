"""POST /events publishes to the queue and returns 202."""

from __future__ import annotations

import json

from app.aws import get_queue_url


def test_post_event_returns_202_and_enqueues(client, aws):
    sqs, _dynamodb, settings = aws

    resp = client.post(
        "/events",
        json={
            "tenant_id": "acme",
            "metric": "api_calls",
            "quantity": 5,
            "event_id": "evt-1",
        },
    )
    assert resp.status_code == 202
    assert resp.json()["event_id"] == "evt-1"

    # The message should be sitting on the queue.
    queue_url = get_queue_url(settings)
    received = sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=10)
    bodies = [json.loads(m["Body"]) for m in received.get("Messages", [])]
    assert len(bodies) == 1
    assert bodies[0]["tenant_id"] == "acme"
    assert bodies[0]["event_id"] == "evt-1"


def test_post_event_validation_error(client):
    # Missing required fields -> 422 from pydantic validation.
    resp = client.post("/events", json={"tenant_id": "acme"})
    assert resp.status_code == 422


def test_health(client):
    assert client.get("/health").json() == {"status": "ok"}


def test_metrics_exposition(client):
    client.post(
        "/events",
        json={"tenant_id": "t", "metric": "m", "quantity": 1, "event_id": "e1"},
    )
    body = client.get("/metrics").text
    # All four required metrics render on the single endpoint (processed/duplicate are
    # sourced from DynamoDB so the API can report the worker's counts too).
    assert "events_ingested_total" in body
    assert "events_processed_total" in body
    assert "duplicate_events_total" in body
    assert "request_latency_seconds_bucket" in body
