"""Quota endpoint: allowed=false when over the limit."""

from __future__ import annotations

import json

from worker.main import process_message


def _ingest(dynamodb, settings, tenant, metric, qty, event_id):
    process_message(
        dynamodb, settings,
        json.dumps(dict(tenant_id=tenant, metric=metric, quantity=qty,
                        event_id=event_id, timestamp="2026-01-01T00:00:00+00:00")),
    )


def test_quota_blocks_when_over_limit(client, aws):
    _sqs, dynamodb, settings = aws
    _ingest(dynamodb, settings, "acme", "api_calls", 150, "q-1")

    resp = client.get("/usage/acme/quota", params={"metric": "api_calls", "limit": 100})
    body = resp.json()
    assert resp.status_code == 200
    assert body["current"] == 150.0
    assert body["limit"] == 100.0
    assert body["allowed"] is False


def test_quota_allows_when_under_limit(client, aws):
    _sqs, dynamodb, settings = aws
    _ingest(dynamodb, settings, "acme", "api_calls", 40, "q-2")

    resp = client.get("/usage/acme/quota", params={"metric": "api_calls", "limit": 100})
    assert resp.json()["allowed"] is True


def test_usage_endpoint_returns_total(client, aws):
    _sqs, dynamodb, settings = aws
    _ingest(dynamodb, settings, "acme", "api_calls", 12, "u-1")

    resp = client.get("/usage/acme", params={"metric": "api_calls"})
    assert resp.json()["total"] == 12.0
