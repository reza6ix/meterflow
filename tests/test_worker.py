"""Worker aggregation, dedupe, and out-of-order correctness."""

from __future__ import annotations

import json

from app.storage import get_usage, read_counters
from worker.main import poll_once, process_message


def _send(sqs, settings, **event):
    sqs.send_message(
        QueueUrl=sqs.get_queue_url(QueueName=settings.queue_name)["QueueUrl"],
        MessageBody=json.dumps(event),
    )


def test_batch_aggregates_to_correct_total(aws):
    sqs, dynamodb, settings = aws
    for i in range(5):
        _send(sqs, settings, tenant_id="acme", metric="api_calls", quantity=10,
              event_id=f"evt-{i}", timestamp=f"2026-01-0{i + 1}T00:00:00+00:00")

    # Drain the queue.
    queue_url = sqs.get_queue_url(QueueName=settings.queue_name)["QueueUrl"]
    while poll_once(sqs, dynamodb, settings, queue_url):
        pass

    usage = get_usage(dynamodb, settings, "acme", "api_calls")
    assert usage["total"] == 50.0


def test_duplicate_event_id_counted_once(aws):
    sqs, dynamodb, settings = aws

    event = dict(tenant_id="acme", metric="api_calls", quantity=7,
                 event_id="dupe-1", timestamp="2026-01-01T00:00:00+00:00")

    assert process_message(dynamodb, settings, json.dumps(event)) is True
    assert process_message(dynamodb, settings, json.dumps(event)) is False  # duplicate

    usage = get_usage(dynamodb, settings, "acme", "api_calls")
    assert usage["total"] == 7.0  # counted once, not 14

    counters = read_counters(dynamodb, settings)
    assert counters["events_processed_total"] == 1
    assert counters["duplicate_events_total"] == 1


def test_out_of_order_events_correct_total(aws):
    sqs, dynamodb, settings = aws
    # Timestamps deliberately shuffled; commutative ADD must still sum correctly.
    events = [
        ("evt-c", 3, "2026-01-03T00:00:00+00:00"),
        ("evt-a", 1, "2026-01-01T00:00:00+00:00"),
        ("evt-b", 2, "2026-01-02T00:00:00+00:00"),
    ]
    for event_id, qty, ts in events:
        process_message(
            dynamodb, settings,
            json.dumps(dict(tenant_id="acme", metric="storage_gb",
                            quantity=qty, event_id=event_id, timestamp=ts)),
        )

    usage = get_usage(dynamodb, settings, "acme", "storage_gb")
    assert usage["total"] == 6.0
    # last_updated reflects whatever event was applied last (informational).
    assert usage["last_updated"] is not None
