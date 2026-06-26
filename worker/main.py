"""SQS consumer that aggregates usage events into DynamoDB rollups.

Loop: long-poll SQS for a batch -> for each message, claim its event_id (dedupe) and
atomically add its quantity to the rollup -> batch-delete handled messages.

Cost-aware choices (see README):
- Batched receive (up to batch_size, default 10) amortises the per-request SQS cost.
- Batched delete removes up to 10 messages in one API call.
- Idempotent conditional writes mean replays/duplicates never trigger extra aggregation.
- TTL on the processed-ids table keeps dedupe storage bounded.
"""

from __future__ import annotations

import json
import logging

from app.aws import dynamodb_resource, get_queue_url, sqs_client
from app.config import Settings, load_settings
from app.logging_config import setup_logging
from app.storage import AlreadyProcessed, aggregate, incr_counter, mark_processed

logger = logging.getLogger("meterflow.worker")


def process_message(dynamodb, settings: Settings, body: str) -> bool:
    """Process one event body. Returns True if newly aggregated, False if duplicate."""
    event = json.loads(body)
    event_id = event["event_id"]
    tenant_id = event["tenant_id"]
    metric = event["metric"]
    quantity = float(event["quantity"])
    timestamp = event.get("timestamp", "")

    try:
        mark_processed(dynamodb, settings, event_id)
    except AlreadyProcessed:
        incr_counter(dynamodb, settings, "duplicate_events_total")
        logger.info(
            "duplicate_skipped",
            extra={"tenant_id": tenant_id, "event_id": event_id, "metric": metric},
        )
        return False

    # Commutative add => out-of-order events still produce the correct total.
    aggregate(dynamodb, settings, tenant_id, metric, quantity, timestamp)
    incr_counter(dynamodb, settings, "events_processed_total")
    logger.info(
        "event_processed",
        extra={
            "tenant_id": tenant_id,
            "event_id": event_id,
            "metric": metric,
            "quantity": quantity,
        },
    )
    return True


def poll_once(sqs, dynamodb, settings: Settings, queue_url: str) -> int:
    """Receive and process one batch. Returns the number of messages handled."""
    resp = sqs.receive_message(
        QueueUrl=queue_url,
        MaxNumberOfMessages=settings.batch_size,
        WaitTimeSeconds=settings.poll_wait_seconds,
    )
    messages = resp.get("Messages", [])
    if not messages:
        return 0

    to_delete = []
    for msg in messages:
        try:
            process_message(dynamodb, settings, msg["Body"])
            # Delete only on successful handling so failures are retried after visibility.
            to_delete.append(
                {"Id": msg["MessageId"], "ReceiptHandle": msg["ReceiptHandle"]}
            )
        except Exception:  # noqa: BLE001 - log and leave message for redelivery.
            logger.exception("message_failed", extra={"message_id": msg.get("MessageId")})

    if to_delete:
        # Batched delete (cost-aware: up to 10 deletes in one API call).
        sqs.delete_message_batch(QueueUrl=queue_url, Entries=to_delete)
    return len(messages)


def run() -> None:  # pragma: no cover - long-running loop exercised via poll_once in tests.
    setup_logging()
    settings = load_settings()
    sqs = sqs_client(settings)
    dynamodb = dynamodb_resource(settings)
    queue_url = get_queue_url(settings)
    logger.info("worker_started", extra={"queue_url": queue_url})
    while True:
        poll_once(sqs, dynamodb, settings, queue_url)


if __name__ == "__main__":  # pragma: no cover
    run()
