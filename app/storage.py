"""DynamoDB storage helpers shared by the API (reads) and worker (writes).

Aggregation design
------------------
Rollups use an atomic ``ADD total_quantity :q`` update expression. Addition is
*commutative*, so events that arrive out of order still produce the correct total — we
never do a read-modify-write or last-write-wins on the total. ``last_updated`` tracks the
most recent event timestamp seen (informational only; the total is the source of truth).

Dedupe design
-------------
Each event_id is conditionally written to the processed-ids table with
``attribute_not_exists(event_id)``. A failed condition means we've already counted this
event_id, so the caller skips aggregation. Records carry a TTL (``expires_at``) so the
table stays cost-bounded.
"""

from __future__ import annotations

import time
from decimal import Decimal

from botocore.exceptions import ClientError

from app.config import Settings


class AlreadyProcessed(Exception):
    """Raised when an event_id has already been recorded (duplicate)."""


def mark_processed(dynamodb, settings: Settings, event_id: str) -> None:
    """Conditionally claim an event_id. Raises AlreadyProcessed on duplicate."""
    table = dynamodb.Table(settings.processed_table)
    expires_at = int(time.time()) + settings.processed_ttl_seconds
    try:
        table.put_item(
            Item={"event_id": event_id, "expires_at": expires_at},
            ConditionExpression="attribute_not_exists(event_id)",
        )
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            raise AlreadyProcessed(event_id) from exc
        raise


def aggregate(
    dynamodb,
    settings: Settings,
    tenant_id: str,
    metric: str,
    quantity: float,
    timestamp_iso: str,
) -> None:
    """Atomically add quantity to the (tenant_id, metric) rollup."""
    table = dynamodb.Table(settings.rollups_table)
    table.update_item(
        Key={"tenant_id": tenant_id, "metric": metric},
        UpdateExpression="ADD total_quantity :q SET last_updated = :ts",
        ExpressionAttributeValues={
            ":q": Decimal(str(quantity)),
            ":ts": timestamp_iso,
        },
    )


# --- Cross-process metric counters -----------------------------------------
# The worker (processed/duplicate counts) and the API (which serves /metrics) are
# separate processes, so an in-memory counter in one is invisible to the other. We persist
# these two counters in the rollups table under a reserved partition key and atomically
# ADD to them — same commutative, cost-cheap mechanism as usage aggregation, no new table.
_METRICS_PK = "__meterflow_metrics__"
CROSS_PROCESS_COUNTERS = ("events_processed_total", "duplicate_events_total")


def incr_counter(dynamodb, settings: Settings, name: str, amount: float = 1.0) -> None:
    table = dynamodb.Table(settings.rollups_table)
    table.update_item(
        Key={"tenant_id": _METRICS_PK, "metric": name},
        UpdateExpression="ADD total_quantity :a",
        ExpressionAttributeValues={":a": Decimal(str(amount))},
    )


def read_counters(dynamodb, settings: Settings) -> dict:
    """Read the worker-maintained counters for the API's /metrics endpoint."""
    table = dynamodb.Table(settings.rollups_table)
    out: dict[str, float] = {}
    for name in CROSS_PROCESS_COUNTERS:
        item = table.get_item(Key={"tenant_id": _METRICS_PK, "metric": name}).get("Item")
        out[name] = float(item["total_quantity"]) if item else 0.0
    return out


def get_usage(dynamodb, settings: Settings, tenant_id: str, metric: str) -> dict:
    """Read the rollup for (tenant_id, metric). Returns zeros if absent."""
    table = dynamodb.Table(settings.rollups_table)
    resp = table.get_item(Key={"tenant_id": tenant_id, "metric": metric})
    item = resp.get("Item")
    if not item:
        return {"tenant_id": tenant_id, "metric": metric, "total": 0.0,
                "last_updated": None}
    return {
        "tenant_id": tenant_id,
        "metric": metric,
        "total": float(item.get("total_quantity", 0)),
        "last_updated": item.get("last_updated"),
    }
