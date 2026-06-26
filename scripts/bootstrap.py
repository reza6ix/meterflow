"""Idempotent infra bootstrap: create the SQS queue and DynamoDB tables.

Safe to run repeatedly (on every startup). Creating an existing queue/table is treated as
success. Enables TTL on the processed-ids table so dedupe storage stays cost-bounded.
"""

from __future__ import annotations

import logging

from botocore.exceptions import ClientError

from app.aws import dynamodb_resource, sqs_client
from app.config import Settings, load_settings
from app.logging_config import setup_logging

logger = logging.getLogger("meterflow.bootstrap")


def ensure_queue(sqs, settings: Settings) -> str:
    resp = sqs.create_queue(QueueName=settings.queue_name)
    logger.info("queue_ready", extra={"queue": settings.queue_name})
    return resp["QueueUrl"]


def ensure_table(dynamodb, name: str, key_schema, attr_defs) -> None:
    try:
        dynamodb.create_table(
            TableName=name,
            KeySchema=key_schema,
            AttributeDefinitions=attr_defs,
            BillingMode="PAY_PER_REQUEST",  # cost-aware: no provisioned capacity to idle.
        )
        dynamodb.meta.client.get_waiter("table_exists").wait(TableName=name)
        logger.info("table_created", extra={"table": name})
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ResourceInUseException":
            logger.info("table_exists", extra={"table": name})
        else:
            raise


def enable_ttl(dynamodb, table: str, attribute: str) -> None:
    client = dynamodb.meta.client
    try:
        client.update_time_to_live(
            TableName=table,
            TimeToLiveSpecification={"Enabled": True, "AttributeName": attribute},
        )
        logger.info("ttl_enabled", extra={"table": table, "attribute": attribute})
    except ClientError as exc:
        # Already enabled, or backend (e.g. moto) without TTL support — non-fatal.
        logger.info("ttl_skip", extra={"table": table, "error": str(exc)})


def bootstrap(settings: Settings | None = None) -> None:
    settings = settings or load_settings()
    sqs = sqs_client(settings)
    dynamodb = dynamodb_resource(settings)

    ensure_queue(sqs, settings)

    ensure_table(
        dynamodb,
        settings.rollups_table,
        key_schema=[
            {"AttributeName": "tenant_id", "KeyType": "HASH"},
            {"AttributeName": "metric", "KeyType": "RANGE"},
        ],
        attr_defs=[
            {"AttributeName": "tenant_id", "AttributeType": "S"},
            {"AttributeName": "metric", "AttributeType": "S"},
        ],
    )

    ensure_table(
        dynamodb,
        settings.processed_table,
        key_schema=[{"AttributeName": "event_id", "KeyType": "HASH"}],
        attr_defs=[{"AttributeName": "event_id", "AttributeType": "S"}],
    )
    enable_ttl(dynamodb, settings.processed_table, "expires_at")


if __name__ == "__main__":
    setup_logging()
    bootstrap()
    logger.info("bootstrap_complete")
