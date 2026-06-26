"""boto3 client/resource factories.

These build *real* boto3 clients. The only thing that makes them talk to LocalStack
instead of AWS is the endpoint_url env var — so the same code points at real AWS by
clearing AWS_ENDPOINT_URL. Clients are cached per-process.
"""

from __future__ import annotations

from functools import lru_cache

import boto3

from app.config import Settings, load_settings


def _common_kwargs(settings: Settings) -> dict:
    kwargs: dict = {
        "region_name": settings.region,
        "aws_access_key_id": settings.access_key,
        "aws_secret_access_key": settings.secret_key,
    }
    # endpoint_url is omitted entirely for real AWS (None).
    if settings.endpoint_url:
        kwargs["endpoint_url"] = settings.endpoint_url
    return kwargs


@lru_cache(maxsize=1)
def _settings() -> Settings:
    return load_settings()


def sqs_client(settings: Settings | None = None):
    settings = settings or _settings()
    return boto3.client("sqs", **_common_kwargs(settings))


def dynamodb_resource(settings: Settings | None = None):
    settings = settings or _settings()
    return boto3.resource("dynamodb", **_common_kwargs(settings))


def get_queue_url(settings: Settings | None = None) -> str:
    """Resolve the live queue URL by name (works on LocalStack and real AWS)."""
    settings = settings or _settings()
    return sqs_client(settings).get_queue_url(QueueName=settings.queue_name)["QueueUrl"]
