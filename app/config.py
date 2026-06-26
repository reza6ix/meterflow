"""Environment-driven configuration.

Every AWS endpoint / region / credential and all resource names come from env vars.
Defaults target LocalStack so the stack runs locally with zero cloud account. To point
at *real* AWS, simply leave AWS_ENDPOINT_URL empty (boto3 then uses the real endpoint)
and supply real credentials/region — no code change required.
"""

from __future__ import annotations

import os
from dataclasses import dataclass


def _env(name: str, default: str | None = None) -> str | None:
    val = os.getenv(name, default)
    # Treat empty strings as "unset" so AWS_ENDPOINT_URL="" -> real AWS.
    return val if val else None


@dataclass(frozen=True)
class Settings:
    # AWS connectivity. endpoint_url=None => real AWS.
    endpoint_url: str | None
    region: str
    access_key: str
    secret_key: str

    # Resource names.
    queue_name: str
    rollups_table: str
    processed_table: str

    # Behaviour knobs.
    processed_ttl_seconds: int  # TTL on processed-ids records (cost bound).
    poll_wait_seconds: int      # SQS long-poll wait.
    batch_size: int             # SQS receive batch size (max 10).

    @property
    def queue_url(self) -> str:
        # LocalStack/AWS expose a deterministic queue URL once created; the worker and
        # API resolve it via get_queue_url, but tests may construct it directly.
        return f"{self.endpoint_url or ''}/000000000000/{self.queue_name}"


def load_settings() -> Settings:
    return Settings(
        endpoint_url=_env("AWS_ENDPOINT_URL"),
        region=os.getenv("AWS_REGION", "us-east-1"),
        access_key=os.getenv("AWS_ACCESS_KEY_ID", "test"),
        secret_key=os.getenv("AWS_SECRET_ACCESS_KEY", "test"),
        queue_name=os.getenv("METERFLOW_QUEUE", "meterflow-events"),
        rollups_table=os.getenv("METERFLOW_ROLLUPS_TABLE", "meterflow_rollups"),
        processed_table=os.getenv("METERFLOW_PROCESSED_TABLE", "meterflow_processed"),
        processed_ttl_seconds=int(os.getenv("METERFLOW_PROCESSED_TTL", "604800")),  # 7d
        poll_wait_seconds=int(os.getenv("METERFLOW_POLL_WAIT", "20")),
        batch_size=int(os.getenv("METERFLOW_BATCH_SIZE", "10")),
    )
