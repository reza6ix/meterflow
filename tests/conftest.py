"""Pytest fixtures: mock AWS with moto so tests run with no real AWS / no LocalStack."""

from __future__ import annotations

import importlib

import pytest

# Dummy credentials/region must be set before any boto3 client is built.
_AWS_ENV = {
    "AWS_ENDPOINT_URL": "",  # empty -> moto intercepts the real-AWS endpoint
    "AWS_ACCESS_KEY_ID": "testing",
    "AWS_SECRET_ACCESS_KEY": "testing",
    "AWS_SECURITY_TOKEN": "testing",
    "AWS_SESSION_TOKEN": "testing",
    "AWS_REGION": "us-east-1",
    "AWS_DEFAULT_REGION": "us-east-1",
    "METERFLOW_POLL_WAIT": "0",  # don't long-poll in tests
}


@pytest.fixture()
def settings(monkeypatch):
    for key, value in _AWS_ENV.items():
        monkeypatch.setenv(key, value)
    # app.aws caches settings/clients per-process via lru_cache; clear so each test rebuilds.
    import app.aws as aws_mod

    aws_mod._settings.cache_clear()
    from app.config import load_settings

    return load_settings()


@pytest.fixture()
def aws(settings):
    """Start moto, bootstrap the queue + tables, yield (sqs, dynamodb, settings)."""
    from moto import mock_aws

    with mock_aws():
        from app.aws import dynamodb_resource, sqs_client
        from scripts.bootstrap import bootstrap

        bootstrap(settings)
        yield sqs_client(settings), dynamodb_resource(settings), settings


@pytest.fixture()
def client(aws):
    """FastAPI TestClient wired to the mocked AWS backend."""
    from fastapi.testclient import TestClient

    import app.main as main_mod

    # Reload so the module-level settings/clients bind to the moto-mocked backend.
    importlib.reload(main_mod)
    main_mod.settings = aws[2]
    return TestClient(main_mod.app)
