"""Container tests: the reconcile loop recreates connectors Kafka Connect lost.

A broker wipe is simulated by deleting the connector straight through the
Kafka Connect REST API, behind the data_sources service's back. The service
runs with CONNECTOR_RECONCILE_INTERVAL_S=2 (see conftest.py), so the connector
must come back under the same name and in the state the operator left it.
"""

from __future__ import annotations

import httpx
import pytest  # noqa: F401
from fastapi import status

from tests.backend.enterprise.data_sources.api.container.conftest import (
    wait_for_connector_state,
)
from tests.lib.polling import poll_until

_PAYLOAD = {
    "display_name": "Reconcile Docs",
    "path": "/watch",
    "namespace": "smoke-ns",
    "org_name": "smoke-org",
    "recursive": False,
    "file_extensions": ["txt"],
}


def _lose_connector(kafka_connect_url: str, connector_name: str) -> None:
    # No wait for a 404 afterwards: a 2 s pass may already have recreated it.
    resp = httpx.delete(f"{kafka_connect_url}/connectors/{connector_name}")
    assert resp.status_code == status.HTTP_204_NO_CONTENT


def _connector_state(kafka_connect_url: str, connector_name: str) -> str | None:
    resp = httpx.get(f"{kafka_connect_url}/connectors/{connector_name}/status")
    if resp.status_code != status.HTTP_200_OK:
        return None
    return resp.json()["connector"]["state"]


class TestLostConnectorIsRecreated:
    def test_running_connector_comes_back_with_its_config(
        self,
        client: httpx.Client,
        kafka_connect_url: str,
    ) -> None:
        created = client.post("/data-sources", json=_PAYLOAD).json()
        name = created["connector_name"]
        wait_for_connector_state(client, created["id"], target_state="RUNNING")

        _lose_connector(kafka_connect_url, name)

        poll_until(
            lambda: _connector_state(kafka_connect_url, name) == "RUNNING",
            timeout=60,
        )
        config = httpx.get(f"{kafka_connect_url}/connectors/{name}/config").json()
        assert config["camel.source.endpoint.recursive"] == "false"
        assert config["camel.source.endpoint.includeExt"] == "txt"
        assert config["transforms.InjectGroupIdHeader.value.literal"] == created["id"]

    def test_paused_connector_comes_back_paused(
        self,
        client: httpx.Client,
        kafka_connect_url: str,
    ) -> None:
        created = client.post("/data-sources", json=_PAYLOAD).json()
        name = created["connector_name"]
        wait_for_connector_state(client, created["id"], target_state="RUNNING")
        resp = client.post(f"/data-sources/{created['id']}/pause")
        assert resp.status_code == status.HTTP_200_OK
        wait_for_connector_state(client, created["id"], target_state="PAUSED")

        _lose_connector(kafka_connect_url, name)

        poll_until(
            lambda: _connector_state(kafka_connect_url, name) == "PAUSED",
            timeout=60,
        )
