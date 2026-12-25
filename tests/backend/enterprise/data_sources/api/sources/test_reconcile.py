"""Unit tests for the connector reconcile loop (sources/reconcile.py).

plan_reconcile and render_connector are pure. reconcile_connectors runs
against an in-memory SQLite DB and a mocked Kafka Connect client.
"""

from __future__ import annotations

import uuid
from unittest.mock import MagicMock, patch

import pytest
from fastapi import status
from requests.exceptions import HTTPError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from src.backend.enterprise.data_sources.api.models import (
    Base,
    DataSource,
    DesiredState,
)
from src.backend.enterprise.data_sources.api.sources.reconcile import (
    plan_reconcile,
    reconcile_connectors,
)
from src.backend.enterprise.data_sources.api.sources.service import render_connector

_NAMESPACE_ID = uuid.UUID("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")


def _row(
    *,
    desired_state: DesiredState = DesiredState.RUNNING,
    namespace_name: str | None = "acme",
    config: dict | None = None,
) -> DataSource:
    record_id = uuid.uuid4()
    return DataSource(
        id=record_id,
        name=f"connector-{record_id}",
        source_type="filesystem",
        connector_name=f"artemis-{record_id}",
        namespace_id=_NAMESPACE_ID,
        namespace_name=namespace_name,
        org_name="acme-corp",
        config=config
        if config is not None
        else {"path": "/watch/acme", "recursive": True, "file_extensions": ["pdf"]},
        desired_state=desired_state.value,
    )


class TestPlanReconcile:
    def test_missing_connector_is_created(self) -> None:
        row = _row()
        plan = plan_reconcile([row], existing=set())
        assert plan.to_create == [row]

    def test_existing_connector_is_left_alone(self) -> None:
        row = _row()
        plan = plan_reconcile([row], existing={row.connector_name})
        assert plan.to_create == []

    def test_paused_row_is_recreated(self) -> None:
        row = _row(desired_state=DesiredState.PAUSED)
        assert plan_reconcile([row], existing=set()).to_create == [row]

    def test_deleting_row_is_never_recreated(self) -> None:
        row = _row(desired_state=DesiredState.DELETING)
        assert plan_reconcile([row], existing=set()).to_create == []

    def test_row_without_namespace_name_is_unrenderable(self) -> None:
        row = _row(namespace_name=None)
        plan = plan_reconcile([row], existing=set())
        assert plan.to_create == []
        assert plan.unrenderable == [row]

    def test_connector_without_row_is_an_orphan(self) -> None:
        orphan = f"artemis-{uuid.uuid4()}"
        assert plan_reconcile([], existing={orphan}).orphans == [orphan]

    def test_deleting_row_connector_is_not_an_orphan(self) -> None:
        row = _row(desired_state=DesiredState.DELETING)
        plan = plan_reconcile([row], existing={row.connector_name})
        assert plan.orphans == []

    def test_system_connectors_are_not_orphans(self) -> None:
        plan = plan_reconcile(
            [],
            existing={
                "AivenHttpSinkConnector__FilesystemIntake",
                "artemis-not-a-uuid",
            },
        )
        assert plan.orphans == []


class TestRenderConnector:
    def test_identity_matches_row(self) -> None:
        row = _row()
        payload = render_connector(row)
        assert payload["name"] == row.connector_name
        config = payload["config"]
        assert config["transforms.InjectGroupIdHeader.value.literal"] == str(row.id)
        assert config["transforms.InjectNamespaceIdHeader.value.literal"] == str(
            _NAMESPACE_ID
        )
        assert config["camel.source.path.directoryName"] == "/watch/acme"

    def test_recursive_false_is_kept(self) -> None:
        row = _row(config={"path": "/watch/acme", "recursive": False})
        config = render_connector(row)["config"]
        assert config["camel.source.endpoint.recursive"] == "false"

    def test_missing_recursive_defaults_to_true(self) -> None:
        row = _row(config={"path": "/watch/acme", "file_extensions": ["pdf"]})
        config = render_connector(row)["config"]
        assert config["camel.source.endpoint.recursive"] == "true"

    def test_missing_file_extensions_renders_no_filter(self) -> None:
        row = _row(config={"path": "/watch/acme"})
        assert "camel.source.endpoint.includeExt" not in render_connector(row)["config"]

    def test_paused_row_starts_paused(self) -> None:
        row = _row(desired_state=DesiredState.PAUSED)
        assert render_connector(row)["initial_state"] == "PAUSED"

    def test_running_row_starts_running(self) -> None:
        assert render_connector(_row())["initial_state"] == "RUNNING"


@pytest.fixture
async def session_factory():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    yield async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
    await engine.dispose()


async def _insert(factory, *rows: DataSource) -> None:
    async with factory() as session:
        session.add_all(rows)
        await session.commit()


def _conflict() -> HTTPError:
    response = MagicMock(status_code=status.HTTP_409_CONFLICT, text="exists")
    return HTTPError("409 Client Error", response=response)


class TestReconcileConnectors:
    @pytest.mark.asyncio
    async def test_recreates_missing_connectors_only(self, session_factory) -> None:
        present, missing = _row(), _row(desired_state=DesiredState.PAUSED)
        await _insert(session_factory, present, missing)
        kc = MagicMock()
        kc.list_connectors.return_value = [present.connector_name]

        with patch(
            "src.backend.enterprise.data_sources.api.sources.service.KafkaConnect",
            return_value=kc,
        ):
            await reconcile_connectors(session_factory)

        kc.create_connector.assert_called_once()
        payload = kc.create_connector.call_args[0][0]
        assert payload["name"] == missing.connector_name
        assert payload["initial_state"] == "PAUSED"

    @pytest.mark.asyncio
    async def test_conflict_does_not_stop_the_pass(self, session_factory) -> None:
        first, second = _row(), _row()
        await _insert(session_factory, first, second)
        kc = MagicMock()
        kc.list_connectors.return_value = []
        kc.create_connector.side_effect = [_conflict(), {}]

        with patch(
            "src.backend.enterprise.data_sources.api.sources.service.KafkaConnect",
            return_value=kc,
        ):
            await reconcile_connectors(session_factory)

        assert kc.create_connector.call_count == 2

    @pytest.mark.asyncio
    async def test_unreachable_kafka_connect_raises(self, session_factory) -> None:
        kc = MagicMock()
        kc.list_connectors.side_effect = HTTPError("503 Server Error")

        with patch(
            "src.backend.enterprise.data_sources.api.sources.service.KafkaConnect",
            return_value=kc,
        ):
            with pytest.raises(HTTPError):
                await reconcile_connectors(session_factory)
        kc.create_connector.assert_not_called()
