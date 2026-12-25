"""Business logic for the /data-sources control plane endpoints.

Flow for connector creation
---------------------------
1. Derive owner_id = uuid5(ARTEMIS_NS, org_name).
2. Allocate record_id = uuid4(); connector_name = artemis-{record_id}.
   display_name defaults to connector-{record_id} if omitted.
3. Upsert SHARED namespace on storage service (handles 409 idempotently).
4. Build the DataSource row and render the Kafka Connect config from it, the
   same way the reconcile loop re-renders a lost connector.
5. Deploy connector to Kafka Connect (sync call via asyncio.to_thread).
6. Persist DataSource row to Postgres.
7. Return response enriched with live connector status.

Pause, resume and delete persist the operator's intent in
``DataSource.desired_state`` so the reconcile loop (reconcile.py) can recreate
a connector lost with the broker in the state it was left in.

KafkaConnect client
-------------------
kafka-connect-py uses the ``requests`` library (synchronous). It is stateless
so a new instance is created per call inside ``asyncio.to_thread`` — no
connection pool or app.state entry needed.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timezone
from typing import Any

import httpx
import sqlalchemy as sa
from fastapi import status as http_status
from kafka_connect import KafkaConnect
from requests.exceptions import HTTPError
from sqlalchemy.ext.asyncio import AsyncSession

from src.backend.enterprise.data_sources.api.config import settings
from src.backend.enterprise.data_sources.api.models import (
    ARTEMIS_NS,
    DataSource,
    DesiredState,
)
from src.backend.enterprise.data_sources.api.sources.exceptions import (
    DataSourceNotFoundError,
    InvalidFileExtensionsError,
    KafkaConnectError,
    StorageServiceError,
)
from src.backend.enterprise.data_sources.api.sources.schemas import (
    ConnectorTaskStatus,
    DataSourceResponse,
    KafkaConnectStatus,
)
from src.backend.enterprise.data_sources.api.sources.templates import (
    ALLOWED_FILE_EXTENSIONS,
    DEFAULT_FILE_EXTENSIONS,
    render_filesystem_connector,
)

_SOURCE_TYPE_FILESYSTEM = "filesystem"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_kafka_client():
    return KafkaConnect(url=settings.KAFKA_CONNECT_URL)


def _connector_name(record_id: uuid.UUID) -> str:
    return f"artemis-{record_id}"


def render_connector(row: DataSource) -> dict[str, Any]:
    """Render the Kafka Connect create payload for a data source row.

    The row must carry everything the template needs, so a connector lost with
    the broker comes back identical: same name, same group_id header, same
    watch settings. Pool-wide settings (cache size, poll delay) come from the
    current config, so a recreated connector picks up their current values.

    A row without ``file_extensions`` predates the extension filter, and its
    connector ran without one, so none is rendered.
    """
    config_dict = render_filesystem_connector(
        connector_name=row.connector_name,
        connector_id=str(row.id),
        watch_path=row.config["path"],
        namespace=row.namespace_name,
        namespace_id=str(row.namespace_id),
        org_name=row.org_name,
        owner_id=str(uuid.uuid5(ARTEMIS_NS, row.org_name)),
        recursive=row.config.get("recursive", True),
        file_extensions=row.config.get("file_extensions") or (),
        idempotent_cache_size=settings.FILESOURCE_IDEMPOTENT_CACHE_SIZE,
        poll_delay_ms=settings.FILESOURCE_POLL_DELAY_MS,
    )
    config_dict["initial_state"] = (
        DesiredState.PAUSED.value
        if row.desired_state == DesiredState.PAUSED
        else DesiredState.RUNNING.value
    )
    return config_dict


def _validate_file_extensions(file_extensions: list[str]) -> None:
    if not file_extensions:
        raise InvalidFileExtensionsError("file_extensions must not be empty.")
    invalid = sorted(set(file_extensions) - set(ALLOWED_FILE_EXTENSIONS))
    if invalid:
        raise InvalidFileExtensionsError(
            f"Unsupported file extension(s): {', '.join(invalid)}. "
            f"Allowed: {', '.join(ALLOWED_FILE_EXTENSIONS)}."
        )


def _parse_kafka_status(raw: dict[str, Any]) -> KafkaConnectStatus:
    connector_block = raw.get("connector", {})
    tasks = [
        ConnectorTaskStatus(
            id=t["id"],
            state=t["state"],
            worker_id=t["worker_id"],
            trace=t.get("trace"),
        )
        for t in raw.get("tasks", [])
    ]
    return KafkaConnectStatus(
        state=connector_block.get("state", "UNKNOWN"),
        worker_id=connector_block.get("worker_id", ""),
        tasks=tasks,
    )


async def _get_kafka_status(connector_name: str) -> KafkaConnectStatus | None:
    """Fetch live connector status. Returns None on any error."""
    kc = _make_kafka_client()
    try:
        raw = await asyncio.to_thread(kc.get_connector_status, connector_name)
        return _parse_kafka_status(raw)
    except Exception:
        return None


async def _upsert_namespace(
    http: httpx.AsyncClient,
    namespace: str,
    owner_id: uuid.UUID,
) -> uuid.UUID:
    """Upsert a SHARED namespace on the storage service.

    Returns the namespace_id. On 409 the existing UUID is read from the
    response body — the storage service is the sole authority on namespace IDs.
    """
    resp = await http.post(
        "/namespaces",
        json={"type": "shared", "name": namespace},
        headers={"X-Owner-Id": str(owner_id)},
    )

    if resp.status_code == http_status.HTTP_201_CREATED:
        return uuid.UUID(resp.json()["id"])

    if resp.status_code == http_status.HTTP_409_CONFLICT:
        # Namespace already exists — storage service returns it in the 409 body.
        return uuid.UUID(resp.json()["id"])

    raise StorageServiceError(resp.status_code, resp.text)


async def _hard_delete_namespace(
    http: httpx.AsyncClient,
    namespace_id: uuid.UUID,
    owner_id: uuid.UUID,
) -> None:
    resp = await http.delete(
        f"/namespaces/{namespace_id}",
        headers={"X-Owner-Id": str(owner_id)},
    )
    if resp.status_code not in (
        http_status.HTTP_202_ACCEPTED,
        http_status.HTTP_404_NOT_FOUND,
    ):
        raise StorageServiceError(resp.status_code, resp.text)


async def _delete_group(
    http: httpx.AsyncClient,
    namespace_id: uuid.UUID,
    group_id: uuid.UUID,
    owner_id: uuid.UUID,
) -> None:
    resp = await http.delete(
        f"/namespaces/{namespace_id}/objects",
        params={"group_id": str(group_id)},
        headers={"X-Owner-Id": str(owner_id)},
    )
    if resp.status_code not in (
        http_status.HTTP_202_ACCEPTED,
        http_status.HTTP_404_NOT_FOUND,
    ):
        raise StorageServiceError(resp.status_code, resp.text)


async def _fetch_row(
    session: AsyncSession,
    source_id: uuid.UUID,
    *,
    allow_deleting: bool = False,
) -> DataSource:
    """Fetch an active row.

    A row whose delete failed halfway stays DELETING until the delete is
    retried. Only get and delete see it: pausing or resuming it would take it
    out of DELETING and let the reconcile loop resurrect its connector.
    """
    query = sa.select(DataSource).where(
        DataSource.id == source_id,
        DataSource.deleted_at.is_(None),
    )
    if not allow_deleting:
        query = query.where(DataSource.desired_state != DesiredState.DELETING.value)
    result = await session.execute(query)
    row = result.scalar_one_or_none()
    if row is None:
        raise DataSourceNotFoundError(str(source_id))
    return row


def _to_response(
    row: DataSource, kafka_status: KafkaConnectStatus | None
) -> DataSourceResponse:
    return DataSourceResponse(
        id=row.id,
        display_name=row.name,
        source_type=row.source_type,
        connector_name=row.connector_name,
        namespace_id=row.namespace_id,
        namespace_name=row.namespace_name,
        org_name=row.org_name,
        owner_id=uuid.uuid5(ARTEMIS_NS, row.org_name),
        config=row.config,
        desired_state=row.desired_state,
        created_at=row.created_at,
        updated_at=row.updated_at,
        kafka_status=kafka_status,
    )


# ---------------------------------------------------------------------------
# Public service functions
# ---------------------------------------------------------------------------


async def create_data_source(
    session: AsyncSession,
    http: httpx.AsyncClient,
    display_name: str | None,
    path: str,
    namespace: str,
    org_name: str,
    recursive: bool = True,
    file_extensions: list[str] | None = None,
) -> DataSourceResponse:
    owner_id = uuid.uuid5(ARTEMIS_NS, org_name)
    record_id = uuid.uuid4()
    connector_name = _connector_name(record_id)
    if display_name is None:
        display_name = f"connector-{record_id}"
    if file_extensions is None:
        file_extensions = list(DEFAULT_FILE_EXTENSIONS)
    _validate_file_extensions(file_extensions)

    namespace_id = await _upsert_namespace(http, namespace, owner_id)

    row = DataSource(
        id=record_id,
        name=display_name,
        source_type=_SOURCE_TYPE_FILESYSTEM,
        connector_name=connector_name,
        namespace_id=namespace_id,
        namespace_name=namespace,
        org_name=org_name,
        config={
            "path": path,
            "recursive": recursive,
            "file_extensions": file_extensions,
        },
        desired_state=DesiredState.RUNNING.value,
    )

    # The connector is deployed before the row is committed, so the reconcile
    # loop can never see a row whose connector was not created yet.
    kc = _make_kafka_client()
    try:
        await asyncio.to_thread(kc.create_connector, render_connector(row))
    except HTTPError as exc:
        raise KafkaConnectError(str(exc)) from exc

    session.add(row)
    await session.commit()
    await session.refresh(row)

    kafka_status = await _get_kafka_status(connector_name)
    return _to_response(row, kafka_status)


async def list_data_sources(session: AsyncSession) -> list[DataSourceResponse]:
    result = await session.execute(
        sa.select(DataSource).where(DataSource.deleted_at.is_(None))
    )
    rows = list(result.scalars().all())

    statuses = await asyncio.gather(
        *[_get_kafka_status(row.connector_name) for row in rows],
        return_exceptions=True,
    )

    return [
        _to_response(row, s if isinstance(s, KafkaConnectStatus) else None)
        for row, s in zip(rows, statuses)
    ]


async def get_data_source(
    session: AsyncSession,
    source_id: uuid.UUID,
) -> DataSourceResponse:
    row = await _fetch_row(session, source_id, allow_deleting=True)
    kafka_status = await _get_kafka_status(row.connector_name)
    return _to_response(row, kafka_status)


async def delete_data_source(
    session: AsyncSession,
    http: httpx.AsyncClient,
    source_id: uuid.UUID,
) -> None:
    row = await _fetch_row(session, source_id, allow_deleting=True)
    owner_id = uuid.uuid5(ARTEMIS_NS, row.org_name)

    # Commit the intent before touching Kafka Connect. If a later step fails
    # the row stays DELETING: the reconcile loop skips it and a retried DELETE
    # picks up where this one stopped.
    row.desired_state = DesiredState.DELETING.value
    await session.commit()

    # Hard-delete the namespace when no other active data source shares it.
    sibling_result = await session.execute(
        sa.select(sa.func.count()).where(
            DataSource.namespace_id == row.namespace_id,
            DataSource.deleted_at.is_(None),
            DataSource.id != source_id,
        )
    )
    has_siblings = sibling_result.scalar_one() > 0

    kc = _make_kafka_client()
    try:
        await asyncio.to_thread(kc.delete_connector, row.connector_name)
    except HTTPError as exc:
        if "404" not in str(exc):
            raise KafkaConnectError(str(exc)) from exc

    if has_siblings:
        # Other connectors still use this namespace: tombstone only this
        # connector's objects (scoped by group_id), leave namespace intact.
        await _delete_group(http, row.namespace_id, source_id, owner_id)
    else:
        # Last connector — namespace delete tombstones all remaining objects
        # and hard-deletes the namespace row in one call.
        await _hard_delete_namespace(http, row.namespace_id, owner_id)

    row.deleted_at = datetime.now(timezone.utc)
    await session.commit()


async def delete_namespace_sources(
    session: AsyncSession,
    http: httpx.AsyncClient,
    namespace_id: uuid.UUID,
) -> int:
    """Delete every active data source for a namespace and cascade storage cleanup.

    Calls delete_data_source for each connector in order. The sibling-count logic
    inside delete_data_source ensures group-scoped tombstoning for all but the last
    connector, which triggers the full namespace hard-delete on storage.

    Returns the number of connectors deleted.
    """
    result = await session.execute(
        sa.select(DataSource).where(
            DataSource.namespace_id == namespace_id,
            DataSource.deleted_at.is_(None),
        )
    )
    rows = result.scalars().all()
    for row in rows:
        await delete_data_source(session=session, http=http, source_id=row.id)
    return len(rows)


async def pause_data_source(
    session: AsyncSession,
    source_id: uuid.UUID,
) -> DataSourceResponse:
    row = await _fetch_row(session, source_id)
    kc = _make_kafka_client()
    try:
        await asyncio.to_thread(kc.pause_connector, row.connector_name)
    except HTTPError as exc:
        raise KafkaConnectError(str(exc)) from exc
    row.desired_state = DesiredState.PAUSED.value
    await session.commit()
    kafka_status = await _get_kafka_status(row.connector_name)
    return _to_response(row, kafka_status)


async def resume_data_source(
    session: AsyncSession,
    source_id: uuid.UUID,
) -> DataSourceResponse:
    row = await _fetch_row(session, source_id)
    kc = _make_kafka_client()
    try:
        await asyncio.to_thread(kc.resume_connector, row.connector_name)
    except HTTPError as exc:
        raise KafkaConnectError(str(exc)) from exc
    row.desired_state = DesiredState.RUNNING.value
    await session.commit()
    kafka_status = await _get_kafka_status(row.connector_name)
    return _to_response(row, kafka_status)


async def restart_data_source(
    session: AsyncSession,
    source_id: uuid.UUID,
) -> DataSourceResponse:
    row = await _fetch_row(session, source_id)
    kc = _make_kafka_client()
    try:
        await asyncio.to_thread(
            kc.restart_connector, row.connector_name, include_tasks=True
        )
    except HTTPError as exc:
        raise KafkaConnectError(str(exc)) from exc
    kafka_status = await _get_kafka_status(row.connector_name)
    return _to_response(row, kafka_status)
