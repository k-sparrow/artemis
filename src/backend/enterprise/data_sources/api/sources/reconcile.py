"""Recreate data source connectors that Kafka Connect has lost.

Kafka Connect keeps connector configs in its ``_connect-configs`` topic. The
broker keeps it on a volume, so a normal redeploy loses nothing, but a lost or
wiped broker volume (or a fresh broker in a new environment) loses every data
source connector. System connectors come back because the init sidecar
upserts them on every start; data source connectors only exist in Postgres.
This loop puts them back.

Direction of authority
----------------------
Postgres is the desired state, Kafka Connect the actual state, and the loop
only ever goes one way: it creates connectors that have rows but no connector.
It never updates an existing connector (a config change restarts the task,
which rescans the whole tree) and never deletes one. Connectors named like
ours but without an active row are only logged.

Ordering
--------
Each pass lists connectors *before* reading rows. delete_data_source commits
DELETING before it deletes the connector, so a connector missing from the
listing means its DELETING row is already visible: a delete in progress is
never resurrected. create_data_source deploys the connector before committing
its row; if a pass races it, the POST gets a 409 and the next pass sees the
connector.

A 409 on POST means "already exists" or "rebalance in progress"; either way
the next pass settles it, so the loop interval is the retry policy.
"""

from __future__ import annotations

import asyncio
import re
from dataclasses import dataclass, field

import sqlalchemy as sa
from fastapi import status as http_status
from requests.exceptions import HTTPError, RequestException
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.backend.enterprise.data_sources.api.models import DataSource, DesiredState
from src.backend.enterprise.data_sources.api.sources.service import (
    _make_kafka_client,
    render_connector,
)
from src.lib.backend.logging import get_logger

log = get_logger(__name__)

_DATA_SOURCE_CONNECTOR = re.compile(
    r"^artemis-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
)


@dataclass
class ReconcilePlan:
    to_create: list[DataSource] = field(default_factory=list)
    # Rows that need a connector but cannot be rendered.
    unrenderable: list[DataSource] = field(default_factory=list)
    # Data source connectors with no active row.
    orphans: list[str] = field(default_factory=list)


def plan_reconcile(rows: list[DataSource], existing: set[str]) -> ReconcilePlan:
    """Decide which connectors to create, given active rows and live connectors.

    ``rows`` are rows not soft-deleted, DELETING included: a DELETING row's
    connector is not an orphan, its delete is in progress.
    """
    plan = ReconcilePlan()
    for row in rows:
        if row.desired_state == DesiredState.DELETING:
            continue
        if row.connector_name in existing:
            continue
        if row.namespace_name is None:
            # Pre-0003 rows: namespace_name was never backfilled, and the
            # template needs it for the record key and header.
            plan.unrenderable.append(row)
            continue
        plan.to_create.append(row)

    known = {row.connector_name for row in rows}
    plan.orphans = sorted(
        name
        for name in existing
        if _DATA_SOURCE_CONNECTOR.match(name) and name not in known
    )
    return plan


async def _load_rows(
    session_factory: async_sessionmaker[AsyncSession],
) -> list[DataSource]:
    async with session_factory() as session:
        result = await session.execute(
            sa.select(DataSource).where(DataSource.deleted_at.is_(None))
        )
        return list(result.scalars().all())


async def reconcile_connectors(
    session_factory: async_sessionmaker[AsyncSession],
) -> ReconcilePlan:
    """Run one pass. Raises if Kafka Connect cannot be listed."""
    kc = _make_kafka_client()
    existing = set(await asyncio.to_thread(kc.list_connectors))
    rows = await _load_rows(session_factory)
    plan = plan_reconcile(rows, existing)

    for row in plan.unrenderable:
        log.error(
            "connector_reconcile_unrenderable",
            id=str(row.id),
            connector_name=row.connector_name,
            reason="namespace_name is NULL",
        )
    for name in plan.orphans:
        log.warning("connector_reconcile_orphan", connector_name=name)

    for row in plan.to_create:
        try:
            await asyncio.to_thread(kc.create_connector, render_connector(row))
        except HTTPError as exc:
            response = exc.response
            if (
                response is not None
                and response.status_code == http_status.HTTP_409_CONFLICT
            ):
                log.info(
                    "connector_reconcile_conflict",
                    connector_name=row.connector_name,
                    detail=response.text,
                )
                continue
            log.error(
                "connector_reconcile_failed",
                connector_name=row.connector_name,
                error=str(exc),
            )
            continue
        log.warning(
            "connector_recreated",
            id=str(row.id),
            connector_name=row.connector_name,
            desired_state=row.desired_state,
        )
    return plan


async def reconcile_forever(
    session_factory: async_sessionmaker[AsyncSession],
    interval_s: float,
) -> None:
    """Run a pass now and then every ``interval_s``, until cancelled."""
    while True:
        try:
            await reconcile_connectors(session_factory)
        except RequestException as exc:
            # Kafka Connect not up yet, or restarting.
            log.warning("connector_reconcile_unreachable", error=str(exc))
        except Exception:
            log.exception("connector_reconcile_error")
        await asyncio.sleep(interval_s)
