import asyncio
import contextlib
import logging
from contextlib import asynccontextmanager
from typing import AsyncIterator

from fastapi import FastAPI
from sqlalchemy.ext.asyncio import create_async_engine

from src.backend.enterprise.data_sources.api import dependencies
from src.backend.enterprise.data_sources.api.config import settings
from src.backend.enterprise.data_sources.api.models import Base
from src.backend.enterprise.data_sources.api.sources.reconcile import (
    reconcile_forever,
)
from src.lib.backend.logging import configure_logging, get_logger


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    configure_logging(
        level=logging.DEBUG if settings.DEBUG else logging.INFO,
        json_output=not settings.DEBUG,
        include_otel_context=True,
    )
    logger = get_logger("data_sources")
    logger.info("lifespan_started")

    # Create Postgres tables (idempotent; Alembic handles this in production).
    engine = create_async_engine(settings.SQL_DB_URL)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    await engine.dispose()

    # Runs in the background so a slow or absent Kafka Connect never holds up
    # startup, and keeps running so a broker or Connect redeploy that leaves
    # this service up is healed too.
    reconcile_task: asyncio.Task | None = None
    if settings.CONNECTOR_RECONCILE_INTERVAL_S > 0:
        reconcile_task = asyncio.create_task(
            reconcile_forever(
                dependencies.session_factory,
                settings.CONNECTOR_RECONCILE_INTERVAL_S,
            )
        )

    logger.info(
        "lifespan_ready",
        storage_url=settings.STORAGE_SERVICE_URL,
        kafka_connect_url=settings.KAFKA_CONNECT_URL,
        connector_reconcile_interval_s=settings.CONNECTOR_RECONCILE_INTERVAL_S,
    )
    yield

    if reconcile_task is not None:
        reconcile_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await reconcile_task
    logger.info("lifespan_ended")
