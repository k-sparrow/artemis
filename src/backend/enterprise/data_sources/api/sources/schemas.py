"""Pydantic request/response schemas for the /data-sources routes."""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field, field_validator

from src.backend.enterprise.data_sources.api.sources.templates import (
    ALLOWED_FILE_EXTENSIONS,
    DEFAULT_FILE_EXTENSIONS,
)


class DataSourceCreate(BaseModel):
    display_name: str | None = Field(
        default=None,
        description=(
            "Human-readable label for this data source. Auto-generated as "
            "connector-<uuid4> if omitted."
        ),
    )
    path: str = Field(description="Absolute filesystem path to watch.")
    namespace: str = Field(
        description="Artemis namespace name (UUID5 seed for SHARED namespace)."
    )
    org_name: str = Field(description="Organisation name (UUID5 seed for owner_id).")
    recursive: bool = Field(
        default=True,
        description="Watch subdirectories recursively.",
    )
    file_extensions: list[str] = Field(
        default_factory=lambda: list(DEFAULT_FILE_EXTENSIONS),
        description=(
            "File extensions to ingest (case-insensitive, without the leading "
            f"dot). Allowed values: {', '.join(ALLOWED_FILE_EXTENSIONS)}."
        ),
    )

    @field_validator("display_name")
    @classmethod
    def _blank_display_name_is_none(cls, value: str | None) -> str | None:
        """A whitespace-only name is the same as omitting it — auto-generate."""
        if value is None:
            return None
        stripped = value.strip()
        return stripped or None

    @field_validator("file_extensions")
    @classmethod
    def _normalize_file_extensions(cls, value: list[str]) -> list[str]:
        """Lowercase and strip leading dots; allow-list is enforced in service.py.

        Bad extensions are a client request error, not a malformed payload, so
        they're reported as 400 (see UnsupportedFileExtensionError) rather than
        FastAPI's default 422 for schema violations.
        """
        return [ext.lower().lstrip(".") for ext in value]


class ConnectorTaskStatus(BaseModel):
    id: int
    state: str
    worker_id: str
    trace: str | None = None


class KafkaConnectStatus(BaseModel):
    state: str
    worker_id: str
    tasks: list[ConnectorTaskStatus] = []


class DataSourceResponse(BaseModel):
    id: uuid.UUID
    display_name: str
    source_type: str
    connector_name: str
    namespace_id: uuid.UUID
    namespace_name: str | None = None
    org_name: str
    owner_id: uuid.UUID
    config: dict[str, Any]
    desired_state: str = Field(
        description=(
            "State the operator asked for: RUNNING, PAUSED, or DELETING while "
            "a delete is in progress or failed partway. kafka_status is the "
            "live state."
        ),
    )
    created_at: datetime
    updated_at: datetime
    kafka_status: KafkaConnectStatus | None = None

    model_config = {"from_attributes": True}
