# Enterprise Data Sources Service

**Port:** 9500  
**Framework:** FastAPI + async SQLAlchemy + httpx  
**Source:** `src/backend/enterprise/data_sources/`

The enterprise data sources service is the control plane for Kafka Connect source
connectors. Operators use it (via the TUI or REST) to register data sources, and the
service deploys and manages the corresponding Kafka Connect connectors.

---

## Endpoints

| Method | Path | Description | Response |
|--------|------|-------------|----------|
| `POST` | `/data-sources` | Create data source + deploy Kafka connector | `201 DataSourceResponse` |
| `GET` | `/data-sources` | List all data sources with live connector status | `200 [DataSourceResponse]` |
| `GET` | `/data-sources/{id}` | Get single data source | `200 DataSourceResponse` |
| `POST` | `/data-sources/{id}/pause` | Pause Kafka connector, persist `desired_state=PAUSED` | `200` |
| `POST` | `/data-sources/{id}/resume` | Resume Kafka connector, persist `desired_state=RUNNING` | `200` |
| `POST` | `/data-sources/{id}/restart` | Restart Kafka connector | `200` |
| `DELETE` | `/data-sources/{id}` | Delete connector + soft-delete row + dispatch group delete | `204` |

---

## Create Data Source Flow

`POST /data-sources`:

1. Validate request body (source type, namespace reference, config params)
2. Derive `owner_id = uuid5(ARTEMIS_NS, org_name)` (not persisted — re-derived at call time)
3. Derive `connector_name` (unique; used as FK to Kafka Connect)
4. Build the `data_source` row and render the connector config from it
   (`render_connector`, the same function the reconcile loop uses)
5. `POST http://kafka-connect:8083/connectors`
6. Persist the row to PostgreSQL. The connector is created first, so the reconcile loop
   never sees a row without its connector.
7. Return `DataSourceResponse` with current connector status

---

## Delete Data Source Flow

`DELETE /data-sources/{id}`:

1. Commit `desired_state = DELETING`
2. `DELETE http://kafka-connect:8083/connectors/{connector_name}` (stops the connector)
3. Tombstone the connector's objects on the storage service: a group delete
   (`group_id = data_source.id`) when other data sources share the namespace, otherwise a
   namespace hard delete
4. Set `data_source.deleted_at = now()` (soft-delete)

Step 3 triggers the same Kafka → RabbitMQ → Celery pipeline as a normal delete, so all
Qdrant vectors and `ingested_objects` rows are cleaned up asynchronously.

If a step after 1 fails, the row stays `DELETING`: it is still returned by `GET`, pause and
resume answer `404`, the reconcile loop leaves it alone, and a retried `DELETE` finishes the
job.

---

## Connector Reconciliation

Kafka Connect keeps connector configs in the `_connect-configs` topic. The broker keeps that
on its `broker-data` volume, so a normal redeploy loses nothing; Kafka Connect restores the
connectors, paused ones included, and the loop finds nothing to do. A wiped or lost broker
volume, or a fresh broker in a new environment, loses every data source connector. (System
connectors come back because `artemis-kafka-connect-init` upserts them on every start.) The
`data_source` table is the source of truth, and a background loop started in the lifespan
(`sources/reconcile.py`) puts lost connectors back:

- Every `CONNECTOR_RECONCILE_INTERVAL_S` (60 s by default, first pass at startup), it lists
  the connectors, then reads the active rows, and creates the missing ones, re-rendered from
  the template. Same connector name and `group_id`, so intake dedup recognises every file
  of the rescan.
- A connector comes back in its `desired_state`: a `PAUSED` row is created with
  `initial_state: PAUSED`, so it never scans. `DELETING` rows are skipped.
- It only creates. It never updates an existing connector (a config change restarts the
  task, which rescans the whole tree) and never deletes one; `artemis-<uuid>` connectors
  without an active row are logged as orphans.
- A `409` on create (already exists, or a rebalance) is left for the next pass, and an
  unreachable Kafka Connect is logged and retried, so the loop never blocks startup.
- Rows from before migration `0003` with a `NULL` `namespace_name` cannot be rendered and are
  logged as errors.

A recreated connector rescans its whole tree, since Camel's seen-files cache is in memory.
So does a restored one: every Kafka Connect restart rescans each tree.
The intake dedup ledger absorbs the rescan. In compose, the service starts after
`artemis-kafka-connect-init` has finished, and the intake HTTP sink starts at `earliest`, so
files produced by the rescan are not skipped before the sink's consumer is positioned.

---

## Connector Templates

Source connector configurations are defined in
`src/backend/enterprise/data_sources/api/sources/templates.py`.

### Filesystem (Camel FileSource)

Polls a read-only mounted directory (`noop=true`: files are never moved or deleted).
Parameters, all stored in `data_source.config`:

| Param | Description |
|-------|-------------|
| `path` | Absolute path to the directory (must be mounted into the connector container) |
| `recursive` | Whether to recurse into subdirectories (default `true`) |
| `file_extensions` | Extensions to ingest, rendered as `includeExt`; empty means no filter |

Generated connector config excerpt:
```json
{
  "connector.class": "org.apache.camel.kafkaconnector.file.CamelFileSourceConnector",
  "camel.source.path.directoryName": "<path>",
  "camel.source.endpoint.recursive": "true",
  "camel.source.endpoint.noop": "true",
  "camel.source.endpoint.includeExt": "pdf,docx,...",
  "camel.source.endpoint.idempotentRepository": "#class:...MemoryIdempotentRepository#memoryIdempotentRepository(50000)",
  "topics": "artemis.datasource.filesystem",
  "transforms.InjectNamespaceIdHeader.header": "artemis.namespace_id",
  "transforms.InjectNamespaceIdHeader.value.literal": "<namespace_id>",
  "transforms.InjectGroupIdHeader.header": "artemis.group_id",
  "transforms.InjectGroupIdHeader.value.literal": "<data_source.id>",
  "transforms.InjectOwnerIdHeader.header": "artemis.owner_id",
  "transforms.InjectOwnerIdHeader.value.literal": "<owner_id>"
}
```

The SMTs inject `artemis.namespace`, `artemis.namespace_id`, `artemis.org_name`,
`artemis.group_id` and `artemis.owner_id` as Kafka headers at connector creation time;
these are baked in for the lifetime of the connector. The seen-files cache is in memory, so
a recreated or restarted connector rescans its whole tree.

---

## DB Model

`data_source` table (in `documents` database, same PostgreSQL as storage service):

| Column | Notes |
|--------|-------|
| `id` | UUID PK — becomes `group_id` on all objects from this connector |
| `name` | Display label |
| `source_type` | `filesystem`, `github-pr`, etc. |
| `connector_name` | Unique. Used as Kafka Connect connector name |
| `namespace_id` | Logical reference (no FK to storage DB) |
| `namespace_name` | UUID5 seed for SHARED namespace derivation |
| `org_name` | Source of `owner_id` derivation |
| `config` | JSON: `path`, `recursive`, `file_extensions`: everything needed to re-render the connector |
| `desired_state` | `RUNNING`, `PAUSED` or `DELETING`; what the reconcile loop recreates |
| `created_at` | |
| `updated_at` | |
| `deleted_at` | Soft-delete |

---

## Live Connector Status

`GET /data-sources` enriches each row with the current Kafka Connect connector status by
calling `GET http://kafka-connect:8083/connectors/{connector_name}/status`. Status is not
persisted — it is fetched live on every list request.

---

## Configuration

| Env var | Default | Notes |
|---------|---------|-------|
| `SQL_DB_URL` | `postgresql+asyncpg://...` | Full DSN string |
| `KAFKA_CONNECT_URL` | `http://localhost:8083` | |
| `STORAGE_SERVICE_URL` | `http://localhost:7000` | Used for group delete enumeration |
| `CONNECTOR_RECONCILE_INTERVAL_S` | `60` | Seconds between reconcile passes; `0` disables the loop |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | — | |
| `OTEL_SERVICE_NAME` | `backend-enterprise-data-sources` | |
