# Kafka

**Version:** Apache Kafka 4.0.0 (KRaft mode — no ZooKeeper)  
**Role:** Event streaming backbone for MinIO S3 upload notifications, enterprise file
source events, and Debezium CDC from PostgreSQL.

---

## Configuration

Kafka runs in KRaft mode (combined broker + controller in a single node):

```
KAFKA_PROCESS_ROLES:  broker,controller
KAFKA_NODE_ID:        1
```

Listeners:
- `INTERNAL://broker:9092` — service-to-service (within Docker network)
- `EXTERNAL://localhost:19092` — host access (mapped to port 9092 on the host)
- `CONTROLLER://broker:29093` — KRaft controller

No ZooKeeper is required. The cluster ID is fixed in `docker-compose.dev.yaml`:
`MkU3OEVBNTcwNTJENDM2Qk`. It must stay fixed: the data volume is formatted once with it.

### Persistence

In dev and release, the broker keeps its log dir (`/var/lib/kafka/data`) on the
`broker-data` named volume, so a redeploy keeps every topic, including Kafka Connect's
`_connect-configs` / `_connect-offsets` / `_connect-status`, the schema registry's
`_schemas`, ksqlDB's command topic, and every consumer group's committed offsets.
Connectors, ksqlDB queries and sinks resume where they stopped instead of starting over.

The test compose (e2e) has no broker volume: e2e runs as the same compose project as dev
and must start from an empty broker.

### Retention

| Setting | Value | Notes |
|---------|-------|-------|
| `log.retention.hours` | `168` (7 days) | Override with `KAFKA_LOG_RETENTION_HOURS` |
| `log.retention.bytes` | `1073741824` (1 GiB) | Per partition. Override with `KAFKA_LOG_RETENTION_BYTES` |
| `log.segment.bytes` | `134217728` (128 MiB) | |
| `log.roll.hours` | `24` | |

Delete-policy topics drop data at whichever limit is hit first. Retention only removes
closed segments, so a partition peaks at `retention.bytes` + one segment (~1.1 GiB), and
data lives at most `retention.hours` + one day. Application topics have one partition
each, so the volume is bounded by roughly 1.1 GiB per topic.

Compacted topics (`_connect-*`, `_schemas`, `__consumer_offsets`) ignore these limits:
they keep the latest record per key, so they are bounded by key count (connectors, schemas,
consumer groups), not by traffic. ksqlDB's command topic keeps every statement forever by
design; it grows by a few KB per boot (the init scripts' `CREATE OR REPLACE` statements).

---

## Schema Registry

**Version:** Confluent Schema Registry 6.0.0 (port 8081)

Required by:
- Debezium JDBC sink connectors — `VALUE_FORMAT='JSON_SR'` in ksqlDB CSAS requires
  the schema to be registered
- The JDBC sink uses `JsonSchemaConverter` and would NPE without schema metadata

Schema Registry URL (within Docker network): `http://schemaregistry:8081`

---

## Kafka Connect

**Version:** Confluent Kafka Connect (included in the enterprise stack)  
**Port:** 8083 (REST API)

Connector plugins installed in the Kafka Connect image:

| Plugin | Purpose |
|--------|---------|
| `debezium-connector-postgresql` | CDC source from PostgreSQL WAL |
| Debezium JDBC sink | Writes to PostgreSQL from Kafka topics |
| PostgreSQL JDBC driver | Required by the JDBC sink |
| Camel FileWatch source | inotify-based filesystem monitoring |
| Aiven HTTP sink | Forwards Kafka messages to HTTP endpoints |

---

## Connector Configurations

System connectors (Debezium source, JDBC sinks, HTTP and RabbitMQ sinks) are upserted
by `artemis-kafka-connect-init` (a one-shot container) at every startup with
`PUT /connectors/{name}/config`, so a config change in a new release is applied to a broker
that already has the connector. Each PUT retries (including rebalance 409s), and the
container exits non-zero if one still fails. Per-data-source Camel FileSource connectors are
owned by the enterprise data sources service, which recreates any that a wiped broker lost
(see [Connector Reconciliation](../services/enterprise-data-sources.md#connector-reconciliation)).

### Debezium PostgreSQL Source

Captures `ingestion_status` rows from the PostgreSQL WAL:

```json
{
  "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
  "database.hostname": "postgres",
  "database.dbname":   "documents",
  "topic.prefix":       "apollo.ingestion.celery.results",
  "table.include.list": "public.ingestion_status",
  "plugin.name":        "pgoutput",
  "slot.name":          "ingestion_status_rep_slot",
  "publication.name":   "ingestion_status_publication",
  "publication.autocreate.mode": "disabled",
  "transforms":         "unwrap",
  "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState"
}
```

`ExtractNewRecordState` unwraps the Debezium envelope and emits a flat row matching the
table's column names. The topic name is:
`apollo.ingestion.celery.results.public.ingestion_status`

### Debezium JDBC Sink (ingested_objects)

```json
{
  "connector.class": "io.debezium.connector.jdbc.JdbcSinkConnector",
  "topics": "artemis.celery.ingested_objects",
  "connection.url": "jdbc:postgresql://postgres:5432/documents",
  "insert.mode": "upsert",
  "primary.key.mode": "record_key",
  "primary.key.fields": "id",
  "delete.enabled": "true",
  "value.converter": "io.confluent.connect.json.JsonSchemaConverter",
  "key.converter":   "io.confluent.connect.json.JsonSchemaConverter"
}
```

`delete.enabled=true` allows tombstone records (null value) to DELETE rows. The tombstone
fan-out in ksqlDB produces null-value records to this topic when `tasks.delete_document`
succeeds.

### Camel FileWatch Source

Deployed by the enterprise data sources service when a filesystem data source is registered:

```json
{
  "connector.class": "org.apache.camel.kafkaconnector.filewatch.CamelFilewatchSourceConnector",
  "camel.source.path.path": "<watch_path>",
  "transforms": "setNamespace,setGroupId,setOwner,...",
  "transforms.setNamespace.value": "<namespace_id>",
  "transforms.setGroupId.value":   "<connector_id>",
  "transforms.setOwner.value":     "<owner_id>"
}
```

SMTs inject `artemis.namespace_id`, `artemis.group_id`, and `artemis.owner_id` as Kafka
headers at the connector level — these are baked in at connector creation time and never
require per-message computation.

### Aiven HTTP Sink

Routes enterprise file events to the intake service:

```json
{
  "connector.class": "io.aiven.kafka.connect.http.HttpSinkConnector",
  "http.url": "http://backend-enterprise-intake:9000/intake",
  "http.headers.content.type": "application/json",
  "topics": "artemis.datasource.filesystem.intake",
  "consumer.override.auto.offset.reset": "earliest"
}
```

The intake sink starts at `earliest`, so files a recreated connector produces before the
sink's consumer group is positioned are not skipped. Replays are safe because intake
dedups on `(namespace_id, path, sha256)`. The RabbitMQ sink deliberately stays at `latest`:
replaying it would dispatch Celery tasks again.

`http.headers.content.type=application/json` is required — Starlette 1.x rejects requests
without an explicit Content-Type header (added when fastmcp pulled in a newer Starlette).

---

## Topics

See [Event Topology](../architecture/event-topology.md) for the full topic list with
producers, consumers, and key formats.

---

## Accessing Kafka

From a host machine (dev):
```bash
# List topics
kafka-topics.sh --bootstrap-server localhost:9092 --list

# Consume from a topic
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic artemis.ingestion.storage.s3 --from-beginning
```

With the `dev-tools` profile, Kafka UI is available at `http://localhost:18080`.
