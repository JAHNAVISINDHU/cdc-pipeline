# CDC Pipeline: PostgreSQL → Debezium → Kafka → MongoDB

A real-time Change Data Capture (CDC) pipeline that synchronizes a normalized
PostgreSQL OLTP database with a denormalized MongoDB read model, using
Debezium and Apache Kafka as the streaming backbone. Implements a CQRS-style
architecture with separate **write-service** (commands) and **read-service**
(queries), both written in Python (FastAPI).

```
┌───────────────┐  writes   ┌────────────┐  WAL   ┌───────────┐  events  ┌────────────┐  consume  ┌──────────────┐  writes  ┌─────────┐
│  Write Service │ ────────▶ │ PostgreSQL │ ─────▶ │ Debezium  │ ───────▶ │   Kafka    │ ────────▶ │ Read Service │ ───────▶ │ MongoDB │
│   (FastAPI)    │           │  (source)  │        │ Connector │          │  (broker)  │           │  (FastAPI)   │          │ (read)  │
└───────────────┘           └────────────┘        └───────────┘          └────────────┘           └──────────────┘          └─────────┘
```

## Architecture

- **write-service** (port `8080`): exposes `POST/PUT/DELETE /api/products` and
  writes directly to PostgreSQL. It knows nothing about Kafka or MongoDB.
- **PostgreSQL**: the source of truth. Configured with `wal_level=logical` and
  `REPLICA IDENTITY FULL` on `products` so Debezium can tail the WAL.
- **Debezium (Kafka Connect)**: reads the WAL and publishes JSON change events
  (`create`/`update`/`delete`) to the Kafka topic `pg-server.public.products`.
- **Kafka + Zookeeper**: durable, ordered event log between the two services.
- **read-service** (port `8081`): a Kafka consumer running in a background
  thread projects events into a denormalized MongoDB `products` collection,
  and exposes `GET /api/products/search`, `GET /api/products/category/{c}`,
  `GET /api/sync/status`, and `POST /api/sync/reset`.
- **MongoDB**: the read model, optimized for the read-service's query patterns.

## Prerequisites

- Docker and Docker Compose (v2+)
- ~4GB of free RAM for the containers
- `curl` (used by `setup-debezium.sh`)

## Quick Start

```bash
# 1. Copy environment variables (defaults work out of the box)
cp .env.example .env

# 2. Build and start every service
docker-compose up -d --build

# 3. Wait for all containers to report healthy
docker-compose ps -a

# 4. Register the Debezium connector once Kafka Connect is healthy
chmod +x setup-debezium.sh
./setup-debezium.sh

# 5. Verify the connector is running
curl http://localhost:8083/connectors/products-connector/status
```

It can take 1-3 minutes for every container to become healthy the first
time (image pulls + Kafka/Zookeeper startup). Re-run `docker-compose ps -a`
until all services show `healthy`.

## Trying It Out

Create a product via the write-service:

```bash
curl -X POST http://localhost:8080/api/products \
  -H "Content-Type: application/json" \
  -d '{"name": "Laptop Pro", "price": 1299.99, "category": "Electronics", "stock": 10}'
```

Within a few seconds it should appear in the read-service:

```bash
curl "http://localhost:8081/api/products/search?query=Laptop"
curl "http://localhost:8081/api/products/category/Electronics"
```

Update it:

```bash
curl -X PUT http://localhost:8080/api/products/1 \
  -H "Content-Type: application/json" \
  -d '{"name": "Laptop Pro v2", "price": 1199.99, "category": "Electronics", "stock": 8}'
```

Soft-delete it:

```bash
curl -X DELETE http://localhost:8080/api/products/1
```

Check pipeline health:

```bash
curl http://localhost:8081/api/sync/status
```

Force a full re-sync of the read model from the beginning of the topic:

```bash
curl -X POST http://localhost:8081/api/sync/reset
```

## API Reference

### Write Service (`http://localhost:8080`)

| Method | Path                    | Description                          |
|--------|-------------------------|--------------------------------------|
| GET    | `/health`               | Health check (verifies DB connectivity) |
| POST   | `/api/products`         | Create a product → `201`             |
| GET    | `/api/products/{id}`    | Fetch a single product               |
| PUT    | `/api/products/{id}`    | Update a product → `200`             |
| DELETE | `/api/products/{id}`    | Soft-delete (`deleted_at`) → `204`   |

### Read Service (`http://localhost:8081`)

| Method | Path                                | Description                              |
|--------|-------------------------------------|-------------------------------------------|
| GET    | `/health`                           | Health check                              |
| GET    | `/api/products/search?query=...`   | Text search on `name` / `category`        |
| GET    | `/api/products/category/{category}`| Filter by exact category                  |
| GET    | `/api/products/{id}`                | Fetch a single synced product             |
| GET    | `/api/sync/status`                  | `{consumerLag, lastProcessedOffset, totalEventsProcessed}` |
| POST   | `/api/sync/reset`                   | `202` — seeks the consumer back to offset 0, triggering a full re-sync |

## How CDC Events Are Handled

Debezium emits an envelope like:

```json
{
  "payload": {
    "op": "u",
    "before": { "...": "..." },
    "after": { "id": 1, "name": "...", "price": 1199.99, "...": "..." },
    "source": { "lsn": 123456789, "...": "..." },
    "ts_ms": 1717000000000
  }
}
```

- `op = "c"` / `"r"` (create / read-snapshot) → upsert into MongoDB.
- `op = "u"` (update, including soft-deletes which set `deleted_at`) → upsert.
- `op = "d"` (hard delete) → remove the MongoDB document.
- **Tombstone** (Kafka message with a key but `null` value, emitted after a
  `d` event because `tombstones.on.delete=true`) → removal is applied
  defensively again, in case it arrives independently of the `d` event.

### Idempotency

Kafka guarantees **at-least-once** delivery, so the same event can be
delivered to the consumer more than once (e.g. after a consumer restart
before offsets were committed). To stay idempotent, every processed event is
recorded in a MongoDB `processed_events` collection keyed by:

```
event_key = f"{lsn}-{record_id}-{op}"
```

`lsn` (PostgreSQL's Log Sequence Number) is unique per WAL position, so this
key uniquely identifies one logical change. A unique index on `event_key`
means a duplicate `insert_one` raises `DuplicateKeyError`, which the consumer
catches and simply skips — the event's effects are never applied twice.

### Consumer Lag / Sync Status

`GET /api/sync/status` reports:

- `totalEventsProcessed`: count of CDC events applied since the read-service
  started (in-memory counter).
- `lastProcessedOffset`: the Kafka offset of the last message handled.
- `consumerLag`: `high_watermark - current_offset`, summed across assigned
  partitions, computed via `confluent_kafka`'s `get_watermark_offsets`. In a
  production deployment this would instead be scraped from Kafka via
  Prometheus/Grafana (e.g. `kafka-consumer-groups.sh --describe`).

### Offset Reset / Full Re-sync

`POST /api/sync/reset` sets an internal flag that the consumer thread checks
on its next poll loop iteration; it then seeks all assigned partitions back
to `OFFSET_BEGINNING`. Because the consumer re-applies events idempotently,
replaying the whole topic safely rebuilds the MongoDB collection from
scratch (useful for recovering from data loss or logic bugs in the
projection).

## Repository Layout

```
.
├── docker-compose.yml       # All 7 services with health checks
├── .env.example             # Documented environment variables
├── schema.sql                # products table + logical replication setup
├── setup-debezium.sh          # Registers the Debezium PostgreSQL connector
├── write-service/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── app/
│       ├── main.py           # FastAPI routes
│       ├── db.py             # Connection pool
│       └── models.py         # Pydantic schemas
├── read-service/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── app/
│       ├── main.py           # FastAPI routes
│       └── consumer.py       # Kafka consumer / idempotent projector
└── tests/
    ├── requirements.txt
    ├── conftest.py
    ├── test_write_service.py    # Integration tests (requires running stack)
    ├── test_read_service.py     # Integration + end-to-end CDC tests
    └── test_idempotency.py      # Unit tests (mongomock, no stack required)
```

## Running Tests

Unit tests (idempotency logic) run without any infrastructure:

```bash
pip install -r tests/requirements.txt
pip install -r read-service/requirements.txt
cd tests && pytest test_idempotency.py -v
```

Integration tests require the full stack to be up and the connector
registered (they auto-skip otherwise):

```bash
docker-compose up -d --build
./setup-debezium.sh
pip install -r tests/requirements.txt
cd tests && pytest -v
```

## Troubleshooting

- **Debezium connector fails to start**: check
  `docker-compose logs connect`. Common causes: wrong Postgres credentials,
  `wal_level` not set to `logical` (verify with `docker exec -it cdc-postgres
  psql -U user -d products_db -c "SHOW wal_level;"`), or the connector was
  already registered (safe to ignore a `409` from `setup-debezium.sh`).
- **Inspecting raw Kafka messages**:
  ```bash
  docker exec -it cdc-kafka kafka-console-consumer \
    --bootstrap-server localhost:29092 \
    --topic pg-server.public.products \
    --from-beginning
  ```
- **Read-service not syncing**: confirm the connector is `RUNNING`
  (`curl http://localhost:8083/connectors/products-connector/status`), then
  check `docker-compose logs read-service` for consumer errors.
- **Resetting everything**: `docker-compose down -v` removes volumes
  (Postgres + Mongo data) for a clean slate.

## Production Considerations (Not Implemented Here, By Design)

- **Schema Registry**: production systems would use Avro/Protobuf with
  Confluent Schema Registry instead of plain JSON, for safer schema evolution.
- **Dead-Letter Queue**: messages that repeatedly fail processing should be
  routed to a DLQ topic instead of being retried forever or dropped silently.
- **Consumer lag monitoring**: use Prometheus + Grafana against Kafka's
  consumer group offsets rather than the simplified `/api/sync/status`
  endpoint here.
