"""Kafka consumer for the read-service.

Consumes Debezium change-data-capture events emitted for the
`public.products` PostgreSQL table and projects them into a denormalized
MongoDB `products` collection.

Responsibilities:
  * Idempotent processing (dedupe on lsn + record id + operation)
  * Handling create / read-snapshot / update / delete events
  * Handling Debezium tombstone records (key present, value is null)
  * Tracking simple sync-status metrics (offset, total processed, lag)
  * Supporting a full offset reset ("re-sync from scratch")
"""
from __future__ import annotations

import json
import os
import threading
from datetime import datetime, timezone
from typing import Optional

from confluent_kafka import Consumer, OFFSET_BEGINNING
from pymongo import MongoClient
from pymongo.errors import DuplicateKeyError

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "pg-server.public.products")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "read-service-consumer-group")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongo:27017")
MONGO_DB = os.getenv("MONGO_DB", "products_read_db")


class SyncState:
    """Thread-safe holder for simple sync/monitoring metrics."""

    def __init__(self) -> None:
        self.total_events_processed = 0
        self.last_processed_offset = -1
        self._lock = threading.Lock()

    def increment(self, offset: int) -> None:
        with self._lock:
            self.total_events_processed += 1
            self.last_processed_offset = offset

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "totalEventsProcessed": self.total_events_processed,
                "lastProcessedOffset": self.last_processed_offset,
            }


sync_state = SyncState()


def _epoch_to_iso(value) -> Optional[str]:
    """Convert Debezium microsecond/millisecond epoch timestamps to ISO 8601."""
    if value is None:
        return None
    if isinstance(value, str):
        return value
    try:
        value = float(value)
        # Debezium MicroTimestamp -> microseconds since epoch.
        # Heuristic: values > 10^14 are almost certainly microseconds.
        if value > 1e14:
            seconds = value / 1_000_000
        elif value > 1e11:
            seconds = value / 1_000
        else:
            seconds = value
        return datetime.fromtimestamp(seconds, tz=timezone.utc).isoformat()
    except Exception:  # noqa: BLE001
        return None


class ProductConsumer:
    def __init__(self) -> None:
        self.mongo_client = MongoClient(MONGO_URI)
        self.db = self.mongo_client[MONGO_DB]
        self.products = self.db["products"]
        self.processed_events = self.db["processed_events"]

        # Idempotency: unique index prevents a duplicate event from being
        # applied twice, even under at-least-once delivery semantics.
        self.processed_events.create_index("event_key", unique=True)
        self.products.create_index("id", unique=True)

        self.consumer_config = {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "group.id": KAFKA_GROUP_ID,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
        }
        self.consumer = Consumer(self.consumer_config)

        self._reset_requested = threading.Event()
        self._running = True
        self._thread: Optional[threading.Thread] = None

    # -- lifecycle -----------------------------------------------------
    def start(self) -> threading.Thread:
        self.consumer.subscribe([KAFKA_TOPIC])
        self._thread = threading.Thread(target=self._run_loop, daemon=True)
        self._thread.start()
        return self._thread

    def stop(self) -> None:
        self._running = False
        try:
            self.consumer.close()
        except Exception:  # noqa: BLE001
            pass

    def request_reset(self) -> None:
        """Trigger a full re-sync by seeking all partitions to the beginning."""
        self._reset_requested.set()

    # -- consume loop ----------------------------------------------------
    def _run_loop(self) -> None:
        while self._running:
            if self._reset_requested.is_set():
                self._do_reset()
                self._reset_requested.clear()

            try:
                msg = self.consumer.poll(timeout=1.0)
            except Exception:  # noqa: BLE001
                continue

            if msg is None:
                continue
            if msg.error():
                continue

            try:
                self._process_message(msg)
            except Exception as exc:  # noqa: BLE001
                # In production this would route to a Dead-Letter-Queue
                # topic after N retries. Logged here for visibility.
                print(f"[read-service] error processing message: {exc}")

    def _do_reset(self) -> None:
        try:
            partitions = self.consumer.assignment()
            if not partitions:
                self.consumer.poll(timeout=1.0)
                partitions = self.consumer.assignment()

            for partition in partitions:
                partition.offset = OFFSET_BEGINNING
            if partitions:
                self.consumer.assign(partitions)
                for partition in partitions:
                    self.consumer.seek(partition)
            print("[read-service] consumer offsets reset to beginning")
        except Exception as exc:  # noqa: BLE001
            print(f"[read-service] error resetting offsets: {exc}")

    # -- message handling --------------------------------------------------
    def _process_message(self, msg) -> None:
        offset = msg.offset()
        key_bytes = msg.key()
        value_bytes = msg.value()

        key = None
        if key_bytes:
            try:
                key = json.loads(key_bytes)
            except json.JSONDecodeError:
                key = None

        key_id = key.get("id") if key else None

        # Tombstone record: Debezium emits this after a hard-delete `d` event
        # (when tombstones.on.delete=true) so that log-compacted topics can
        # purge the key. The document should already be removed by the `d`
        # event, but we handle it defensively in case it arrives standalone.
        if value_bytes is None:
            if key_id is not None:
                self.products.delete_one({"id": key_id})
            sync_state.increment(offset)
            return

        try:
            envelope = json.loads(value_bytes)
        except json.JSONDecodeError:
            sync_state.increment(offset)
            return

        # Support both schema-enabled ({"schema":..,"payload":..}) and
        # schema-less (flat payload) JSON converter output.
        payload = envelope.get("payload", envelope) if isinstance(envelope, dict) else {}

        op = payload.get("op")
        after = payload.get("after")
        before = payload.get("before")
        source = payload.get("source") or {}
        lsn = source.get("lsn")

        record_id = None
        if after and after.get("id") is not None:
            record_id = after["id"]
        elif before and before.get("id") is not None:
            record_id = before["id"]
        elif key_id is not None:
            record_id = key_id

        # Idempotency key: prefer the durable LSN (unique per WAL position)
        # combined with the record id and operation type. Fall back to the
        # Kafka offset if no LSN is present (e.g. malformed/test messages).
        dedupe_token = lsn if lsn is not None else f"offset:{offset}"
        event_key = f"{dedupe_token}-{record_id}-{op}"

        try:
            self.processed_events.insert_one(
                {"event_key": event_key, "processed_at": datetime.now(timezone.utc)}
            )
        except DuplicateKeyError:
            # Already applied this exact change once before -> skip silently.
            sync_state.increment(offset)
            return

        if op in ("c", "r", "u"):
            self._upsert_product(after)
        elif op == "d":
            if record_id is not None:
                self.products.delete_one({"id": record_id})

        sync_state.increment(offset)

    def _upsert_product(self, after: Optional[dict]) -> None:
        if not after:
            return
        doc = {
            "id": after.get("id"),
            "name": after.get("name"),
            "price": after.get("price"),
            "category": after.get("category"),
            "stock": after.get("stock"),
            "createdAt": _epoch_to_iso(after.get("created_at")),
            "updatedAt": _epoch_to_iso(after.get("updated_at")),
            "deletedAt": _epoch_to_iso(after.get("deleted_at")) if after.get("deleted_at") else None,
        }
        self.products.update_one({"id": doc["id"]}, {"$set": doc}, upsert=True)

    # -- monitoring --------------------------------------------------------
    def get_consumer_lag(self) -> int:
        try:
            partitions = self.consumer.assignment()
            if not partitions:
                return 0
            total_lag = 0
            for partition in partitions:
                low, high = self.consumer.get_watermark_offsets(
                    partition, timeout=2.0, cached=True
                )
                try:
                    position = self.consumer.position([partition])
                    current = (
                        position[0].offset
                        if position and position[0].offset is not None and position[0].offset >= 0
                        else low
                    )
                except Exception:  # noqa: BLE001
                    current = low
                total_lag += max(high - current, 0)
            return total_lag
        except Exception:  # noqa: BLE001
            return 0
