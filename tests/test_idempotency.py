"""Unit test verifying the read-service Kafka consumer is idempotent.

This test does NOT require the docker-compose stack to be running. It
imports the read-service consumer module directly, swaps in an in-memory
mongomock client instead of a real MongoDB connection, and feeds it two
Kafka messages that represent the *same* logical change-data-capture event
(identical LSN, record id, and operation) delivered twice -- simulating
Kafka's at-least-once delivery guarantee.
"""
import json
import os
import sys
from unittest.mock import MagicMock, patch

import mongomock

# Make the read-service "app" package importable from the tests directory.
READ_SERVICE_PATH = os.path.join(os.path.dirname(__file__), "..", "read-service")
sys.path.insert(0, os.path.abspath(READ_SERVICE_PATH))


class FakeMessage:
    def __init__(self, key: bytes, value: bytes, offset: int):
        self._key = key
        self._value = value
        self._offset = offset

    def key(self):
        return self._key

    def value(self):
        return self._value

    def offset(self):
        return self._offset

    def error(self):
        return None


def _build_consumer():
    with patch("app.consumer.MongoClient", mongomock.MongoClient), patch(
        "app.consumer.Consumer", MagicMock()
    ):
        from app.consumer import ProductConsumer

        return ProductConsumer()


def _cdc_message(op: str, product_id: int, offset: int, lsn: int = 555, **after_overrides):
    key = json.dumps({"id": product_id}).encode()
    after = {
        "id": product_id,
        "name": "Idempotency Test Product",
        "price": 19.99,
        "category": "Test",
        "stock": 3,
        "created_at": None,
        "updated_at": None,
        "deleted_at": None,
    }
    after.update(after_overrides)
    value = json.dumps(
        {
            "payload": {
                "op": op,
                "after": after if op != "d" else None,
                "before": after if op == "d" else None,
                "source": {"lsn": lsn},
                "ts_ms": 1700000000000,
            }
        }
    ).encode()
    return FakeMessage(key, value, offset)


def test_duplicate_create_event_produces_single_document():
    consumer = _build_consumer()

    msg1 = _cdc_message("c", product_id=1, offset=1, lsn=1000)
    msg2 = _cdc_message("c", product_id=1, offset=2, lsn=1000)  # exact duplicate

    consumer._process_message(msg1)
    consumer._process_message(msg2)

    assert consumer.products.count_documents({"id": 1}) == 1
    assert consumer.processed_events.count_documents({}) == 1


def test_distinct_events_are_both_applied():
    consumer = _build_consumer()

    create_msg = _cdc_message("c", product_id=2, offset=1, lsn=2000)
    update_msg = _cdc_message("u", product_id=2, offset=2, lsn=2001, stock=99)

    consumer._process_message(create_msg)
    consumer._process_message(update_msg)

    doc = consumer.products.find_one({"id": 2})
    assert doc is not None
    assert doc["stock"] == 99
    assert consumer.processed_events.count_documents({}) == 2


def test_delete_event_removes_document():
    consumer = _build_consumer()

    create_msg = _cdc_message("c", product_id=3, offset=1, lsn=3000)
    delete_msg = _cdc_message("d", product_id=3, offset=2, lsn=3001)

    consumer._process_message(create_msg)
    assert consumer.products.count_documents({"id": 3}) == 1

    consumer._process_message(delete_msg)
    assert consumer.products.count_documents({"id": 3}) == 0


def test_tombstone_message_removes_document():
    consumer = _build_consumer()

    create_msg = _cdc_message("c", product_id=4, offset=1, lsn=4000)
    consumer._process_message(create_msg)
    assert consumer.products.count_documents({"id": 4}) == 1

    tombstone = FakeMessage(json.dumps({"id": 4}).encode(), None, offset=2)
    consumer._process_message(tombstone)
    assert consumer.products.count_documents({"id": 4}) == 0
