"""Integration tests for the read-service and the end-to-end CDC pipeline.

These require the full docker-compose stack to be running, including a
registered Debezium connector (`./setup-debezium.sh`). Tests are skipped
automatically if the services are not reachable.
"""
import time
import uuid

import requests

from conftest import wait_until


def _create_product(write_base_url, **overrides):
    payload = {
        "name": f"Test Product {uuid.uuid4().hex[:8]}",
        "price": 9.99,
        "category": "TestCategory",
        "stock": 5,
    }
    payload.update(overrides)
    resp = requests.post(f"{write_base_url}/api/products", json=payload)
    assert resp.status_code == 201
    return resp.json()


def test_create_event_syncs_to_mongo(write_base_url, read_base_url):
    product = _create_product(write_base_url, name="Laptop Pro Sync Test")
    product_id = product["id"]

    def check():
        resp = requests.get(
            f"{read_base_url}/api/products/search",
            params={"query": "Laptop Pro Sync Test"},
        )
        if resp.status_code == 200 and any(p["id"] == product_id for p in resp.json()):
            return resp.json()
        return None

    result = wait_until(check, timeout=20, interval=1)
    assert result is not None, "Product was not synced to MongoDB within timeout"


def test_update_event_syncs_to_mongo(write_base_url, read_base_url):
    product = _create_product(write_base_url, name="Sync Update Widget")
    product_id = product["id"]

    wait_until(
        lambda: requests.get(f"{read_base_url}/api/products/{product_id}").status_code == 200,
        timeout=20,
    )

    requests.put(
        f"{write_base_url}/api/products/{product_id}",
        json={"name": "Sync Update Widget v2", "price": 15.5, "category": "TestCategory", "stock": 3},
    )

    def check():
        resp = requests.get(f"{read_base_url}/api/products/{product_id}")
        if resp.status_code == 200 and resp.json().get("name") == "Sync Update Widget v2":
            return resp.json()
        return None

    result = wait_until(check, timeout=20, interval=1)
    assert result is not None, "Update was not synced to MongoDB within timeout"
    assert result["price"] == 15.5


def test_soft_delete_event_syncs_to_mongo(write_base_url, read_base_url):
    product = _create_product(write_base_url, name="Sync Delete Widget")
    product_id = product["id"]

    wait_until(
        lambda: requests.get(f"{read_base_url}/api/products/{product_id}").status_code == 200,
        timeout=20,
    )

    requests.delete(f"{write_base_url}/api/products/{product_id}")

    def check():
        resp = requests.get(f"{read_base_url}/api/products/{product_id}")
        if resp.status_code == 404:
            return True
        if resp.status_code == 200 and resp.json().get("deletedAt"):
            return True
        return False

    result = wait_until(check, timeout=20, interval=1)
    assert result, "Soft delete was not synced to MongoDB within timeout"


def test_search_products(write_base_url, read_base_url):
    # Use a single unique, contiguous tag embedded in each target product's
    # name so the substring/regex search on the read-service reliably
    # matches only these two products, regardless of other test data.
    unique = uuid.uuid4().hex[:8]
    tag = f"srchtag{unique}"
    _create_product(write_base_url, name=f"Laptop {tag}")
    _create_product(write_base_url, name=f"{tag} Keyboard")
    _create_product(write_base_url, name="Gaming Mouse Unrelated Item")

    def check():
        resp = requests.get(f"{read_base_url}/api/products/search", params={"query": tag})
        if resp.status_code == 200 and len(resp.json()) >= 2:
            return resp.json()
        return None

    result = wait_until(check, timeout=20, interval=1)
    assert result is not None
    names = [p["name"] for p in result]
    assert any("Laptop" in n for n in names)
    assert any("Keyboard" in n for n in names)
    assert all("Unrelated" not in n for n in names)


def test_filter_by_category(write_base_url, read_base_url):
    unique = uuid.uuid4().hex[:6]
    category = f"Electronics-{unique}"
    _create_product(write_base_url, name="Item A", category=category)
    _create_product(write_base_url, name="Item B", category=category)

    def check():
        resp = requests.get(f"{read_base_url}/api/products/category/{category}")
        if resp.status_code == 200 and len(resp.json()) >= 2:
            return resp.json()
        return None

    result = wait_until(check, timeout=20, interval=1)
    assert result is not None
    assert all(p["category"] == category for p in result)


def test_sync_status_endpoint(read_base_url):
    resp = requests.get(f"{read_base_url}/api/sync/status")
    assert resp.status_code == 200
    body = resp.json()
    assert "consumerLag" in body
    assert "lastProcessedOffset" in body
    assert "totalEventsProcessed" in body
    assert body["consumerLag"] >= 0
    assert body["totalEventsProcessed"] >= 0


def test_sync_status_increments_after_new_event(write_base_url, read_base_url):
    before = requests.get(f"{read_base_url}/api/sync/status").json()
    _create_product(write_base_url, name="Increment Check Product")

    def check():
        after = requests.get(f"{read_base_url}/api/sync/status").json()
        if after["totalEventsProcessed"] > before["totalEventsProcessed"]:
            return after
        return None

    result = wait_until(check, timeout=20, interval=1)
    assert result is not None, "totalEventsProcessed did not increment"


def test_reset_offset_resyncs_mongo(write_base_url, read_base_url):
    products = [_create_product(write_base_url, name=f"Resync Item {i}") for i in range(3)]

    for product in products:
        wait_until(
            lambda pid=product["id"]: requests.get(
                f"{read_base_url}/api/products/{pid}"
            ).status_code
            == 200,
            timeout=20,
        )

    reset_resp = requests.post(f"{read_base_url}/api/sync/reset")
    assert reset_resp.status_code == 202

    def check():
        for product in products:
            resp = requests.get(f"{read_base_url}/api/products/{product['id']}")
            if resp.status_code != 200:
                return None
        return True

    result = wait_until(check, timeout=30, interval=2)
    assert result, "Products were not restored after offset reset"
