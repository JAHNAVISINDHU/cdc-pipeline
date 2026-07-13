"""Integration tests for the write-service.

These require the full docker-compose stack to be running
(`docker-compose up -d --build`). They are automatically skipped if the
write-service is not reachable.
"""
import requests


def test_create_product(write_base_url):
    payload = {"name": "Laptop Pro", "price": 1299.99, "category": "Electronics", "stock": 10}
    resp = requests.post(f"{write_base_url}/api/products", json=payload)
    assert resp.status_code == 201
    body = resp.json()
    assert body["name"] == payload["name"]
    assert body["price"] == payload["price"]
    assert body["category"] == payload["category"]
    assert body["stock"] == payload["stock"]
    assert body["deletedAt"] is None
    assert "id" in body
    assert "createdAt" in body
    assert "updatedAt" in body


def test_update_product(write_base_url):
    create_resp = requests.post(
        f"{write_base_url}/api/products",
        json={"name": "Gaming Mouse", "price": 49.99, "category": "Electronics", "stock": 25},
    )
    assert create_resp.status_code == 201
    product_id = create_resp.json()["id"]

    update_payload = {"name": "Gaming Mouse RGB", "price": 59.99, "category": "Electronics", "stock": 20}
    update_resp = requests.put(f"{write_base_url}/api/products/{product_id}", json=update_payload)
    assert update_resp.status_code == 200
    body = update_resp.json()
    assert body["name"] == "Gaming Mouse RGB"
    assert body["price"] == 59.99
    assert body["stock"] == 20


def test_soft_delete_product(write_base_url):
    create_resp = requests.post(
        f"{write_base_url}/api/products",
        json={"name": "Old Keyboard", "price": 19.99, "category": "Electronics", "stock": 5},
    )
    assert create_resp.status_code == 201
    product_id = create_resp.json()["id"]

    delete_resp = requests.delete(f"{write_base_url}/api/products/{product_id}")
    assert delete_resp.status_code == 204

    get_resp = requests.get(f"{write_base_url}/api/products/{product_id}")
    assert get_resp.status_code == 200
    assert get_resp.json()["deletedAt"] is not None


def test_update_nonexistent_product_returns_404(write_base_url):
    resp = requests.put(
        f"{write_base_url}/api/products/999999999",
        json={"name": "Ghost", "price": 1.0, "category": "None", "stock": 0},
    )
    assert resp.status_code == 404


def test_delete_nonexistent_product_returns_404(write_base_url):
    resp = requests.delete(f"{write_base_url}/api/products/999999999")
    assert resp.status_code == 404
