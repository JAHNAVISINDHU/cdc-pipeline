"""Read Service.

Exposes read-only, denormalized query endpoints backed by MongoDB, plus
monitoring/administration endpoints for the underlying Kafka consumer.
This is the "query" side of the CQRS pattern.
"""
from typing import Optional

from fastapi import FastAPI, HTTPException, Query, Response

from app.consumer import ProductConsumer, sync_state

app = FastAPI(title="Read Service", version="1.0.0")

consumer_instance: Optional[ProductConsumer] = None


@app.on_event("startup")
def on_startup() -> None:
    global consumer_instance
    consumer_instance = ProductConsumer()
    consumer_instance.start()


@app.on_event("shutdown")
def on_shutdown() -> None:
    if consumer_instance is not None:
        consumer_instance.stop()


def _serialize(doc: dict) -> dict:
    doc = dict(doc)
    doc.pop("_id", None)
    return doc


@app.get("/health")
def health():
    return {"status": "healthy"}


@app.get("/api/products/search")
def search_products(query: str = Query(..., min_length=1)):
    regex = {"$regex": query, "$options": "i"}
    cursor = consumer_instance.products.find(
        {"$or": [{"name": regex}, {"category": regex}]}
    )
    return [_serialize(doc) for doc in cursor]


@app.get("/api/products/category/{category}")
def filter_by_category(category: str):
    cursor = consumer_instance.products.find({"category": category})
    return [_serialize(doc) for doc in cursor]


@app.get("/api/products/{product_id}")
def get_product(product_id: int):
    doc = consumer_instance.products.find_one({"id": product_id})
    if not doc:
        raise HTTPException(status_code=404, detail="Product not found")
    return _serialize(doc)


@app.get("/api/sync/status")
def sync_status():
    snapshot = sync_state.snapshot()
    lag = consumer_instance.get_consumer_lag()
    return {
        "consumerLag": lag,
        "lastProcessedOffset": snapshot["lastProcessedOffset"],
        "totalEventsProcessed": snapshot["totalEventsProcessed"],
    }


@app.post("/api/sync/reset", status_code=202)
def reset_sync():
    consumer_instance.request_reset()
    return Response(status_code=202)
