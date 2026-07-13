"""Write Service.

Exposes CRUD-style endpoints for the `products` table in PostgreSQL.
This is the "command" side of the CQRS pattern: all writes are made here,
and PostgreSQL's write-ahead log (WAL) is tailed by Debezium to propagate
changes downstream to the read-service via Kafka.
"""
from typing import Optional

import psycopg2
import psycopg2.extras
from fastapi import FastAPI, HTTPException, Response

from app import db
from app.models import ProductCreate, ProductUpdate, ProductResponse

app = FastAPI(title="Write Service", version="1.0.0")


@app.on_event("startup")
def on_startup() -> None:
    db.init_pool()


@app.on_event("shutdown")
def on_shutdown() -> None:
    db.close_pool()


def _row_to_response(row) -> ProductResponse:
    return ProductResponse(
        id=row["id"],
        name=row["name"],
        price=float(row["price"]),
        category=row["category"],
        stock=row["stock"],
        createdAt=row["created_at"].isoformat() if row["created_at"] else None,
        updatedAt=row["updated_at"].isoformat() if row["updated_at"] else None,
        deletedAt=row["deleted_at"].isoformat() if row["deleted_at"] else None,
    )


@app.get("/health")
def health():
    conn = None
    try:
        conn = db.get_conn()
        cur = conn.cursor()
        cur.execute("SELECT 1")
        cur.close()
        return {"status": "healthy"}
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    finally:
        if conn is not None:
            db.put_conn(conn)


@app.post("/api/products", response_model=ProductResponse, status_code=201)
def create_product(product: ProductCreate):
    conn = db.get_conn()
    try:
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute(
            """
            INSERT INTO products (name, price, category, stock)
            VALUES (%s, %s, %s, %s)
            RETURNING id, name, price, category, stock, created_at, updated_at, deleted_at
            """,
            (product.name, product.price, product.category, product.stock),
        )
        row = cur.fetchone()
        conn.commit()
        cur.close()
        return _row_to_response(row)
    except Exception as exc:  # noqa: BLE001
        conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        db.put_conn(conn)


@app.get("/api/products/{product_id}", response_model=ProductResponse)
def get_product(product_id: int):
    conn = db.get_conn()
    try:
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute("SELECT * FROM products WHERE id = %s", (product_id,))
        row = cur.fetchone()
        cur.close()
        if not row:
            raise HTTPException(status_code=404, detail="Product not found")
        return _row_to_response(row)
    finally:
        db.put_conn(conn)


@app.put("/api/products/{product_id}", response_model=ProductResponse)
def update_product(product_id: int, product: ProductUpdate):
    conn = db.get_conn()
    try:
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute(
            "SELECT id FROM products WHERE id = %s AND deleted_at IS NULL", (product_id,)
        )
        if not cur.fetchone():
            raise HTTPException(status_code=404, detail="Product not found")

        cur.execute(
            """
            UPDATE products
            SET name = %s, price = %s, category = %s, stock = %s, updated_at = NOW()
            WHERE id = %s
            RETURNING id, name, price, category, stock, created_at, updated_at, deleted_at
            """,
            (product.name, product.price, product.category, product.stock, product_id),
        )
        row = cur.fetchone()
        conn.commit()
        cur.close()
        return _row_to_response(row)
    except HTTPException:
        conn.rollback()
        raise
    except Exception as exc:  # noqa: BLE001
        conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        db.put_conn(conn)


@app.delete("/api/products/{product_id}", status_code=204)
def delete_product(product_id: int):
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT id FROM products WHERE id = %s AND deleted_at IS NULL", (product_id,)
        )
        if not cur.fetchone():
            raise HTTPException(status_code=404, detail="Product not found")

        cur.execute(
            "UPDATE products SET deleted_at = NOW(), updated_at = NOW() WHERE id = %s",
            (product_id,),
        )
        conn.commit()
        cur.close()
        return Response(status_code=204)
    except HTTPException:
        conn.rollback()
        raise
    except Exception as exc:  # noqa: BLE001
        conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        db.put_conn(conn)
