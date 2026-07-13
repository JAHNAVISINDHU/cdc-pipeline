-- schema.sql
-- Initializes the products table used by the write-service and
-- configures it for Debezium logical replication.

CREATE TABLE IF NOT EXISTS public.products (
    id          SERIAL PRIMARY KEY,
    name        VARCHAR(255)   NOT NULL,
    price       NUMERIC(10, 2) NOT NULL,
    category    VARCHAR(100)   NOT NULL,
    stock       INTEGER        NOT NULL,
    created_at  TIMESTAMP      DEFAULT NOW(),
    updated_at  TIMESTAMP      DEFAULT NOW(),
    deleted_at  TIMESTAMP      NULL
);

-- REPLICA IDENTITY FULL ensures the "before" image contains all columns,
-- which Debezium needs to correctly emit update/delete events (including
-- old values) even when there is no unique/candidate key change.
ALTER TABLE public.products REPLICA IDENTITY FULL;

-- Helpful index for category-based read queries once mirrored into Mongo,
-- and for search patterns on the source table itself.
CREATE INDEX IF NOT EXISTS idx_products_category ON public.products (category);
CREATE INDEX IF NOT EXISTS idx_products_deleted_at ON public.products (deleted_at);
