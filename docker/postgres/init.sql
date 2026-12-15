-- Schema for the Retail & Operations Intelligence Platform.
--
-- This file is idempotent: every statement can run any number of times.
-- It is applied by Docker on first start AND by src/db/migrate.py at the
-- start of every pipeline run, so a brand-new Azure database needs no
-- manual setup step.
--
-- Source data: UCI Online Retail II (one row = one invoice line).

CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

-- ============================================================
-- BRONZE: raw, every source column TEXT
-- ============================================================

CREATE TABLE IF NOT EXISTS bronze.pipeline_runs (
    run_id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    flow_name           TEXT,
    started_at          TIMESTAMPTZ DEFAULT NOW(),
    finished_at         TIMESTAMPTZ,
    status              TEXT,
    records_loaded      INT,
    records_quarantined INT DEFAULT 0,
    error_message       TEXT
);

ALTER TABLE bronze.pipeline_runs ADD COLUMN IF NOT EXISTS source_rows    INT;
ALTER TABLE bronze.pipeline_runs ADD COLUMN IF NOT EXISTS source_sha256  TEXT;
ALTER TABLE bronze.pipeline_runs ADD COLUMN IF NOT EXISTS source_origin  TEXT;
ALTER TABLE bronze.pipeline_runs ADD COLUMN IF NOT EXISTS load_seconds   NUMERIC(10,2);

CREATE TABLE IF NOT EXISTS bronze.raw_order_lines (
    _id                 BIGSERIAL PRIMARY KEY,
    _ingested_at        TIMESTAMPTZ DEFAULT NOW(),
    _source_sha256      TEXT,
    _is_quarantined     BOOLEAN DEFAULT FALSE,
    _quarantine_reason  TEXT,
    source_sheet        TEXT,
    line_no             TEXT,
    invoice             TEXT,
    stock_code          TEXT,
    description         TEXT,
    quantity            TEXT,
    invoice_date        TEXT,
    price               TEXT,
    customer_id         TEXT,
    country             TEXT
);

-- ============================================================
-- SILVER: typed, classified, one row per invoice line
-- ============================================================

CREATE TABLE IF NOT EXISTS silver.order_lines (
    line_no         BIGINT PRIMARY KEY,          -- position in the source file, stable across reloads
    invoice_no      TEXT NOT NULL,
    stock_code      TEXT NOT NULL,
    quantity        INT NOT NULL,
    unit_price      NUMERIC(12,3) NOT NULL,
    line_amount     NUMERIC(14,2) NOT NULL,
    invoice_ts      TIMESTAMP NOT NULL,          -- UK local time, the source has no timezone
    invoice_date    DATE NOT NULL,
    customer_id     INT,                         -- NULL = guest checkout
    country         TEXT NOT NULL,
    line_type       TEXT NOT NULL CHECK (line_type IN ('sale', 'cancellation', 'adjustment')),
    is_product      BOOLEAN NOT NULL,            -- FALSE for postage, fees, manual entries
    _bronze_id      BIGINT,
    _transformed_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS ix_order_lines_invoice_date ON silver.order_lines (invoice_date);
CREATE INDEX IF NOT EXISTS ix_order_lines_stock_code   ON silver.order_lines (stock_code);

CREATE TABLE IF NOT EXISTS silver.markets (
    country          TEXT PRIMARY KEY,
    is_domestic      BOOLEAN NOT NULL,
    first_order_date DATE,
    last_order_date  DATE,
    _transformed_at  TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS silver.products (
    stock_code           TEXT PRIMARY KEY,
    description          TEXT,
    description_variants INT,
    is_product           BOOLEAN NOT NULL,
    first_seen           DATE,
    last_seen            DATE,
    _transformed_at      TIMESTAMPTZ DEFAULT NOW()
);

-- ============================================================
-- GOLD: aggregated for the API
-- ============================================================

CREATE TABLE IF NOT EXISTS gold.daily_market_sales (
    report_date     DATE NOT NULL,
    country         TEXT NOT NULL,
    -- Sums of many lines have no fixed upper size, so these columns have no
    -- precision limit (see V002).
    gross_revenue   NUMERIC,
    returns_value   NUMERIC,
    net_revenue     NUMERIC,
    order_count     BIGINT,
    units_sold      BIGINT,
    avg_order_value NUMERIC,
    _refreshed_at   TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (report_date, country)
);

CREATE TABLE IF NOT EXISTS gold.product_returns (
    report_month   DATE NOT NULL,
    stock_code     TEXT NOT NULL,
    description    TEXT,
    units_sold     BIGINT,
    units_returned BIGINT,
    returns_value  NUMERIC,
    return_rate    NUMERIC,                      -- units_returned / units_sold * 100, NULL when nothing sold
    _refreshed_at  TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (report_month, stock_code)
);
