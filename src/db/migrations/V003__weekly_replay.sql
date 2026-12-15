-- Weekly replay: each run loads the next business week(s) instead of everything.
-- Every statement can run twice, like init.sql, so a re-applied migration does no harm.

-- The Monday of the week a bronze line was loaded in. Lines loaded by older
-- code have none, so the rule is NOT VALID: it is checked for new rows only.
ALTER TABLE bronze.raw_order_lines ADD COLUMN IF NOT EXISTS business_week DATE;
CREATE INDEX IF NOT EXISTS ix_raw_order_lines_business_week ON bronze.raw_order_lines (business_week);
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'business_week_set') THEN
        ALTER TABLE bronze.raw_order_lines
            ADD CONSTRAINT business_week_set CHECK (business_week IS NOT NULL) NOT VALID;
    END IF;
END
$$;

-- The line's own description, kept in silver so product names can be built from it.
ALTER TABLE silver.order_lines ADD COLUMN IF NOT EXISTS description TEXT;

-- What a run did. covered_from / covered_to are the dates the database holds after the run.
ALTER TABLE bronze.pipeline_runs
    ADD COLUMN IF NOT EXISTS mode          TEXT,
    ADD COLUMN IF NOT EXISTS business_date DATE,
    ADD COLUMN IF NOT EXISTS covered_from  DATE,
    ADD COLUMN IF NOT EXISTS covered_to    DATE,
    ADD COLUMN IF NOT EXISTS note          TEXT;

-- One row per loaded week: which file and which rules produced it.
CREATE TABLE IF NOT EXISTS bronze.loaded_weeks (
    week_start    DATE PRIMARY KEY,
    source_sha256 TEXT NOT NULL,
    rules_version INT  NOT NULL,
    source_rows   INT  NOT NULL,
    run_id        UUID,
    loaded_at     TIMESTAMPTZ DEFAULT NOW()
);

-- The name of a product over time, one row per period (valid_from and valid_to
-- are inclusive; valid_to NULL means the current name).
CREATE TABLE IF NOT EXISTS silver.product_names (
    stock_code TEXT NOT NULL,
    name       TEXT NOT NULL,
    valid_from DATE NOT NULL,
    valid_to   DATE,
    PRIMARY KEY (stock_code, valid_from)
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_product_names_current ON silver.product_names (stock_code) WHERE valid_to IS NULL;
