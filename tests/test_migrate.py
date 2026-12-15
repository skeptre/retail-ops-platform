from sqlalchemy import text

from src.db.migrate import apply_schema


def column_type(engine) -> str:
    with engine.connect() as conn:
        return conn.execute(text("""
            SELECT COALESCE(numeric_precision || ',' || numeric_scale, 'unbounded')
            FROM information_schema.columns
            WHERE table_schema = 'gold' AND table_name = 'product_returns'
              AND column_name = 'return_rate'
        """)).scalar()


def applied_versions(engine) -> list:
    with engine.connect() as conn:
        return [row[0] for row in conn.execute(text(
            'SELECT version FROM bronze.schema_migrations ORDER BY version'
        ))]


def make_old_database(engine):
    """Put the test database back to how it looked before V002 existed."""
    apply_schema(engine)
    with engine.begin() as conn:
        # an earlier test may have stored a rate the old column cannot hold
        conn.execute(text('DELETE FROM gold.product_returns'))
        conn.execute(text('DELETE FROM gold.daily_market_sales'))
        conn.execute(text('ALTER TABLE gold.product_returns ALTER COLUMN return_rate TYPE NUMERIC(7,2)'))
        conn.execute(text('DROP TABLE IF EXISTS bronze.schema_migrations'))
        conn.execute(text("""
            INSERT INTO bronze.pipeline_runs (flow_name, status, error_message)
            VALUES ('old', 'failed', 'psycopg2.errors.NumericValueOutOfRange host=10.0.0.4')
        """))


def test_an_old_database_is_upgraded(engine):
    make_old_database(engine)
    assert column_type(engine) == '7,2'

    applied = apply_schema(engine)

    assert applied == [2, 3]
    assert column_type(engine) == 'unbounded'
    assert applied_versions(engine) == [1, 2, 3]
    with engine.connect() as conn:
        leftover = conn.execute(text(
            'SELECT COUNT(*) FROM bronze.pipeline_runs WHERE error_message IS NOT NULL'
        )).scalar()
    assert leftover == 0


def test_a_second_run_applies_nothing(engine):
    make_old_database(engine)
    apply_schema(engine)
    assert apply_schema(engine) == []
    assert applied_versions(engine) == [1, 2, 3]


def test_a_migration_is_applied_once_not_again(engine):
    """V002 clears error messages. A later error must survive the next start."""
    make_old_database(engine)
    apply_schema(engine)
    with engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO bronze.pipeline_runs (flow_name, status, error_message)
            VALUES ('later', 'failed', 'Quality checks failed')
        """))
    apply_schema(engine)
    with engine.connect() as conn:
        kept = conn.execute(text(
            "SELECT COUNT(*) FROM bronze.pipeline_runs WHERE error_message = 'Quality checks failed'"
        )).scalar()
    assert kept >= 1


def test_a_valid_return_rate_above_the_old_limit_fits(engine):
    """1 sold and 1,000 returned is a rate of 100,000.00: too big for NUMERIC(7,2)."""
    apply_schema(engine)
    with engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO gold.product_returns (report_month, stock_code, units_sold, units_returned, return_rate)
            VALUES ('1999-01-01', 'TESTRATE', 1, 1000, 100000.00)
        """))
        conn.rollback()


def test_a_percent_sign_in_a_migration_is_not_a_placeholder(engine, tmp_path, monkeypatch):
    from src.db import migrate

    (tmp_path / 'V999__percent.sql').write_text("SELECT 'a%b', 100 % 7;\nSELECT '%s %(x)s';\n")
    monkeypatch.setattr(migrate, 'MIGRATIONS_DIR', tmp_path)
    monkeypatch.setattr(migrate, 'migration_files', lambda: [(999, 'percent', tmp_path / 'V999__percent.sql')])
    try:
        assert apply_schema(engine) == [999]
    finally:
        with engine.begin() as conn:
            conn.execute(text('DELETE FROM bronze.schema_migrations WHERE version = 999'))
