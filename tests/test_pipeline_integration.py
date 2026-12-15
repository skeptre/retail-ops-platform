"""End-to-end tests against a real PostgreSQL database.

These load the fixture workbook through the same code the weekly run uses and
check the numbers in every layer.
"""
from decimal import Decimal

import pytest
from sqlalchemy import text

from src.ingest.extract import extract
from src.orchestrate.pipeline_flow import reload
from src.storage.local import LocalStore

TABLES = [
    'bronze.raw_order_lines',
    'silver.order_lines',
    'silver.markets',
    'silver.products',
    'gold.daily_market_sales',
    'gold.product_returns',
]


def counts(engine) -> dict:
    with engine.connect() as conn:
        return {t: conn.execute(text(f'SELECT COUNT(*) FROM {t}')).scalar() for t in TABLES}


def scalar(engine, sql: str):
    with engine.connect() as conn:
        return conn.execute(text(sql)).scalar()


@pytest.fixture
def extracted(workbook_path, tmp_path, small_data_gate):
    result = extract(LocalStore(tmp_path / 'landing'), source_file=workbook_path, work_dir=tmp_path / 'work')
    # Excel hands back customer ids as floats in the real file
    result.lines.loc[result.lines['invoice'] == '489437', 'customer_id'] = '13085.0'
    return result


@pytest.fixture
def loaded(engine, extracted, small_data_gate):
    stats = reload(engine, extracted)
    return stats


def test_row_counts_per_layer(engine, loaded):
    assert loaded['source_rows'] == 14
    assert loaded['records_loaded'] == 13
    assert loaded['records_quarantined'] == 1
    assert counts(engine) == {
        'bronze.raw_order_lines': 14,
        'silver.order_lines': 13,
        'silver.markets': 3,
        'silver.products': 10,
        'gold.daily_market_sales': 5,
        'gold.product_returns': 6,
    }


def test_running_twice_changes_nothing(engine, extracted, loaded):
    before = counts(engine)
    revenue_before = scalar(engine, 'SELECT SUM(net_revenue) FROM gold.daily_market_sales')

    reload(engine, extracted)

    assert counts(engine) == before
    assert scalar(engine, 'SELECT SUM(net_revenue) FROM gold.daily_market_sales') == revenue_before


def test_bad_quantity_is_quarantined_with_a_reason(engine, loaded):
    with engine.connect() as conn:
        rows = conn.execute(text("""
            SELECT invoice, _quarantine_reason FROM bronze.raw_order_lines WHERE _is_quarantined
        """)).fetchall()
    assert [tuple(r) for r in rows] == [('489439', 'quantity is not a whole number')]
    assert scalar(engine, "SELECT COUNT(*) FROM silver.order_lines WHERE invoice_no = '489439'") == 0


def test_lines_are_classified(engine, loaded):
    with engine.connect() as conn:
        rows = conn.execute(text("""
            SELECT line_type, COUNT(*) FROM silver.order_lines GROUP BY line_type
        """)).fetchall()
    assert dict(tuple(r) for r in rows) == {'sale': 9, 'cancellation': 2, 'adjustment': 2}


def test_cancellation_is_kept_not_quarantined(engine, loaded):
    with engine.connect() as conn:
        row = conn.execute(text("""
            SELECT line_type, quantity, line_amount, country
            FROM silver.order_lines WHERE invoice_no = 'C489449'
        """)).fetchone()
    assert tuple(row) == ('cancellation', -12, Decimal('-35.40'), 'Australia')


def test_non_products_are_flagged(engine, loaded):
    with engine.connect() as conn:
        rows = conn.execute(text("""
            SELECT stock_code FROM silver.products WHERE NOT is_product ORDER BY stock_code
        """)).fetchall()
    assert [r[0] for r in rows] == ['B', 'D', 'POST']


def test_guest_and_float_customer_ids(engine, loaded):
    assert scalar(engine, "SELECT customer_id FROM silver.order_lines WHERE invoice_no = '489435'") is None
    assert scalar(engine, "SELECT customer_id FROM silver.order_lines WHERE invoice_no = '489437'") == 13085


def test_stock_codes_are_uppercased(engine, loaded):
    assert scalar(engine, "SELECT stock_code FROM silver.order_lines WHERE invoice_no = '536366'") == '85123A'
    assert scalar(engine, "SELECT COUNT(*) FROM silver.products WHERE stock_code ILIKE '85123a'") == 1


def test_product_description_picks_the_latest_on_a_tie(engine, loaded):
    with engine.connect() as conn:
        row = conn.execute(text("""
            SELECT description, description_variants FROM silver.products WHERE stock_code = '21232'
        """)).fetchone()
    assert tuple(row) == ('STRAWBERRY CERAMIC TRINKET POT', 2)


def test_daily_market_sales_numbers(engine, loaded):
    with engine.connect() as conn:
        rows = conn.execute(text("""
            SELECT report_date::TEXT, country, gross_revenue, returns_value, net_revenue,
                   order_count, units_sold, avg_order_value
            FROM gold.daily_market_sales ORDER BY report_date, country
        """)).fetchall()
    D = Decimal
    assert [tuple(r) for r in rows] == [
        ('2009-12-01', 'Australia', D('0.00'), D('35.40'), D('-35.40'), 0, 0, None),
        # postage (18.00) is not a product, so France is the trinket boxes only
        ('2009-12-01', 'France', D('30.00'), D('0.00'), D('30.00'), 1, 24, D('30.00')),
        ('2009-12-01', 'United Kingdom', D('270.90'), D('0.00'), D('270.90'), 2, 46, D('135.45')),
        ('2009-12-02', 'United Kingdom', D('7.50'), D('0.00'), D('7.50'), 1, 6, D('7.50')),
        ('2010-12-01', 'United Kingdom', D('25.50'), D('0.00'), D('25.50'), 2, 10, D('12.75')),
    ]


def test_product_returns_numbers(engine, loaded):
    with engine.connect() as conn:
        row = conn.execute(text("""
            SELECT report_month::TEXT, units_sold, units_returned, returns_value, return_rate
            FROM gold.product_returns WHERE stock_code = '22087'
        """)).fetchone()
    assert tuple(row) == ('2009-12-01', 0, 12, Decimal('35.40'), None)


def test_failed_quality_gate_keeps_the_previous_load(engine, extracted, loaded, monkeypatch):
    before = counts(engine)

    monkeypatch.setenv('MIN_EXPECTED_ROWS', '1000000')
    with pytest.raises(ValueError, match='bronze_row_count_at_least_expected'):
        reload(engine, extracted.__class__(lines=extracted.lines.head(3), sha256='x', origin='file'))

    # the half-size load was rolled back, the good one is still there
    assert counts(engine) == before


def test_flow_records_the_run(engine, workbook_path, tmp_path, small_data_gate, monkeypatch):
    from prefect.testing.utilities import prefect_test_harness

    from src.orchestrate.pipeline_flow import run_pipeline

    monkeypatch.setenv('LANDING_MODE', 'local')
    monkeypatch.setenv('LANDING_DIR', str(tmp_path / 'landing'))
    monkeypatch.setattr('src.orchestrate.pipeline_flow.get_engine', lambda: engine)

    with prefect_test_harness():
        stats = run_pipeline(source_file=str(workbook_path))

    assert stats['records_loaded'] == 13
    with engine.connect() as conn:
        run = conn.execute(text("""
            SELECT status, source_rows, records_loaded, records_quarantined, source_origin
            FROM bronze.pipeline_runs ORDER BY started_at DESC LIMIT 1
        """)).fetchone()
    assert tuple(run) == ('success', 14, 13, 1, 'file')


def test_loaded_sha_is_the_last_successful_run(engine):
    from src.orchestrate.pipeline_flow import loaded_sha

    with engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO bronze.pipeline_runs (flow_name, status, started_at, source_sha256)
            VALUES ('t', 'success', NOW() + INTERVAL '10 hours', 'aaa111'),
                   ('t', 'failed',  NOW() + INTERVAL '11 hours', NULL),
                   ('t', 'running', NOW() + INTERVAL '12 hours', NULL)
        """))
        assert loaded_sha(conn.engine) != 'aaa111'  # not visible before commit
    assert loaded_sha(engine) == 'aaa111'
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM bronze.pipeline_runs WHERE flow_name = 't'"))
