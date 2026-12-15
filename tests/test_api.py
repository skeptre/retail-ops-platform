"""API tests against a real PostgreSQL database.

The old tests replaced the database with a mock, so a wrong query still passed
(five deliberate breakages did). These seed small gold tables and check the
numbers in the answers.
"""
import os
from decimal import Decimal

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text

from src.api.main import app
from src.db import connection
from src.db.runs import run_lock

DAILY_ROWS = [
    # report_date, country, gross, returns, net, orders, units, avg order value
    ('2011-11-01', 'United Kingdom', 1000, 0, 1000, 10, 100, 100),
    ('2011-12-01', 'United Kingdom', 100, 10, 90, 2, 20, 50),
    ('2011-12-01', 'France', 40, 0, 40, 1, 5, 40),
    ('2011-12-05', 'United Kingdom', 200, 20, 180, 4, 30, 50),
]

RETURN_ROWS = [
    # report_month, stock_code, description, sold, returned, value, rate
    ('2011-12-01', '85123A', 'HEART', 100, 10, 25, 10),
    ('2011-12-01', '22087', 'BUNTING', 50, 20, 59, 40),
    ('2011-12-01', '21232', 'BOX', 10, 0, 0, None),
    ('2011-12-01', '22111', 'SCOTTIE', 2, 1, 3, 50),
    ('2011-11-01', '85123A', 'HEART', 200, 2, 5, 1),
]


@pytest.fixture
def client(engine, monkeypatch):
    monkeypatch.setenv('DATABASE_URL', os.environ['TEST_DATABASE_URL'])
    connection.get_engine.cache_clear()
    with engine.begin() as conn:
        conn.execute(text('DELETE FROM gold.daily_market_sales'))
        conn.execute(text('DELETE FROM gold.product_returns'))
        conn.execute(text('DELETE FROM bronze.pipeline_runs'))
        for row in DAILY_ROWS:
            conn.execute(text("""
                INSERT INTO gold.daily_market_sales (report_date, country, gross_revenue, returns_value,
                    net_revenue, order_count, units_sold, avg_order_value)
                VALUES (:d, :c, :g, :r, :n, :o, :u, :a)
            """), dict(zip('dcgrnoua', row)))
        for row in RETURN_ROWS:
            conn.execute(text("""
                INSERT INTO gold.product_returns (report_month, stock_code, description, units_sold,
                    units_returned, returns_value, return_rate)
                VALUES (:m, :s, :d, :u, :r, :v, :t)
            """), dict(zip('msdurvt', row)))
    yield TestClient(app)
    connection.get_engine.cache_clear()


# ---- /api/v1/sales -------------------------------------------------------

def test_daily_sales_lists_the_newest_days_first(client):
    rows = client.get('/api/v1/sales/daily').json()
    assert [(r['report_date'], r['country']) for r in rows] == [
        ('2011-12-05', 'United Kingdom'),
        ('2011-12-01', 'United Kingdom'),
        ('2011-12-01', 'France'),
        ('2011-11-01', 'United Kingdom'),
    ]
    assert float(rows[0]['gross_revenue']) == 200.0


def test_daily_sales_filters_by_country(client):
    rows = client.get('/api/v1/sales/daily?country=France').json()
    assert [r['country'] for r in rows] == ['France']


def test_daily_sales_end_date_keeps_the_days_up_to_it(client):
    rows = client.get('/api/v1/sales/daily?end_date=2011-12-01').json()
    assert {r['report_date'] for r in rows} == {'2011-12-01', '2011-11-01'}


def test_daily_sales_start_date_keeps_the_days_from_it(client):
    rows = client.get('/api/v1/sales/daily?start_date=2011-12-02').json()
    assert {r['report_date'] for r in rows} == {'2011-12-05'}


def test_daily_sales_respects_the_limit(client):
    assert len(client.get('/api/v1/sales/daily?limit=2').json()) == 2


def test_daily_sales_rejects_an_oversized_limit(client):
    assert client.get('/api/v1/sales/daily?limit=100000').status_code == 422


def test_start_date_after_end_date_is_rejected(client):
    response = client.get('/api/v1/sales/daily?start_date=2011-12-05&end_date=2011-12-01')
    assert response.status_code == 422


def test_a_country_with_a_nul_character_is_rejected(client):
    assert client.get('/api/v1/sales/daily?country=Fra%00nce').status_code == 422


def test_summary_counts_back_from_the_latest_day_with_sales(client):
    body = client.get('/api/v1/sales/summary?period=7d').json()
    assert body['period_end'] == '2011-12-05'
    assert (body['order_count'], Decimal(str(body['gross_revenue'])), Decimal(str(body['returns_value']))) == (
        7, Decimal('340.00'), Decimal('30.00'))
    assert Decimal(str(body['net_revenue'])) == Decimal('310.00')
    assert Decimal(str(body['avg_order_value'])) == Decimal('48.57')
    assert body['top_market'] == 'United Kingdom'


def test_summary_period_changes_the_window(client):
    seven = client.get('/api/v1/sales/summary?period=7d').json()
    ninety = client.get('/api/v1/sales/summary?period=90d').json()
    assert seven['order_count'] == 7
    assert ninety['order_count'] == 17
    assert Decimal(str(ninety['gross_revenue'])) == Decimal('1340.00')


def test_summary_rejects_an_unknown_period(client):
    assert client.get('/api/v1/sales/summary?period=banana').status_code == 422


# ---- /api/v1/returns -----------------------------------------------------

def test_top_returns_are_ordered_by_rate_and_skip_small_sellers(client):
    rows = client.get('/api/v1/returns/top').json()
    # SCOTTIE sold 2, below the default minimum of 50; BOX has no returns
    assert [r['stock_code'] for r in rows] == ['22087', '85123A']
    assert {r['report_month'] for r in rows} == {'2011-12-01'}


def test_top_returns_for_a_given_month(client):
    rows = client.get('/api/v1/returns/top?month=2011-11-20').json()
    assert [(r['report_month'], r['stock_code']) for r in rows] == [('2011-11-01', '85123A')]


def test_top_returns_min_units_sold_can_be_lowered(client):
    rows = client.get('/api/v1/returns/top?min_units_sold=0').json()
    assert [r['stock_code'] for r in rows] == ['22111', '22087', '85123A']


def test_top_returns_rejects_a_bad_limit(client):
    assert client.get('/api/v1/returns/top?limit=0').status_code == 422


def test_monthly_returns_add_up_per_month(client):
    rows = client.get('/api/v1/returns/monthly').json()
    assert [r['report_month'] for r in rows] == ['2011-12-01', '2011-11-01']
    assert (rows[0]['units_sold'], rows[0]['units_returned']) == (162, 31)
    assert Decimal(str(rows[0]['return_rate'])) == Decimal('19.14')
    assert Decimal(str(rows[1]['return_rate'])) == Decimal('1.00')


# ---- /api/v1/pipeline and /health ---------------------------------------

def add_run(engine, flow_name, status, hours_ago, finished=True):
    with engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO bronze.pipeline_runs (flow_name, status, started_at, finished_at, error_message)
            VALUES (:n, :s, NOW() - make_interval(hours => :h),
                    CASE WHEN :f THEN NOW() - make_interval(hours => :h) END, NULL)
        """), {'n': flow_name, 's': status, 'h': hours_ago, 'f': finished})


def test_pipeline_runs_lists_the_newest_first_and_honours_the_limit(client, engine):
    add_run(engine, 'old', 'success', 5)
    add_run(engine, 'new', 'failed', 1)
    rows = client.get('/api/v1/pipeline/runs?limit=1').json()
    assert [r['flow_name'] for r in rows] == ['new']
    assert client.get('/api/v1/pipeline/runs?limit=0').status_code == 422


def test_health_with_no_run_yet(client):
    body = client.get('/health').json()
    assert body['pipeline_status'] == 'never_run'
    assert body['db_connected'] is True
    assert body['last_pipeline_run'] is None


def test_health_is_healthy_after_a_successful_run(client, engine):
    add_run(engine, 'run', 'success', 1)
    response = client.get('/health')
    body = response.json()
    assert response.status_code == 200
    assert (body['status'], body['pipeline_status']) == ('healthy', 'success')
    assert body['last_pipeline_run'] is not None


def test_health_is_degraded_after_a_failed_run(client, engine):
    add_run(engine, 'good', 'success', 5)
    add_run(engine, 'bad', 'failed', 1)
    response = client.get('/health')
    assert response.status_code == 200
    assert (response.json()['status'], response.json()['pipeline_status']) == ('degraded', 'failed')


def test_health_stays_up_while_a_run_is_in_progress(client, engine):
    """B1: a running row has no finished_at, which used to make /health crash."""
    add_run(engine, 'good', 'success', 5)
    add_run(engine, 'now', 'running', 0, finished=False)
    with run_lock(engine):
        response = client.get('/health')
    body = response.json()
    assert response.status_code == 200
    assert (body['status'], body['pipeline_status']) == ('healthy', 'running')


def test_health_shows_a_killed_run_as_interrupted_and_degraded(client, engine):
    add_run(engine, 'good', 'success', 5)
    add_run(engine, 'dead', 'running', 1, finished=False)  # nobody holds the lock
    response = client.get('/health')
    assert response.status_code == 200
    assert (response.json()['status'], response.json()['pipeline_status']) == ('degraded', 'interrupted')


def test_health_cannot_be_healthy_when_the_database_is_down(monkeypatch):
    monkeypatch.setenv('DATABASE_URL', 'postgresql://user:pw@127.0.0.1:1/nodb')
    connection.get_engine.cache_clear()
    response = TestClient(app).get('/health')
    connection.get_engine.cache_clear()
    assert response.status_code == 503
    assert response.json()['status'] == 'unhealthy'


# ---- errors on the server side ---------------------------------------------

@pytest.fixture
def empty_database(other_engine, monkeypatch):
    """A reachable PostgreSQL database that has no pipeline tables at all."""
    monkeypatch.setenv('DATABASE_URL', str(other_engine.url.render_as_string(hide_password=False)))
    connection.get_engine.cache_clear()
    with other_engine.begin() as conn:
        for schema in ('gold', 'bronze'):
            conn.execute(text(f'DROP SCHEMA IF EXISTS {schema} CASCADE'))
    yield
    connection.get_engine.cache_clear()


def test_health_without_tables_is_degraded_but_connected(empty_database):
    response = TestClient(app).get('/health')
    assert response.status_code == 200
    assert response.json() == {'status': 'degraded', 'db_connected': True,
                               'pipeline_status': 'never_run', 'last_pipeline_run': None}


def test_a_failing_query_is_logged_with_its_type_and_sqlstate(empty_database, caplog):
    with caplog.at_level('ERROR'):
        response = TestClient(app, raise_server_exceptions=False).get('/api/v1/sales/daily')
    assert response.status_code == 503
    assert response.json() == {'detail': 'Database unavailable'}
    assert 'UndefinedTable (SQLSTATE 42P01)' in caplog.text
    assert 'gold.daily_market_sales' not in caplog.text


def test_an_unreachable_database_is_logged_without_its_address(monkeypatch, caplog):
    monkeypatch.setenv('DATABASE_URL', 'postgresql://user:pw@127.0.0.1:1/nodb')
    connection.get_engine.cache_clear()
    with caplog.at_level('ERROR'):
        TestClient(app, raise_server_exceptions=False).get('/api/v1/pipeline/runs')
        TestClient(app).get('/health')
    connection.get_engine.cache_clear()
    assert 'OperationalError' in caplog.text
    assert '127.0.0.1' not in caplog.text and 'nodb' not in caplog.text
