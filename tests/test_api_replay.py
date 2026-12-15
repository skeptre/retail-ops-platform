"""The run list shows which dates a run covered, and products have a name history."""
import os
from datetime import date

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text

from src.api.main import app
from src.db import connection, report
from src.orchestrate import pipeline_flow
from tests.lines import the_file

NAMES = [
    # stock_code, name, valid_from, valid_to
    ('85123A', 'OLD NAME', '2010-01-01', '2010-02-28'),
    ('85123A', 'NEW NAME', '2010-03-01', None),
    ('22087', 'BUNTING', '2010-01-01', None),
]


@pytest.fixture
def client(engine, empty_pipeline, monkeypatch):
    monkeypatch.setenv('DATABASE_URL', os.environ['TEST_DATABASE_URL'])
    connection.get_engine.cache_clear()
    with engine.begin() as conn:
        for code, name, valid_from, valid_to in NAMES:
            conn.execute(text('INSERT INTO silver.product_names VALUES (:c, :n, :f, :t)'),
                         {'c': code, 'n': name, 'f': valid_from, 't': valid_to})
    yield TestClient(app)
    connection.get_engine.cache_clear()


# ---- /api/v1/pipeline/runs --------------------------------------------------

def test_runs_show_the_mode_the_dates_covered_and_the_note(client, engine):
    with engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO bronze.pipeline_runs (flow_name, status, finished_at, mode, business_date,
                                              covered_from, covered_to, note)
            VALUES ('replay', 'success', NOW(), 'replay', '2010-12-20', '2009-11-30', '2010-12-19',
                    'loaded 1 week')
        """))
    run = client.get('/api/v1/pipeline/runs').json()[0]
    assert (run['mode'], run['business_date'], run['covered_from'], run['covered_to'], run['note']) == \
        ('replay', '2010-12-20', '2009-11-30', '2010-12-19', 'loaded 1 week')


def test_the_run_report_shows_the_mode_the_dates_covered_and_the_note(client, engine):
    with engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO bronze.pipeline_runs (flow_name, status, finished_at, mode, business_date, covered_from,
                covered_to, note, source_rows, records_loaded, records_quarantined, load_seconds,
                source_origin, source_sha256)
            VALUES ('replay', 'success', NOW(), 'replay', '2010-12-20', '2009-11-30', '2010-12-19',
                    'replay complete', 10, 10, 0, 1, 'archive', 'abc')
        """))
    with engine.connect() as conn:
        out = report.build_report(conn)
    for shown in ('replay', '2010-12-20', '2009-11-30 to 2010-12-19', 'replay complete'):
        assert shown in out


# ---- /api/v1/products/{stock_code}/names ------------------------------------

def test_the_name_history_lists_every_period_oldest_first(client):
    names = client.get('/api/v1/products/85123A/names').json()
    assert names == [
        {'name': 'OLD NAME', 'valid_from': '2010-01-01', 'valid_to': '2010-02-28', 'is_current': False},
        {'name': 'NEW NAME', 'valid_from': '2010-03-01', 'valid_to': None, 'is_current': True},
    ]


def test_the_stock_code_is_matched_without_regard_to_case(client):
    assert client.get('/api/v1/products/85123a/names').json() == client.get('/api/v1/products/85123A/names').json()


def test_an_unknown_stock_code_is_a_404(client):
    response = client.get('/api/v1/products/NOSUCH/names')
    assert response.status_code == 404
    assert response.json() == {'detail': 'Unknown stock code'}


@pytest.mark.parametrize('code', [
    'X' * 21, '85123A%00', '85123A%0A', '85123A%09',
    '\u017f',               # the long s, which turns into an ASCII S when it is made upper case
    '85123\u0101', '\uff21', '\u0661\u0662',   # a with a bar, a full-width A, Arabic-Indic digits
    '85123A-1', '85123A.', "85123A'--", '85123A;',
])
def test_a_bad_stock_code_is_a_422(client, code):
    assert client.get(f'/api/v1/products/{code}/names').status_code == 422


@pytest.mark.parametrize('code', ['85123A', 'gift_0001_10', 'BANK%20CHARGES'])
def test_the_characters_real_stock_codes_use_are_accepted(client, code):
    assert client.get(f'/api/v1/products/{code}/names').status_code in (200, 404)


# ---- the API keeps answering during a load ---------------------------------

PATHS = [
    '/api/v1/sales/daily',
    '/api/v1/sales/summary',
    '/api/v1/returns/top?min_units_sold=0',
    '/api/v1/returns/monthly',
    '/api/v1/products/85123A/names',
    '/api/v1/pipeline/runs',
]


@pytest.fixture
def loaded_march(engine, five_weeks, client, monkeypatch):
    """Weeks one and two are loaded; the API is asked while later weeks load."""
    for module in ('sales', 'returns', 'pipeline', 'products'):
        monkeypatch.setattr(f'src.api.routers.{module}.API_TIMEOUT_S', 2)
    with engine.begin() as conn:
        conn.execute(text('DELETE FROM silver.product_names'))
    pipeline_flow.replay(engine, the_file(), date(2010, 3, 15))
    return client


def ask_during(monkeypatch, client, action) -> dict:
    """Run action() and ask every path just before its transaction would commit."""
    during = {}
    real = pipeline_flow.run_checks

    def ask_then_check(conn, *args):
        for path in PATHS:
            response = client.get(path)
            during[path] = (response.status_code, response.json())
        real(conn, *args)

    monkeypatch.setattr(pipeline_flow, 'run_checks', ask_then_check)
    action()
    return during


def test_the_api_answers_with_committed_data_during_a_week_load(engine, loaded_march, monkeypatch):
    before = {path: loaded_march.get(path).json() for path in PATHS}
    assert before[PATHS[0]] and before[PATHS[4]], 'the test needs rows to compare'

    during = ask_during(monkeypatch, loaded_march,
                        lambda: pipeline_flow.replay(engine, the_file(), date(2010, 3, 22)))

    for path in PATHS:
        status, body = during[path]
        assert (status, body) == (200, before[path]), path


def test_the_api_answers_with_committed_data_during_a_full_reload(engine, loaded_march, monkeypatch):
    before = {path: loaded_march.get(path).json() for path in PATHS}

    during = ask_during(monkeypatch, loaded_march, lambda: pipeline_flow.reload(engine, the_file(), None))

    for path in PATHS:
        status, body = during[path]
        assert (status, body) == (200, before[path]), path
