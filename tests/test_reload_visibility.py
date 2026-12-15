"""A reload must not make the API wait.

TRUNCATE holds an ACCESS EXCLUSIVE lock until commit, so every reader of a
truncated table waited for the whole load. Only tables the API never reads may
be truncated now. The test asks the API its questions while a real reload is
open and not yet committed.
"""
import os

import pytest
from fastapi.testclient import TestClient

from src.api.main import app
from src.db import connection
from src.ingest.extract import extract
from src.orchestrate import pipeline_flow
from src.orchestrate.pipeline_flow import reload
from src.storage.local import LocalStore

PATHS = [
    '/api/v1/sales/daily',
    '/api/v1/sales/summary',
    '/api/v1/returns/top?min_units_sold=0',
    '/api/v1/returns/monthly',
]


@pytest.fixture
def extracted(workbook_path, tmp_path, small_data_gate):
    return extract(LocalStore(tmp_path / 'landing'), source_file=workbook_path, work_dir=tmp_path / 'work')


def test_the_api_answers_with_old_data_during_an_uncommitted_reload(engine, extracted, monkeypatch):
    monkeypatch.setenv('DATABASE_URL', os.environ['TEST_DATABASE_URL'])
    connection.get_engine.cache_clear()
    for module in ('sales', 'returns', 'pipeline'):
        monkeypatch.setattr(f'src.api.routers.{module}.API_TIMEOUT_S', 2)
    client = TestClient(app)

    reload(engine, extracted, None)  # make sure there is something to read
    before = {path: client.get(path).json() for path in PATHS}
    assert before[PATHS[0]], 'the test needs rows to compare'

    during = {}
    real_run_checks = pipeline_flow.run_checks

    def ask_the_api_then_check(conn, *args):
        # The reload is complete here, but not committed.
        for path in PATHS:
            response = client.get(path)
            during[path] = (response.status_code, response.json())
        real_run_checks(conn, *args)

    monkeypatch.setattr(pipeline_flow, 'run_checks', ask_the_api_then_check)
    reload(engine, extracted, None)
    connection.get_engine.cache_clear()

    for path in PATHS:
        status, body = during[path]
        assert status == 200, path
        assert body == before[path], path
