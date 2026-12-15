import os
import threading
import traceback

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text

from src.api.main import app
from src.db import connection
from src.errors import PipelineError, safe_error


@pytest.fixture
def api_database(engine, monkeypatch):
    """Point the shared engine at the test database, with a fresh pool."""
    monkeypatch.setenv('DATABASE_URL', os.environ['TEST_DATABASE_URL'])
    connection.get_engine.cache_clear()
    yield
    connection.get_engine.cache_clear()


def count_connections(engine) -> int:
    with engine.connect() as conn:
        return conn.execute(text(
            'SELECT COUNT(*) FROM pg_stat_activity WHERE datname = current_database()'
        )).scalar()


def test_a_burst_of_requests_stays_inside_the_pool(engine, api_database):
    """B3: every request used to open its own pool, 93 connections in a probe."""
    client = TestClient(app)
    baseline = count_connections(engine)
    peak = [baseline]
    stop = threading.Event()

    def watch():
        while not stop.is_set():
            peak[0] = max(peak[0], count_connections(engine))

    def hit(n):
        for _ in range(n):
            assert client.get('/api/v1/pipeline/runs').status_code == 200

    watcher = threading.Thread(target=watch)
    watcher.start()
    workers = [threading.Thread(target=hit, args=(5,)) for _ in range(20)]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join()
    stop.set()
    watcher.join()

    # 100 requests from 20 threads; the pool allows 5 + 5 overflow.
    assert peak[0] - baseline <= 10


def test_the_api_engine_has_a_ten_second_statement_timeout(engine, api_database):
    from src.api.routers import sales

    with sales.get_engine(sales.API_TIMEOUT_S).connect() as conn:
        assert conn.execute(text('SHOW statement_timeout')).scalar() == '10s'


@pytest.mark.parametrize('url', [
    'postgresql://user:secretpw@host:notaport/db',    # port is not a number
    'postgresql://user:secretpw@@host/db',            # '@' left inside the host
    'not a url secretpw',
])
def test_a_bad_database_url_never_shows_the_password(url, monkeypatch):
    monkeypatch.setenv('DATABASE_URL', url)
    connection.get_engine.cache_clear()
    with pytest.raises(PipelineError) as caught:
        connection.get_engine()
    full_traceback = ''.join(traceback.format_exception(caught.value))
    assert 'secretpw' not in full_traceback
    assert 'secretpw' not in safe_error(caught.value)


def test_an_unreadable_password_with_an_at_sign_is_rejected(monkeypatch):
    """SQLAlchemy reads user:pa@ss@host as host 'ss@host'. Say so, do not guess."""
    monkeypatch.setenv('DATABASE_URL', 'postgresql://user:pa@ss@host/db')
    connection.get_engine.cache_clear()
    with pytest.raises(PipelineError, match='@'):
        connection.get_engine()


def test_safe_error_hides_everything_but_our_own_messages():
    assert safe_error(PipelineError('Source is too short')) == 'Source is too short'
    assert safe_error(RuntimeError('password=secretpw host=10.0.0.4')) == 'RuntimeError'


def test_a_database_error_gives_503_without_detail(monkeypatch):
    monkeypatch.setenv('DATABASE_URL', 'postgresql://user:secretpw@127.0.0.1:1/nodb')
    connection.get_engine.cache_clear()
    client = TestClient(app, raise_server_exceptions=False)
    for path in ['/api/v1/sales/daily', '/api/v1/pipeline/runs', '/health']:
        response = client.get(path)
        assert response.status_code == 503, path
        assert 'secretpw' not in response.text
        assert '127.0.0.1' not in response.text
    connection.get_engine.cache_clear()


def test_many_threads_asking_at_once_build_one_engine(monkeypatch):
    """lru_cache alone lets every thread that arrives before the first answer build its own."""
    import time

    monkeypatch.setenv('DATABASE_URL', 'postgresql://u:p@localhost:1/db')
    connection.get_engine.cache_clear()
    built = []
    real = connection.sqlalchemy.create_engine

    def slow_create(*args, **kwargs):
        built.append(1)
        time.sleep(0.05)
        return real(*args, **kwargs)

    monkeypatch.setattr(connection.sqlalchemy, 'create_engine', slow_create)
    gate = threading.Barrier(80)
    engines = []

    def ask():
        gate.wait()
        engines.append(connection.get_engine())

    threads = [threading.Thread(target=ask) for _ in range(80)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    connection.get_engine.cache_clear()

    assert len(built) == 1
    assert len({id(engine) for engine in engines}) == 1
