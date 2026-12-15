"""Run lock, dead-run marking, safe failure records and the run report."""
import subprocess
import sys
import textwrap
import time

import pytest
from sqlalchemy import text

from src.db import connection, report, runs
from src.db.runs import RUN_LOCK_ID, RUN_STATUS_SQL, loaded_source, run_lock
from src.errors import PipelineError
from src.ingest.extract import Extract
from src.orchestrate import pipeline_flow
from src.orchestrate.loading import reload


def status_of(engine, flow_name: str) -> str:
    with engine.connect() as conn:
        return conn.execute(text(
            f'SELECT {RUN_STATUS_SQL} FROM bronze.pipeline_runs WHERE flow_name = :n'
        ), {'n': flow_name}).scalar()


@pytest.fixture(autouse=True)
def clean_runs(engine):
    yield
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM bronze.pipeline_runs WHERE flow_name LIKE 'rt-%'"))


# ---- the lock ------------------------------------------------------------

def test_a_second_run_is_refused(engine):
    with run_lock(engine):
        with pytest.raises(PipelineError, match='already in progress'):
            with run_lock(engine):
                pass
    with run_lock(engine):  # free again once the first run ended
        pass


def test_a_lost_lock_is_noticed(engine):
    with run_lock(engine) as lock:
        lock.check()
        with engine.begin() as conn:
            conn.execute(text("""
                SELECT pg_terminate_backend(pid) FROM pg_locks
                WHERE locktype = 'advisory' AND objid = :id AND granted
                  AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
            """), {'id': RUN_LOCK_ID})
        time.sleep(0.3)
        with pytest.raises(PipelineError, match='lost'):
            lock.check()


def test_a_run_in_another_database_does_not_count(engine, other_engine):
    """The lock id is the same in every database, but a lock there is not our lock."""
    with engine.begin() as conn:
        conn.execute(text("INSERT INTO bronze.pipeline_runs (flow_name, status) VALUES ('rt-dead', 'running')"))
    with run_lock(other_engine) as other:
        assert status_of(engine, 'rt-dead') == 'interrupted'
        with run_lock(engine) as mine:
            mine.check()
            assert status_of(engine, 'rt-dead') == 'running'
        other.check()


def test_a_killed_run_shows_as_interrupted(engine, tmp_path):
    """kill -9 leaves status 'running' in the table; the lock is what tells the truth."""
    script = tmp_path / 'victim.py'
    script.write_text(textwrap.dedent("""
        import sys, time
        sys.path.insert(0, '.')
        from sqlalchemy import text
        from src.db.connection import get_engine
        from src.db.runs import run_lock
        engine = get_engine()
        with run_lock(engine):
            with engine.begin() as conn:
                conn.execute(text("INSERT INTO bronze.pipeline_runs (flow_name, status) VALUES ('rt-victim', 'running')"))
            print('ready', flush=True)
            time.sleep(60)
    """))
    import os
    env = {**os.environ, 'DATABASE_URL': os.environ['TEST_DATABASE_URL']}
    proc = subprocess.Popen([sys.executable, str(script)], stdout=subprocess.PIPE, env=env, text=True)
    try:
        assert proc.stdout.readline().strip() == 'ready'
        assert status_of(engine, 'rt-victim') == 'running'
        proc.kill()
        proc.wait()
        for _ in range(50):
            if status_of(engine, 'rt-victim') == 'interrupted':
                break
            time.sleep(0.1)
        assert status_of(engine, 'rt-victim') == 'interrupted'
    finally:
        proc.kill()


def test_a_lost_lock_stops_the_load_before_it_commits(engine, small_data_gate):
    import pandas as pd
    base = {'source_sheet': 's', 'description': 'D', 'customer_id': '1', 'country': 'France',
            'invoice_date': '2009-12-01 10:00:00', 'price': '1', 'quantity': '1'}
    lines = pd.DataFrame([{**base, 'line_no': '1', 'invoice': '1', 'stock_code': '11111'}])
    before = scalar(engine, 'SELECT COUNT(*) FROM bronze.raw_order_lines')

    class LostLock:
        def check(self):
            raise PipelineError('The run lock was lost')

    with pytest.raises(PipelineError, match='lost'):
        reload(engine, Extract(lines=lines, sha256='x', origin='file'), None, lock=LostLock())
    assert scalar(engine, 'SELECT COUNT(*) FROM bronze.raw_order_lines') == before


def scalar(engine, sql):
    with engine.connect() as conn:
        return conn.execute(text(sql)).scalar()


# ---- what a run records ---------------------------------------------------

def test_an_empty_database_has_no_loaded_source(engine, empty_pipeline):
    assert loaded_source(engine) is None


def test_the_loaded_source_is_the_file_and_rules_of_the_newest_loaded_week(engine, empty_pipeline):
    with engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO bronze.loaded_weeks (week_start, source_sha256, rules_version, source_rows)
            VALUES ('2010-03-01', 'aaa111', 1, 0), ('2010-03-08', 'bbb222', 2, 0)
        """))
    assert loaded_source(engine) == ('bbb222', 2)


def run_flow(engine, workbook_path, tmp_path, monkeypatch):
    from prefect.testing.utilities import prefect_test_harness

    monkeypatch.setenv('LANDING_MODE', 'local')
    monkeypatch.setenv('LANDING_DIR', str(tmp_path / 'landing'))
    monkeypatch.setattr('src.orchestrate.pipeline_flow.get_engine', lambda: engine)
    with prefect_test_harness():
        return pipeline_flow.run_pipeline(source_file=str(workbook_path))


def test_a_failed_run_stores_a_safe_message_the_sha_and_the_row_count(
        engine, empty_pipeline, workbook_path, tmp_path, small_data_gate, monkeypatch):
    monkeypatch.setenv('MAX_QUARANTINE_PCT', '0')   # the fixture has one bad line
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM bronze.pipeline_runs WHERE started_at > NOW() - INTERVAL '1 hour'"))
    with pytest.raises(ValueError, match='Quality checks failed'):
        run_flow(engine, workbook_path, tmp_path, monkeypatch)
    with engine.connect() as conn:
        run = conn.execute(text("""
            SELECT status, error_message, source_sha256, source_rows
            FROM bronze.pipeline_runs ORDER BY started_at DESC LIMIT 1
        """)).fetchone()
    assert run.status == 'failed'
    assert 'quarantine_rate_within_limit' in run.error_message
    assert len(run.source_sha256) == 64
    assert run.source_rows == 14


def test_an_unexpected_error_stores_only_its_type(engine, empty_pipeline, workbook_path, tmp_path, small_data_gate, monkeypatch):
    def boom(*args, **kwargs):
        raise RuntimeError('password=secretpw host=10.0.0.4')

    monkeypatch.setattr('src.orchestrate.pipeline_flow.replay', boom)
    with pytest.raises(RuntimeError):
        run_flow(engine, workbook_path, tmp_path, monkeypatch)
    message = scalar(engine, 'SELECT error_message FROM bronze.pipeline_runs ORDER BY started_at DESC LIMIT 1')
    assert message == 'RuntimeError'


def test_failing_to_record_a_failure_does_not_hide_the_real_error():
    class DeadEngine:
        def begin(self):
            raise ConnectionError('connection lost')

    pipeline_flow.record_failure(DeadEngine(), 'some-run-id', ValueError('the real problem'))  # must not raise


def test_only_connection_errors_are_retried():
    from sqlalchemy.exc import DataError, OperationalError

    import psycopg2.errors as pg

    assert pipeline_flow.is_connection_error(OperationalError('s', {}, Exception('server closed')))
    assert not pipeline_flow.is_connection_error(OperationalError('s', {}, pg.QueryCanceled()))
    assert not pipeline_flow.is_connection_error(DataError('s', {}, Exception('out of range')))
    assert not pipeline_flow.is_connection_error(PipelineError('bad'))


# ---- the run report -------------------------------------------------------

def test_report_does_not_show_an_old_run_as_the_current_one(engine):
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM bronze.pipeline_runs WHERE started_at > NOW() - INTERVAL '2 hours'"))
        conn.execute(text("""
            INSERT INTO bronze.pipeline_runs (flow_name, status, started_at, finished_at, source_rows,
                records_loaded, records_quarantined, load_seconds, source_origin, source_sha256)
            VALUES ('rt-old', 'success', NOW() - INTERVAL '7 days', NOW() - INTERVAL '7 days',
                    10, 10, 0, 1, 'download', 'abc')
        """))
    with engine.connect() as conn:
        out = report.build_report(conn)
    assert 'did not start' in out
    assert '**success**' not in out


def test_report_shows_a_run_without_a_lock_as_interrupted(engine):
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM bronze.pipeline_runs WHERE started_at > NOW() - INTERVAL '2 hours'"))
        conn.execute(text("INSERT INTO bronze.pipeline_runs (flow_name, status) VALUES ('rt-dead', 'running')"))
    with engine.connect() as conn:
        assert '**interrupted**' in report.build_report(conn)


# ---- connection settings ---------------------------------------------------

def test_keepalives_are_set_on_the_client_and_the_server_session(engine, monkeypatch):
    monkeypatch.setenv('DATABASE_URL', __import__('os').environ['TEST_DATABASE_URL'])
    connection.get_engine.cache_clear()
    with connection.get_engine().connect() as conn:
        idle = conn.execute(text('SHOW tcp_keepalives_idle')).scalar()
    connection.get_engine.cache_clear()
    assert idle == '30'


def test_windows_gets_no_tcp_user_timeout():
    args, options = connection.tcp_settings('win32')
    assert 'tcp_user_timeout' not in args
    assert 'tcp_user_timeout' not in options
    assert args['keepalives'] == 1


def test_linux_gets_tcp_user_timeout_on_both_sides():
    args, options = connection.tcp_settings('linux')
    assert args['tcp_user_timeout'] == 60000
    assert '-c tcp_user_timeout=60000' in options


# ---- the load and its run record ------------------------------------------

def tiny_extract(bad_line=False):
    import pandas as pd
    base = {'source_sheet': 's', 'description': 'D', 'customer_id': '1', 'country': 'France',
            'invoice_date': '2009-12-01 10:00:00', 'price': '1', 'quantity': '1'}
    rows = [{**base, 'line_no': '1', 'invoice': '1', 'stock_code': '11111'}]
    if bad_line:
        rows.append({**base, 'line_no': '2', 'invoice': '2', 'stock_code': '11111', 'quantity': 'abc'})
    lines = pd.DataFrame(rows)
    return Extract(lines=lines, sha256='f' * 64, origin='file')


def test_a_load_does_not_start_without_the_lock(engine, small_data_gate, monkeypatch):
    """After both connections drop, a retry must fail at once, not load a million rows first."""
    started = []
    monkeypatch.setattr('src.orchestrate.loading.load_order_lines.load',
                        lambda *a, **k: started.append(1))

    class LostLock:
        def check(self):
            raise PipelineError('The run lock was lost')

    with pytest.raises(PipelineError, match='lost'):
        reload(engine, tiny_extract(), None, lock=LostLock())
    assert started == []


def insert_running_row(engine) -> str:
    with engine.begin() as conn:
        return str(conn.execute(text(
            "INSERT INTO bronze.pipeline_runs (flow_name, status) VALUES ('rt-load', 'running') RETURNING run_id"
        )).scalar())


def test_a_reload_writes_its_success_row_with_the_run_counts(engine, small_data_gate):
    run_id = insert_running_row(engine)
    stats = reload(engine, tiny_extract(), None, run_id=run_id)
    with engine.connect() as conn:
        row = conn.execute(text("""
            SELECT status, finished_at IS NOT NULL, source_rows, records_loaded, records_quarantined,
                   source_sha256, source_origin, load_seconds IS NOT NULL
            FROM bronze.pipeline_runs WHERE run_id = :r"""), {'r': run_id}).fetchone()
    assert tuple(row) == ('success', True, 1, 1, 0, 'f' * 64, 'file', True)
    assert stats['records_loaded'] == 1


def test_a_reloads_success_row_commits_with_its_data_or_not_at_all(empty_pipeline, engine, small_data_gate, monkeypatch):
    """If anything fails after the success row is written, the whole reload must go back."""
    run_id = insert_running_row(engine)
    before = scalar(engine, 'SELECT COUNT(*) FROM bronze.raw_order_lines')
    real = runs.record_success

    def write_then_fail(*args, **kwargs):
        real(*args, **kwargs)
        raise PipelineError('failed after the success row was written')

    monkeypatch.setattr(runs, 'record_success', write_then_fail)
    with pytest.raises(PipelineError, match='after the success row'):
        reload(engine, tiny_extract(), None, run_id=run_id)

    assert scalar(engine, 'SELECT COUNT(*) FROM bronze.raw_order_lines') == before
    assert scalar(engine, f"SELECT status FROM bronze.pipeline_runs WHERE run_id = '{run_id}'") == 'running'


def test_a_reload_checks_its_lock_again_just_before_the_commit(engine, small_data_gate):
    """The first check passes; the lock is lost while loading, so the second must stop the commit."""
    before = scalar(engine, 'SELECT COUNT(*) FROM bronze.raw_order_lines')

    class LostAfterTheFirstCheck:
        checks = 0

        def check(self):
            LostAfterTheFirstCheck.checks += 1
            if LostAfterTheFirstCheck.checks > 1:
                raise PipelineError('The run lock was lost')

    with pytest.raises(PipelineError, match='lost'):
        reload(engine, tiny_extract(), None, lock=LostAfterTheFirstCheck())
    assert scalar(engine, 'SELECT COUNT(*) FROM bronze.raw_order_lines') == before


def test_a_rolled_back_load_leaves_the_run_unfinished(engine, small_data_gate, monkeypatch):
    run_id = insert_running_row(engine)
    monkeypatch.setenv('MAX_QUARANTINE_PCT', '0')
    with pytest.raises(PipelineError):
        reload(engine, tiny_extract(bad_line=True), None, run_id=run_id)
    with engine.connect() as conn:
        status = conn.execute(text('SELECT status FROM bronze.pipeline_runs WHERE run_id = :r'), {'r': run_id}).scalar()
    assert status == 'running'  # the flow records the failure; the load wrote nothing


def test_report_since_chooses_which_runs_count(engine):
    from datetime import datetime, timedelta, timezone

    with engine.begin() as conn:
        conn.execute(text("DELETE FROM bronze.pipeline_runs WHERE started_at > NOW() - INTERVAL '10 hours'"))
        conn.execute(text("""
            INSERT INTO bronze.pipeline_runs (flow_name, status, started_at, finished_at, source_rows,
                records_loaded, records_quarantined, load_seconds, source_origin, source_sha256)
            VALUES ('rt-three-hours', 'success', NOW() - INTERVAL '3 hours', NOW() - INTERVAL '3 hours',
                    10, 10, 0, 1, 'download', 'abc')
        """))
    now = datetime.now(timezone.utc)
    with engine.connect() as conn:
        assert 'did not start' in report.build_report(conn)                           # default: last hour
        assert '**success**' in report.build_report(conn, since=now - timedelta(hours=4))
        assert 'did not start' in report.build_report(conn, since=now - timedelta(hours=2))


def test_report_command_line_takes_since():
    args = report.parse_args(['--since', '2026-12-15T05:30:00+00:00'])
    assert args.since.isoformat() == '2026-12-15T05:30:00+00:00'
    assert report.parse_args([]).since is None
    naive = report.parse_args(['--since', '2026-12-15T05:30:00'])
    assert naive.since.utcoffset().total_seconds() == 0   # no zone means UTC
