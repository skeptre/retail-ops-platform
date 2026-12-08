from sqlalchemy import text

from src.db import wait
from src.db.report import build_report


class BrokenEngine:
    def connect(self):
        raise ConnectionError('refused')


def test_wait_gives_up_after_the_timeout(monkeypatch):
    monkeypatch.setattr(wait, 'get_engine', lambda: BrokenEngine())
    assert wait.wait_for_database(timeout=0, interval=0) is False


def test_wait_returns_once_the_database_answers(engine, monkeypatch):
    monkeypatch.setattr(wait, 'get_engine', lambda: engine)
    assert wait.wait_for_database(timeout=5, interval=0) is True


def test_report_shows_a_successful_run(engine):
    with engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO bronze.pipeline_runs
                (flow_name, status, started_at, finished_at, source_rows, records_loaded,
                 records_quarantined, load_seconds, source_origin, source_sha256)
            VALUES ('test', 'success', NOW() + INTERVAL '1 hour', NOW() + INTERVAL '1 hour',
                    1000, 990, 10, 1.5, 'download', 'abcdef1234567890')
        """))
        report = build_report(conn)
        conn.rollback()

    assert '**success**' in report
    assert '| Source rows | 1,000 |' in report
    assert '| Quarantined | 10 (1.00%) |' in report
    assert 'abcdef123456' in report


def test_report_shows_the_error_of_a_failed_run(engine):
    with engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO bronze.pipeline_runs (flow_name, status, started_at, error_message)
            VALUES ('test', 'failed', NOW() + INTERVAL '2 hours', 'Quality checks failed')
        """))
        report = build_report(conn)
        conn.rollback()

    assert '**failed**' in report
    assert 'Quality checks failed' in report
