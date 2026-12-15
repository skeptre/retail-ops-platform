"""The flow joins the lock, the extract, the load and the run record.

Each test breaks one join: if the flow stopped doing that one thing, the test
fails. The unit tests of the pieces cannot see that.
"""
import pytest
from prefect.testing.utilities import prefect_test_harness
from sqlalchemy import text
from sqlalchemy.exc import OperationalError

from src.db.runs import RUN_LOCK_ID, run_lock
from src.errors import PipelineError
from src.orchestrate import pipeline_flow
from src.source import online_retail
from tests.test_source import _serve


@pytest.fixture(scope='module', autouse=True)
def prefect_harness():
    """Start Prefect's temporary backend once for this file; it takes seconds."""
    with prefect_test_harness():
        yield


@pytest.fixture
def setup(engine, empty_pipeline, workbook_path, tmp_path, small_data_gate, monkeypatch):
    monkeypatch.setenv('LANDING_MODE', 'local')
    monkeypatch.setenv('LANDING_DIR', str(tmp_path / 'landing'))
    monkeypatch.setattr('src.orchestrate.pipeline_flow.get_engine', lambda: engine)
    monkeypatch.setattr(pipeline_flow.task_load, 'retry_delay_seconds', 0)
    return engine


def run_flow(workbook_path=None, **kwargs):
    return pipeline_flow.run_pipeline(source_file=str(workbook_path) if workbook_path else None, **kwargs)


def last_run(engine):
    with engine.connect() as conn:
        return conn.execute(text(
            'SELECT status, source_origin, error_message FROM bronze.pipeline_runs ORDER BY started_at DESC LIMIT 1'
        )).fetchone()


def test_the_flow_refuses_to_start_while_another_run_holds_the_lock(setup, workbook_path):
    with run_lock(setup):
        with pytest.raises(PipelineError, match='already in progress'):
            run_flow(workbook_path)
    assert last_run(setup) is None  # it did not even record a run


def test_the_flow_holds_the_lock_while_it_loads(setup, workbook_path, monkeypatch):
    seen = []
    real = pipeline_flow.replay

    def spy(engine, extracted, *args, **kwargs):
        try:
            with run_lock(engine):
                seen.append('second run got in')
        except PipelineError:
            seen.append('second run refused')
        return real(engine, extracted, *args, **kwargs)

    monkeypatch.setattr(pipeline_flow, 'replay', spy)
    run_flow(workbook_path)
    assert seen == ['second run refused']


def test_the_flow_hands_its_lock_to_the_load(setup, workbook_path, monkeypatch):
    """A load that loses the lock must stop before it commits."""
    real = pipeline_flow.replay

    def lose_the_lock_then_load(engine, extracted, *args, lock=None, **kwargs):
        assert lock is not None, 'the flow did not pass its lock to the load'
        with engine.begin() as conn:
            conn.execute(text("""
                SELECT pg_terminate_backend(pid) FROM pg_locks
                WHERE locktype = 'advisory' AND objid = :id AND granted
                  AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
            """), {'id': RUN_LOCK_ID})
        return real(engine, extracted, *args, lock=lock, **kwargs)

    monkeypatch.setattr(pipeline_flow, 'replay', lose_the_lock_then_load)
    with pytest.raises(PipelineError, match='lock was lost'):
        run_flow(workbook_path)
    assert last_run(setup).status == 'failed'


def test_a_run_killed_earlier_is_marked_interrupted(setup, workbook_path):
    with setup.begin() as conn:
        conn.execute(text("INSERT INTO bronze.pipeline_runs (flow_name, status, started_at) "
                          "VALUES ('rt-dead', 'running', NOW() - INTERVAL '1 day')"))
    run_flow(workbook_path)
    with setup.connect() as conn:
        stored = conn.execute(text("SELECT status, finished_at IS NOT NULL FROM bronze.pipeline_runs "
                                   "WHERE flow_name = 'rt-dead'")).fetchone()
    assert tuple(stored) == ('interrupted', True)  # the column itself, not the derived view


def test_a_dropped_connection_during_the_load_is_retried(setup, workbook_path, monkeypatch):
    real = pipeline_flow.replay
    attempts = []

    def flaky(*args, **kwargs):
        attempts.append(1)
        if len(attempts) == 1:
            raise OperationalError('SELECT 1', {}, Exception('server closed the connection unexpectedly'))
        return real(*args, **kwargs)

    monkeypatch.setattr(pipeline_flow, 'replay', flaky)
    stats = run_flow(workbook_path)
    assert len(attempts) == 2
    assert stats['records_loaded'] == 13
    assert last_run(setup).status == 'success'


def test_a_failed_check_is_not_retried(setup, workbook_path, monkeypatch):
    attempts = []

    def bad(*args, **kwargs):
        attempts.append(1)
        raise PipelineError('Quality checks failed')

    monkeypatch.setattr(pipeline_flow, 'replay', bad)
    with pytest.raises(PipelineError):
        run_flow(workbook_path)
    assert len(attempts) == 1


def count_downloads(monkeypatch, workbook_path):
    downloads = []
    real = online_retail.download_workbook

    def counting(*args, **kwargs):
        downloads.append(1)
        return real(*args, **kwargs)

    monkeypatch.setattr(online_retail, 'download_workbook', counting)
    _serve(monkeypatch, workbook_path.read_bytes())
    return downloads


def test_a_normal_run_reads_the_archive_and_does_not_download(setup, workbook_path, monkeypatch):
    run_flow(workbook_path)  # first load from a file: the archive now holds it
    assert last_run(setup).source_origin == 'file'

    downloads = count_downloads(monkeypatch, workbook_path)
    run_flow(None, source_url='https://example.test/data.xlsx')

    assert downloads == []
    assert last_run(setup).source_origin == 'archive'


def test_a_full_reload_looks_for_a_new_file(setup, workbook_path, monkeypatch):
    run_flow(workbook_path)

    downloads = count_downloads(monkeypatch, workbook_path)
    run_flow(None, source_url='https://example.test/data.xlsx', full_reload=True)

    assert downloads == [1]
    assert last_run(setup).source_origin == 'download'


def test_a_bad_file_is_not_retried_by_the_extract_task(setup, monkeypatch):
    attempts = []

    def refuse(*args, **kwargs):
        attempts.append(1)
        raise PipelineError('The download is not a zip or Excel file')

    monkeypatch.setattr(pipeline_flow, 'extract', refuse)
    with pytest.raises(PipelineError, match='not a zip'):
        run_flow(None, source_url='https://example.test/data.xlsx')
    assert attempts == [1]
