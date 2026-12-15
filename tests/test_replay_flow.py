"""The whole run: sha and rules checks, the run record, catching up, and stopping on data from an older version.

The file is the five-week file of test_replay_run (1 to 29 March 2010).
"""
from datetime import date

import pytest
from prefect.testing.utilities import prefect_test_harness
from sqlalchemy import text
from sqlalchemy.exc import OperationalError

from src.errors import PipelineError
from src.ingest.extract import raw_key
from src.orchestrate import pipeline_flow
from src.source import online_retail
from src.validate.quality_checks import QualityGateError
from tests.lines import W1, W2, W3, W4, W5, make_lines, rows, scalar, the_file, write_workbook

TABLES = ['bronze.raw_order_lines', 'silver.order_lines', 'gold.daily_market_sales',
          'gold.product_returns', 'bronze.loaded_weeks']


@pytest.fixture(scope='module', autouse=True)
def prefect_harness():
    with prefect_test_harness():
        yield


@pytest.fixture
def setup(engine, five_weeks, tmp_path, monkeypatch):
    monkeypatch.setenv('LANDING_MODE', 'local')
    monkeypatch.setenv('LANDING_DIR', str(tmp_path / 'landing'))
    monkeypatch.setattr('src.orchestrate.pipeline_flow.get_engine', lambda: engine)
    monkeypatch.setattr(pipeline_flow.task_load, 'retry_delay_seconds', 0)
    return engine


@pytest.fixture
def workbook(tmp_path):
    return write_workbook(tmp_path / 'file.xlsx', the_file().lines)


def run(workbook=None, **kwargs):
    return pipeline_flow.run_pipeline(source_file=str(workbook) if workbook else None, **kwargs)


def last_run(engine):
    with engine.connect() as conn:
        return conn.execute(text("""SELECT status, mode, business_date, covered_from, covered_to, note, error_message
                                    FROM bronze.pipeline_runs ORDER BY started_at DESC LIMIT 1""")).fetchone()


def counts(engine) -> dict:
    return {table: scalar(engine, f'SELECT COUNT(*) FROM {table}') for table in TABLES}


def loaded(engine) -> list:
    return [row[0] for row in rows(engine, 'SELECT week_start FROM bronze.loaded_weeks ORDER BY 1')]


# ---- what a run records ----------------------------------------------------

def test_a_run_records_its_mode_date_coverage_and_note(setup, workbook):
    run(workbook, business_date=date(2010, 3, 22))
    assert last_run(setup) == ('success', 'replay', date(2010, 3, 22), W1, date(2010, 3, 21), 'loaded 3 weeks', None)


def test_after_the_last_week_runs_succeed_and_say_replay_complete(setup, workbook):
    run(workbook, all_weeks=True)
    assert last_run(setup).note == 'loaded 5 weeks; replay complete'

    stats = run(None, all_weeks=True)

    assert stats['records_loaded'] == 0
    assert last_run(setup)[:2] == ('success', 'replay')
    assert last_run(setup).note == 'replay complete'
    assert loaded(setup) == [W1, W2, W3, W4, W5]


def test_the_same_date_again_succeeds_and_says_nothing_new(setup, workbook):
    run(workbook, business_date=date(2010, 3, 15))
    run(None, business_date=date(2010, 3, 15))
    assert last_run(setup).note == 'nothing new to load'


def test_after_missed_runs_one_run_catches_up(setup, workbook):
    run(workbook, business_date=date(2010, 3, 15))
    run(None, business_date=date(2010, 4, 10))
    assert last_run(setup).note == 'loaded 3 weeks; replay complete'


def test_a_failing_week_fails_the_run_and_keeps_the_earlier_weeks(setup, tmp_path, monkeypatch):
    monkeypatch.setenv('MAX_QUARANTINE_PCT', '10')
    bad = write_workbook(tmp_path / 'bad.xlsx', the_file(bad_week_three=True).lines)
    with pytest.raises(QualityGateError):
        run(bad, all_weeks=True)
    status = last_run(setup)
    assert (status.status, status.covered_from, status.covered_to) == ('failed', W1, date(2010, 3, 14))
    assert 'quarantine_rate_within_limit' in status.error_message
    assert 'week of 2010-03-15' in status.error_message   # the week that failed
    assert loaded(setup) == [W1, W2]


def test_after_a_lost_connection_and_a_retry_the_run_counts_every_week_it_loaded(setup, workbook, monkeypatch):
    real = pipeline_flow.replay
    attempts = []

    class ConnectionDropsAfterOneWeek:
        checks = 0

        def check(self):   # two checks for each week: before it, and just before its commit
            ConnectionDropsAfterOneWeek.checks += 1
            if ConnectionDropsAfterOneWeek.checks == 3:
                raise OperationalError('SELECT 1', {}, Exception('server closed the connection unexpectedly'))

    def first_attempt_stops_after_week_one(engine, extracted, business_date, run_id=None, lock=None):
        attempts.append(1)
        lock = ConnectionDropsAfterOneWeek() if len(attempts) == 1 else lock
        return real(engine, extracted, business_date, run_id=run_id, lock=lock)

    monkeypatch.setattr(pipeline_flow, 'replay', first_attempt_stops_after_week_one)
    stats = run(workbook, all_weeks=True)

    assert len(attempts) == 2
    assert (stats['source_rows'], stats['records_loaded']) == (7, 7)   # the same as the run row
    with setup.connect() as conn:
        counted = conn.execute(text('SELECT source_rows, records_loaded, records_quarantined, note '
                                    'FROM bronze.pipeline_runs ORDER BY started_at DESC LIMIT 1')).fetchone()
    assert tuple(counted) == (7, 7, 0, 'loaded 5 weeks; replay complete')


# ---- the file and the rules must match what is loaded ----------------------

def other_file(tmp_path):
    lines = the_file().lines
    extra = make_lines({'invoice_date': '2010-03-02 12:00:00', 'invoice': '599999'})
    return write_workbook(tmp_path / 'other.xlsx', lines._append(extra, ignore_index=True))


def test_a_different_source_stops_the_run_and_changes_nothing(setup, workbook, tmp_path):
    run(workbook, business_date=date(2010, 3, 15))
    before = counts(setup)

    with pytest.raises(PipelineError, match='not the one loaded'):
        run(other_file(tmp_path), all_weeks=True)

    assert counts(setup) == before
    assert last_run(setup).status == 'failed'


def test_a_different_source_message_offers_the_archived_workbook(setup, workbook, tmp_path):
    run(workbook, business_date=date(2010, 3, 15))
    loaded_sha = scalar(setup, 'SELECT source_sha256 FROM bronze.loaded_weeks LIMIT 1')

    with pytest.raises(PipelineError, match='--source-file') as caught:
        run(other_file(tmp_path), all_weeks=True, full_reload=True)

    assert raw_key(loaded_sha) in str(caught.value)


def test_a_different_rules_version_stops_the_run_and_changes_nothing(setup, workbook, monkeypatch):
    run(workbook, business_date=date(2010, 3, 15))
    before = counts(setup)
    monkeypatch.setattr(online_retail, 'RULES_VERSION', online_retail.RULES_VERSION + 1)

    with pytest.raises(PipelineError, match='--full-reload'):
        run(None, all_weeks=True)

    assert counts(setup) == before
    assert last_run(setup).status == 'failed'


def test_a_full_reload_is_the_way_out_of_a_rules_change(setup, workbook, monkeypatch):
    run(workbook, business_date=date(2010, 3, 15))
    monkeypatch.setattr(online_retail, 'RULES_VERSION', online_retail.RULES_VERSION + 1)

    run(workbook, all_weeks=True, full_reload=True)

    assert rows(setup, 'SELECT DISTINCT rules_version FROM bronze.loaded_weeks') == [(online_retail.RULES_VERSION,)]
    assert len(loaded(setup)) == 5


def test_a_full_reload_of_a_new_source_needs_to_be_told(setup, workbook, tmp_path):
    run(workbook, business_date=date(2010, 3, 15))
    new = other_file(tmp_path)
    with pytest.raises(PipelineError, match='accept-new-source'):
        run(new, all_weeks=True, full_reload=True)

    run(new, all_weeks=True, full_reload=True, accept_new_source=True)

    assert scalar(setup, 'SELECT COUNT(*) FROM bronze.raw_order_lines') == 8


def test_a_full_reload_with_no_week_due_refuses_and_keeps_every_row(setup, workbook):
    run(workbook, all_weeks=True)
    before = counts(setup)

    with pytest.raises(PipelineError, match='no week has ended'):
        run(workbook, business_date=date(2010, 3, 1), full_reload=True)

    assert counts(setup) == before
    assert last_run(setup).status == 'failed'


def test_a_business_date_after_the_end_of_the_data_is_refused_and_names_all_weeks(setup, workbook):
    with pytest.raises(PipelineError, match='--all-weeks'):
        run(workbook, business_date=date(2012, 1, 1))
    assert counts(setup) == dict.fromkeys(TABLES, 0)
    assert last_run(setup) is None


def test_the_last_day_of_2011_is_still_a_business_date(setup, workbook):
    run(workbook, business_date=date(2011, 12, 31))
    assert last_run(setup).note == 'loaded 5 weeks; replay complete'


def test_a_clock_that_runs_past_the_end_still_means_replay_complete(setup, workbook, monkeypatch):
    monkeypatch.setattr(pipeline_flow, 'business_date_for', lambda today: date(2030, 1, 1))
    run(workbook)
    assert last_run(setup).note == 'loaded 5 weeks; replay complete'


def test_accept_new_source_means_nothing_without_a_full_reload(setup, workbook, tmp_path):
    run(workbook, business_date=date(2010, 3, 15))
    with pytest.raises(PipelineError, match='not the one loaded'):
        run(other_file(tmp_path), all_weeks=True, accept_new_source=True)


# ---- the lock is checked before every week ---------------------------------

def test_a_lost_lock_stops_the_run_before_the_next_week(setup, workbook, monkeypatch):
    real = pipeline_flow.replay

    def lose_the_lock_after_two_checks(engine, extracted, business_date, run_id=None, lock=None):
        class Fading:
            calls = 0

            def check(self):
                Fading.calls += 1
                if Fading.calls > 4:   # a check before each week and one before each commit
                    raise PipelineError('The run lock was lost')

        return real(engine, extracted, business_date, run_id=run_id, lock=Fading())

    monkeypatch.setattr(pipeline_flow, 'replay', lose_the_lock_after_two_checks)
    with pytest.raises(PipelineError, match='lock was lost'):
        run(workbook, all_weeks=True)
    assert loaded(setup) == [W1, W2]


def test_the_flow_hands_its_lock_to_a_full_reload(setup, workbook, monkeypatch):
    real = pipeline_flow.reload
    seen = []

    def spy(engine, extracted, business_date, run_id=None, lock=None):
        seen.append(lock)
        return real(engine, extracted, business_date, run_id=run_id, lock=lock)

    monkeypatch.setattr(pipeline_flow, 'reload', spy)
    run(workbook, all_weeks=True, full_reload=True)
    assert len(seen) == 1 and seen[0] is not None


# ---- data from an older version is never changed without being asked -------

def make_older_database(engine, workbook):
    """What the code before weekly replay leaves behind: all rows, no loaded weeks."""
    run(workbook, all_weeks=True, full_reload=True)
    with engine.begin() as conn:
        conn.execute(text('DELETE FROM bronze.loaded_weeks'))


def test_a_database_filled_by_an_older_version_stops_the_run_and_changes_nothing(setup, workbook):
    make_older_database(setup, workbook)
    before = counts(setup)

    with pytest.raises(PipelineError, match='older version.*--full-reload'):
        run(None, all_weeks=True)

    assert counts(setup) == before
    assert last_run(setup).status == 'failed'


def test_a_full_reload_is_the_way_out_of_older_data(setup, workbook):
    make_older_database(setup, workbook)

    run(workbook, all_weeks=True, full_reload=True)

    assert len(loaded(setup)) == 5
    assert last_run(setup)[:2] == ('success', 'reload')


# ---- the command line ------------------------------------------------------

def test_the_command_line_takes_a_business_date_or_all_weeks_not_both():
    args = pipeline_flow.parse_args(['--business-date', '2010-12-20'])
    assert args.business_date == date(2010, 12, 20)
    with pytest.raises(SystemExit):
        pipeline_flow.parse_args(['--business-date', '2010-12-20', '--all-weeks'])


def test_accept_new_source_needs_a_full_reload_on_the_command_line():
    with pytest.raises(SystemExit):
        pipeline_flow.parse_args(['--accept-new-source'])
    assert pipeline_flow.parse_args(['--full-reload', '--accept-new-source']).accept_new_source is True
