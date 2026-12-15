"""What the job log shows when the database cannot be reached.

Prefect prints the exception of a failed flow. A raw database error names the
host, port, database and user, and sometimes the SQL. Everything printed by a
real run of the command must be free of them.
"""
import os
import subprocess
import sys
from pathlib import Path

import pytest
from sqlalchemy.engine import make_url

from src.errors import DatabaseError, PipelineError, database_error, hide_database_errors, safe_error

REPO = Path(__file__).resolve().parents[1]


def run_cli(database_url: str, workbook: Path, tmp_path: Path) -> str:
    env = {**os.environ, 'DATABASE_URL': database_url, 'LANDING_MODE': 'local',
           'LANDING_DIR': str(tmp_path / 'landing'), 'PREFECT_HOME': str(tmp_path / 'prefect')}
    env.pop('PREFECT_LOGGING_LEVEL', None)
    result = subprocess.run([sys.executable, '-m', 'src.orchestrate.pipeline_flow', '--source-file', str(workbook)],
                            cwd=REPO, env=env, capture_output=True, text=True, timeout=240)
    assert result.returncode != 0
    return result.stdout + result.stderr


@pytest.mark.parametrize('label, url', [
    ('unreachable host', 'postgresql://secretuser:secretpw@unreachable-host-zq.invalid:54329/secretdb'),
    ('missing database', None),
])
def test_the_job_log_does_not_show_where_the_database_is(label, url, workbook_path, tmp_path):
    if url is None:
        if not os.getenv('TEST_DATABASE_URL'):
            pytest.skip('TEST_DATABASE_URL is not set')
        real = make_url(os.environ['TEST_DATABASE_URL'])
        url = str(real.set(database='secretdb_zq_missing').render_as_string(hide_password=False))
    parts = make_url(url)
    output = run_cli(url, workbook_path, tmp_path)

    # the real test user is called 'retail', like the flow, so only the made-up user can be searched for
    user = parts.username if parts.username.startswith('secret') else None
    for secret in (parts.host, str(parts.port), parts.database, user, 'secretpw', 'SELECT', 'pg_'):
        if secret and secret != 'None':
            assert secret not in output, f'{label}: the log shows {secret!r}'
    assert 'Database error' in output


@pytest.mark.parametrize('url', [
    'postgresql://secretuser:secretpw@unreachable-host-zq.invalid:54329/secretdb',
    'postgresql://secretuser:secretpw@127.0.0.1:54329/secretdb',
])
def test_the_report_command_does_not_show_where_the_database_is(url):
    """The report runs in the workflow after the pipeline, so its log is public too."""
    parts = make_url(url)
    env = {**os.environ, 'DATABASE_URL': url}
    result = subprocess.run([sys.executable, '-m', 'src.db.report'], cwd=REPO, env=env,
                            capture_output=True, text=True, timeout=120)
    output = result.stdout + result.stderr

    assert result.returncode != 0
    for secret in (parts.host, str(parts.port), parts.database, parts.username, 'secretpw', 'SELECT', 'pg_'):
        assert secret not in output, f'the report shows {secret!r}'
    assert 'Database error' in output
    assert 'Traceback' not in output


def test_a_database_error_keeps_only_its_type_and_sqlstate():
    class Orig(Exception):
        pgcode = '57P03'

    from sqlalchemy.exc import DataError
    raw = DataError('SELECT secret FROM t', {'p': 'secretpw'}, Orig('value 10.0.0.4:5432 out of range'))

    error = database_error(raw)

    assert isinstance(error, DatabaseError) and isinstance(error, PipelineError)
    assert str(error) == 'Database error: Orig (SQLSTATE 57P03)'
    assert error.retryable is False  # a data error fails the same way again


def test_a_connection_error_stays_retryable_after_it_is_hidden():
    from sqlalchemy.exc import OperationalError
    raw = OperationalError('SELECT 1', {}, Exception('server closed the connection'))
    assert database_error(raw).retryable is True


def test_hide_database_errors_raises_from_none():
    from sqlalchemy.exc import OperationalError
    with pytest.raises(DatabaseError) as caught:
        with hide_database_errors():
            raise OperationalError('SELECT 1', {}, Exception('host=10.0.0.4'))
    assert caught.value.__cause__ is None and caught.value.__suppress_context__
    assert '10.0.0.4' not in safe_error(caught.value)
