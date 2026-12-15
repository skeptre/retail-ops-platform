"""Errors the pipeline raises on purpose.

Database and library errors can carry hosts, IP addresses, SQL and even
passwords. Anything that is stored in the database, printed on the public run
page or sent over the API goes through safe_error(), which only lets our own
messages through.
"""
from contextlib import contextmanager

import psycopg2
from psycopg2.errors import LockNotAvailable, QueryCanceled
from sqlalchemy.exc import InterfaceError, OperationalError, SQLAlchemyError


class PipelineError(ValueError):
    """An error we raise ourselves. Its message is written to be shown."""


def safe_error(exc: BaseException) -> str:
    """The text that is safe to store or show: our message, or just the type."""
    if isinstance(exc, PipelineError):
        return str(exc)
    return type(exc).__name__


class DatabaseError(PipelineError):
    """A database failure, reduced to its type and SQLSTATE code.

    The original error names the host, port, database and user, and often the
    SQL. This one is safe to print, store and show. retryable says whether the
    original was a dropped or refused connection, the only kind a retry can fix.
    """

    def __init__(self, message: str, retryable: bool = False):
        super().__init__(message)
        self.retryable = retryable


def describe_database_error(exc: BaseException) -> str:
    """'OperationalError (SQLSTATE 08006)': what is safe to log about a database error."""
    original = getattr(exc, 'orig', None) or exc
    code = getattr(original, 'pgcode', None)
    return f'{type(original).__name__} (SQLSTATE {code})' if code else f'{type(original).__name__} (no SQLSTATE)'


def is_connection_error(exc: BaseException) -> bool:
    """True for a dropped or refused connection, the only error worth a retry.

    A failed quality check, an out-of-range value or a statement that ran into
    its time limit fails the same way again, so a retry only delays the red run.
    """
    if isinstance(exc, DatabaseError):
        return exc.retryable
    if not isinstance(exc, (SQLAlchemyError, psycopg2.Error)):
        return False
    original = getattr(exc, 'orig', None) or exc
    if isinstance(original, (QueryCanceled, LockNotAvailable)):
        return False
    return isinstance(exc, (OperationalError, InterfaceError, psycopg2.OperationalError, psycopg2.InterfaceError))


def database_error(exc: BaseException) -> DatabaseError:
    return DatabaseError(f'Database error: {describe_database_error(exc)}', retryable=is_connection_error(exc))


@contextmanager
def hide_database_errors():
    """Turn any database error leaving the block into a DatabaseError, from None.

    `from None` drops the original from the traceback, so Prefect and the
    command line cannot print it.
    """
    try:
        yield
    except (SQLAlchemyError, psycopg2.Error) as exc:
        raise database_error(exc) from None
