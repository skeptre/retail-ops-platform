import os
from functools import lru_cache

import dotenv
import sqlalchemy
from sqlalchemy.engine import make_url

from src.errors import PipelineError

dotenv.load_dotenv()

# The pipeline may run long statements (COPY, big INSERT ... SELECT). The API
# only reads small gold tables, so it gets a much shorter limit.
PIPELINE_TIMEOUT_S = 600
API_TIMEOUT_S = 10


def read_database_url() -> str:
    """Return DATABASE_URL after checking it, without ever echoing it.

    Parsing errors from SQLAlchemy can quote the whole URL, password included,
    so they are replaced by a fixed message and the original is hidden.
    """
    url = os.getenv('DATABASE_URL')
    if not url:
        raise PipelineError('DATABASE_URL not set in environment')
    try:
        host = make_url(url).host or ''
    except Exception:
        raise PipelineError('DATABASE_URL is not a valid database URL') from None
    if '@' in host:
        raise PipelineError(
            "DATABASE_URL has an '@' inside the host name. "
            "Write an '@' in the password as %40."
        )
    return url


@lru_cache
def get_engine(statement_timeout_s: int = PIPELINE_TIMEOUT_S):
    """One shared engine (and so one pool) for each timeout setting.

    The pool holds at most 5 + 5 connections. Before this, every API request
    built its own engine and pool, so a burst of requests opened dozens of
    connections.
    """
    options = (
        f'-c statement_timeout={statement_timeout_s * 1000} '
        f'-c lock_timeout={min(statement_timeout_s, 30) * 1000}'
    )
    return sqlalchemy.create_engine(
        read_database_url(),
        pool_size=5,
        max_overflow=5,
        pool_pre_ping=True,
        hide_parameters=True,
        connect_args={'connect_timeout': 10, 'options': options},
    )
