import os
import sys
import threading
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


def tcp_settings(platform: str = sys.platform) -> tuple:
    """Keepalive settings for the client (libpq) and for the server session.

    A client that vanishes (cable pulled, laptop asleep, killed VM) must not
    keep its database session, and so its run lock, for ever. Keepalives make
    both sides notice a dead peer within about a minute.

    tcp_user_timeout does not exist on Windows. The server-side settings are
    also skipped there, because the server may not support them, and a
    setting it refuses would stop the connection from opening at all.
    """
    connect_args = {'keepalives': 1, 'keepalives_idle': 30, 'keepalives_interval': 10, 'keepalives_count': 3}
    options = ''
    if platform != 'win32':
        connect_args['tcp_user_timeout'] = 60000
        options = (
            ' -c tcp_keepalives_idle=30 -c tcp_keepalives_interval=10'
            ' -c tcp_keepalives_count=3 -c tcp_user_timeout=60000'
        )
    return connect_args, options


# lru_cache does not stop two threads that arrive together from both building
# an engine (80 threads made 65). The lock makes the first one build it and
# everyone else wait for that one.
_creation_lock = threading.Lock()


def get_engine(statement_timeout_s: int = PIPELINE_TIMEOUT_S):
    with _creation_lock:
        return _build_engine(statement_timeout_s)


@lru_cache
def _build_engine(statement_timeout_s: int):
    """One shared engine (and so one pool) for each timeout setting.

    The pool holds at most 5 + 5 connections. Before this, every API request
    built its own engine and pool, so a burst of requests opened dozens of
    connections.
    """
    options = (
        f'-c statement_timeout={statement_timeout_s * 1000} '
        f'-c lock_timeout={min(statement_timeout_s, 30) * 1000}'
    )
    tcp_args, tcp_options = tcp_settings()
    return sqlalchemy.create_engine(
        read_database_url(),
        pool_size=5,
        max_overflow=5,
        pool_pre_ping=True,
        hide_parameters=True,
        connect_args={'connect_timeout': 10, 'options': options + tcp_options, **tcp_args},
    )


# Tests start from a clean slate with get_engine.cache_clear().
get_engine.cache_clear = _build_engine.cache_clear
