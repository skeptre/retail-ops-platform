import ipaddress
import os
import socket
from datetime import date, datetime

import httpx
import pytest
from openpyxl import Workbook
from sqlalchemy import create_engine, text

# Prefect's own test server sends usage statistics to prefect.io unless told not
# to. It is another process, so the guard below cannot see it. This is the
# setting's name in the installed Prefect (3.x): server.analytics_enabled.
os.environ['PREFECT_SERVER_ANALYTICS_ENABLED'] = 'false'

HEADER = ['Invoice', 'StockCode', 'Description', 'Quantity', 'InvoiceDate', 'Price', 'Customer ID', 'Country']

# Rows shaped like the real UCI Online Retail II workbook, one per case the
# pipeline has to handle. Numbers and dates are real Excel numbers and dates,
# not text, exactly like the source file.
SHEET_2009 = [
    [489434, 85048, '15CM CHRISTMAS GLASS BALL 20 LIGHTS', 12, datetime(2009, 12, 1, 7, 45), 6.95, 13085, 'United Kingdom'],
    [489434, '79323P', 'PINK CHERRY LIGHTS', 12, datetime(2009, 12, 1, 7, 45), 6.75, 13085, 'United Kingdom'],
    # exact duplicate line: kept, the customer bought it twice on one invoice
    [489434, '79323P', 'PINK CHERRY LIGHTS', 12, datetime(2009, 12, 1, 7, 45), 6.75, 13085, 'United Kingdom'],
    # guest checkout: no customer id
    [489435, 22350, 'CAT BOWL', 10, datetime(2009, 12, 1, 9, 0), 2.55, None, 'United Kingdom'],
    # cancellation: invoice starts with C, negative quantity
    ['C489449', 22087, 'PAPER BUNTING WHITE LACE', -12, datetime(2009, 12, 1, 10, 33), 2.95, 16321, 'Australia'],
    # postage: a sale, but not a product
    [489436, 'POST', 'POSTAGE', 1, datetime(2009, 12, 1, 11, 0), 18.0, 12682, 'France'],
    [489436, 21232, 'STRAWBERRY CERAMIC TRINKET BOX', 24, datetime(2009, 12, 1, 11, 0), 1.25, 12682, 'France'],
    # same stock code, different description
    [489437, 21232, 'STRAWBERRY CERAMIC TRINKET POT', 6, datetime(2009, 12, 2, 12, 0), 1.25, 13085, 'United Kingdom'],
    # stock written off: negative quantity without a C invoice
    [489438, 22041, None, -50, datetime(2009, 12, 2, 13, 0), 0, None, 'United Kingdom'],
    # bad-debt entry: negative price
    ['A506401', 'B', 'Adjust bad debt', 1, datetime(2009, 12, 2, 14, 0), -53594.36, None, 'United Kingdom'],
    # bad data: quantity is not a number
    [489439, 22064, 'PINK DOUGHNUT TRINKET POT', 'abc', datetime(2009, 12, 2, 15, 0), 1.65, 13085, 'United Kingdom'],
    # this invoice is repeated on the second sheet
    [536365, '85123A', 'WHITE HANGING HEART T-LIGHT HOLDER', 6, datetime(2010, 12, 1, 8, 26), 2.55, 17850, 'United Kingdom'],
]

SHEET_2010 = [
    [536365, '85123A', 'WHITE HANGING HEART T-LIGHT HOLDER', 6, datetime(2010, 12, 1, 8, 26), 2.55, 17850, 'United Kingdom'],
    # lowercase letter suffix on the stock code
    [536366, '85123a', 'WHITE HANGING HEART T-LIGHT HOLDER', 4, datetime(2010, 12, 1, 8, 28), 2.55, 17850, 'United Kingdom'],
    # discount: a cancellation that is not a product
    ['C536379', 'D', 'Discount', -1, datetime(2010, 12, 1, 9, 41), 27.5, 14527, 'United Kingdom'],
]


def _is_this_machine(host) -> bool:
    """True for 127.0.0.1, ::1 and localhost."""
    if host == 'localhost':
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


@pytest.fixture(autouse=True, scope='session')
def no_internet():
    """Stop every test from reaching another machine.

    A test that downloads from the real server passes or fails with the state
    of that server, and a run that really downloaded would be slow and rude.
    Test servers on 127.0.0.1 and the database are not affected.

    Two places are guarded. httpx is checked by the address in the request,
    because behind a proxy the socket only ever connects to the proxy. Sockets
    are checked for everything else. Each attempt is written to the list this
    fixture returns.
    """
    attempts = []
    real_connect = socket.socket.connect
    real_send = httpx.HTTPTransport.handle_request

    def connect(self, address):
        if isinstance(address, tuple) and not _is_this_machine(address[0]):
            attempts.append(address)
            raise OSError('Network access is blocked in the tests')
        return real_connect(self, address)

    def send(self, request):
        if not _is_this_machine(request.url.host):
            attempts.append((request.url.host, request.url.port))
            raise httpx.ConnectError('Network access is blocked in the tests')
        return real_send(self, request)

    socket.socket.connect = connect
    httpx.HTTPTransport.handle_request = send
    yield attempts
    socket.socket.connect = real_connect
    httpx.HTTPTransport.handle_request = real_send


@pytest.fixture(autouse=True)
def fail_if_a_test_tried_the_network(no_internet):
    """The code under test may catch the error and carry on, so check the list as well."""
    no_internet.clear()
    yield
    assert not no_internet, f'The test tried to reach {no_internet[0]}'


@pytest.fixture
def workbook_path(tmp_path):
    wb = Workbook()
    first = wb.active
    first.title = 'Year 2009-2010'
    first.append(HEADER)
    for row in SHEET_2009:
        first.append(row)
    second = wb.create_sheet('Year 2010-2011')
    second.append(HEADER)
    for row in SHEET_2010:
        second.append(row)
    path = tmp_path / 'online_retail_II.xlsx'
    wb.save(path)
    return path


@pytest.fixture(scope='session')
def engine():
    """A real PostgreSQL database for the integration tests.

    These tests REPLACE all pipeline data in the database they connect to, so
    they only ever use TEST_DATABASE_URL. They never fall back to
    DATABASE_URL, which may point at your real local or Azure database.
    Without TEST_DATABASE_URL they are skipped.
    """
    url = os.getenv('TEST_DATABASE_URL')
    if not url:
        pytest.skip('TEST_DATABASE_URL is not set')
    engine = create_engine(url)
    try:
        with engine.connect() as conn:
            conn.execute(text('SELECT 1'))
    except Exception as exc:
        pytest.skip(f'PostgreSQL not reachable: {exc}')

    from src.db.migrate import apply_schema
    apply_schema(engine)
    return engine


@pytest.fixture
def other_engine(engine):
    """A second, empty database on the same server (advisory locks are per database)."""
    from sqlalchemy.engine import make_url

    url = make_url(os.environ['TEST_DATABASE_URL'])
    name = f'{url.database}_other'
    admin = create_engine(url.set(database='postgres'), isolation_level='AUTOCOMMIT')
    try:
        with admin.connect() as conn:
            exists = conn.execute(text('SELECT 1 FROM pg_database WHERE datname = :n'), {'n': name}).scalar()
            if not exists:
                conn.execute(text(f'CREATE DATABASE {name}'))
    except Exception as exc:
        pytest.skip(f'cannot create a second database: {type(exc).__name__}')
    other = create_engine(url.set(database=name))
    yield other
    other.dispose()
    admin.dispose()


@pytest.fixture
def small_data_gate(monkeypatch):
    """The fixture workbook has 14 lines, far below the production floor.

    It also covers 1 Dec 2009 to 1 Dec 2010, not the real file's two years, so
    the source check is told to expect exactly that range.
    """
    from src.source import online_retail

    monkeypatch.setenv('MAX_QUARANTINE_PCT', '50')
    monkeypatch.setattr(online_retail, 'MIN_SOURCE_ROWS', 1)
    monkeypatch.setattr(online_retail, 'FIRST_WEEK', date(2009, 11, 30))
    monkeypatch.setattr(online_retail, 'LAST_WEEK', date(2010, 11, 29))


@pytest.fixture
def empty_pipeline(engine):
    """Every pipeline table empty, so a test starts from a database that has never loaded."""
    with engine.begin() as conn:
        conn.execute(text('DELETE FROM gold.daily_market_sales'))
        conn.execute(text('DELETE FROM gold.product_returns'))
        conn.execute(text('DELETE FROM silver.product_names'))
        conn.execute(text('DELETE FROM silver.markets'))
        conn.execute(text('DELETE FROM silver.products'))
        conn.execute(text('DELETE FROM bronze.loaded_weeks'))
        conn.execute(text('DELETE FROM bronze.pipeline_runs'))
        conn.execute(text('TRUNCATE silver.order_lines, bronze.raw_order_lines RESTART IDENTITY'))
    return engine


@pytest.fixture
def five_weeks(empty_pipeline, small_data_gate, monkeypatch):
    """Treat 1 to 5 weeks of March 2010 as the whole file, on top of an empty database."""
    from src.source import online_retail
    from tests.lines import W1, W5

    monkeypatch.setattr(online_retail, 'FIRST_WEEK', W1)
    monkeypatch.setattr(online_retail, 'LAST_WEEK', W5)
