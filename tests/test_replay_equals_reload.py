"""Loading the weeks one after another must give the same rows as one full reload.

The file has everything that could make the two paths differ: lines with a
wrong date (a future year, 1909, unreadable, missing), a first line without a
date, an empty week, a week that crosses a month end, a late return, and a
product that is renamed. Load timestamps and internal ids are ignored.
"""
from datetime import date, timedelta

import pytest

from src.orchestrate.pipeline_flow import reload, replay
from tests.lines import W1, W2, W3, W4, W5, extract_of, rows

# Every column except load timestamps and internal ids.
TABLES = {
    'bronze.raw_order_lines': 'source_sheet, line_no, invoice, stock_code, description, quantity, invoice_date, '
                              'price, customer_id, country, business_week, _source_sha256, _is_quarantined, '
                              '_quarantine_reason',
    'silver.order_lines': 'line_no, invoice_no, stock_code, quantity, unit_price, line_amount, invoice_ts, '
                          'invoice_date, customer_id, country, line_type, is_product, description',
    'silver.markets': 'country, is_domestic, first_order_date, last_order_date',
    'silver.products': 'stock_code, description, description_variants, is_product, first_seen, last_seen',
    'silver.product_names': 'stock_code, name, valid_from, valid_to',
    'gold.daily_market_sales': 'report_date, country, gross_revenue, returns_value, net_revenue, order_count, '
                               'units_sold, avg_order_value',
    'gold.product_returns': 'report_month, stock_code, description, units_sold, units_returned, returns_value, '
                            'return_rate',
    'bronze.loaded_weeks': 'week_start, source_sha256, rules_version, source_rows',
}


@pytest.fixture(autouse=True)
def start_with_five_weeks(five_weeks):
    pass


def the_file():
    sale = {'quantity': '3', 'price': '2.5'}
    return extract_of(
        {'invoice_date': 'not a date', 'invoice': '510000', **sale},                           # first line, no date
        {'invoice_date': '2010-03-01 09:00:00', 'invoice': '510001', 'description': 'OLD NAME', **sale},
        {'invoice_date': '2010-03-02 10:00:00', 'invoice': '510002', 'stock_code': '22087',
         'description': 'BUNTING', 'country': 'France', **sale},
        {'invoice_date': '2091-03-02 10:00:00', 'invoice': '510003', **sale},                  # joins the line above
        {'invoice_date': '2010-03-03 10:00:00', 'invoice': '510004', 'description': 'OLD NAME', **sale},
        # nothing in the week of 8 March
        {'invoice_date': '2010-03-16 10:00:00', 'invoice': 'C510005', 'quantity': '-1', 'price': '2.5',
         'description': 'HEART RETURN NOTE'},
        {'invoice_date': '1909-03-16 10:00:00', 'invoice': '510006', **sale},
        {'invoice_date': None, 'invoice': '510007', **sale},
        {'invoice_date': '2010-03-17 10:00', 'invoice': '510008', 'stock_code': '21232',
         'description': 'TRINKET BOX', 'quantity': '24', 'price': '1.25'},                     # no seconds
        {'invoice_date': '2010-03-23 10:00:00', 'invoice': '510009', 'quantity': '5', 'price': '0'},   # free line
        {'invoice_date': '2010-03-24 10:00:00', 'invoice': '510010', 'stock_code': 'POST',
         'description': 'POSTAGE', 'quantity': '1', 'price': '18'},
        {'invoice_date': '2010-03-30 10:00:00', 'invoice': '510011', 'description': 'NEW NAME', **sale},
        {'invoice_date': '2010-04-01 08:00:00', 'invoice': '510012', 'description': 'NEW NAME', **sale},
        {'invoice_date': '2010-04-01 10:00:00', 'invoice': '510013', 'description': 'NEW NAME', **sale},
        # a late return: the week of 29 March, for a product sold earlier
        {'invoice_date': '2010-04-02 10:00:00', 'invoice': 'C510014', 'stock_code': '21232', 'quantity': '-4',
         'price': '1.25', 'description': 'TRINKET BOX'},
        {'invoice_date': '2010-04-02 11:00:00', 'invoice': '510015', 'stock_code': '22087',
         'description': 'BUNTING', 'country': 'France', **sale},
        # The first and last second of weeks and of months. A week that is a
        # day too short, or a gold slice that misses its Sunday, shows here.
        *(
            {'invoice_date': moment, 'invoice': invoice, 'stock_code': '20725', 'description': 'LUNCH BAG', **sale}
            for invoice, moment in (
                ('510016', '2010-03-07 23:59:59'),   # Sunday, last day of week one
                ('510017', '2010-03-15 00:00:00'),   # Monday, first day of week three
                ('510018', '2010-03-21 23:59:59'),   # Sunday, end of week three
                ('510019', '2010-03-22 00:00:00'),   # Monday
                ('510020', '2010-03-28 23:59:59'),   # Sunday
                ('510021', '2010-03-31 23:59:59'),   # last second of March, inside week five
                ('510022', '2010-04-01 00:00:00'),   # first second of April, same week
                ('510023', '2010-04-04 23:59:59'),   # Sunday, last day of week five and of the file
            )
        ),
    )


def snapshot(engine) -> dict:
    return {table: rows(engine, f'SELECT {columns} FROM {table} ORDER BY {columns}')
            for table, columns in TABLES.items()}


def replay_in_steps(engine, extracted, week_ends):
    for business_date in week_ends:
        replay(engine, extracted, business_date)


@pytest.mark.parametrize('how, week_ends', [
    ('one run', [None]),
    ('one run per week', [W + timedelta(days=7) for W in (W1, W2, W3, W4, W5)]),
    ('a run that skips weeks, then another', [date(2010, 3, 22), None]),
])
def test_replaying_all_weeks_gives_the_same_rows_as_one_full_reload(engine, how, week_ends):
    extracted = the_file()
    replay_in_steps(engine, extracted, week_ends)
    replayed = snapshot(engine)

    reload(engine, extracted, None)
    reloaded = snapshot(engine)

    for table in TABLES:
        assert replayed[table] == reloaded[table], f'{table} differs ({how})'


def test_a_reload_must_be_told_its_business_date(engine):
    with pytest.raises(TypeError):
        reload(engine, the_file())


def test_the_comparison_is_not_empty(engine):
    reload(engine, the_file(), None)
    shown = snapshot(engine)
    assert len(shown['bronze.raw_order_lines']) == 24          # bronze holds every line of the file
    assert len(shown['bronze.loaded_weeks']) == 5
    assert {r[0] for r in shown['bronze.loaded_weeks']} == {W1, W2, W3, W4, W5}
    assert sorted((r for r in shown['silver.product_names'] if r[0] == '85123A'), key=lambda r: r[2]) == [
        ('85123A', 'OLD NAME', date(2010, 3, 1), date(2010, 3, 31)),
        ('85123A', 'NEW NAME', date(2010, 4, 1), None)]
    assert len(shown['gold.product_returns']) > 3
    assert sum(r[2] == '20725' for r in shown['silver.order_lines']) == 8   # every week-edge line is in silver
    reasons = {r[-1] for r in shown['bronze.raw_order_lines'] if r[-2]}
    assert reasons == {'invoice date cannot be read', 'invoice date is in the future',
                       'invoice date is outside its week'}


def test_the_late_return_is_valid_in_its_own_month(engine):
    reload(engine, the_file(), None)
    returned = rows(engine, "SELECT units_sold, units_returned, description FROM gold.product_returns "
                            "WHERE stock_code = '21232' AND report_month = '2010-04-01'")
    assert returned == [(0, 4, 'TRINKET BOX')]
