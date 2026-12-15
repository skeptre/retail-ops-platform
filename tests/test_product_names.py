"""Product names over time: one period per name, built from paid sale lines only.

The rule: a product's name in a month is the description used most on its
sale lines (price above zero) that month. A tie goes to the alphabetically
first name. A month without such a sale keeps the earlier name.
"""
import pytest

from tests.lines import extract_of, load_these_weeks, make_lines, rows, scalar
from src.orchestrate.pipeline_flow import reload

CODE = '85123A'


@pytest.fixture(autouse=True)
def start_empty(empty_pipeline, small_data_gate):
    pass


def sale(month: str, name, n: int = 1, **more) -> list:
    """n sale lines of one product in the given month (YYYY-MM)."""
    return [{'invoice_date': f'{month}-10 10:00:00', 'description': name, 'invoice': f'{month[2:4]}{month[5:]}{i}',
             **more} for i in range(n)]


def names(engine, code=CODE) -> list:
    return rows(engine, f"""SELECT name, valid_from::TEXT, valid_to::TEXT FROM silver.product_names
                            WHERE stock_code = '{code}' ORDER BY valid_from""")


def load(engine, *line_rows):
    flat = [row for group in line_rows for row in group]
    reload(engine, extract_of(*flat), None)


def test_one_row_per_name_period(engine):
    load(engine, sale('2010-01', 'OLD NAME', 2), sale('2010-02', 'OLD NAME'), sale('2010-03', 'NEW NAME', 2))
    assert names(engine) == [('OLD NAME', '2010-01-01', '2010-02-28'), ('NEW NAME', '2010-03-01', None)]


def test_periods_have_no_gaps_or_overlaps_and_one_current_row(engine):
    load(engine, sale('2010-01', 'A'), sale('2010-03', 'B'), sale('2010-04', 'A'), sale('2010-06', 'C'),
         sale('2010-02', 'X', stock_code='22087'), sale('2010-05', 'Y', stock_code='22087'))
    broken = scalar(engine, """
        SELECT COUNT(*) FROM (
            SELECT valid_to, LEAD(valid_from) OVER (PARTITION BY stock_code ORDER BY valid_from) AS next_from
            FROM silver.product_names) p
        WHERE next_from IS NOT NULL AND valid_to IS DISTINCT FROM next_from - 1
    """)
    current = rows(engine, 'SELECT stock_code, COUNT(*) FROM silver.product_names WHERE valid_to IS NULL '
                           'GROUP BY 1 ORDER BY 1')
    assert broken == 0
    assert current == [('22087', 1), ('85123A', 1)]


def test_a_name_that_comes_back_starts_a_new_period(engine):
    load(engine, sale('2010-01', 'A'), sale('2010-02', 'B'), sale('2010-03', 'A'))
    assert [n[0] for n in names(engine)] == ['A', 'B', 'A']


def test_a_month_without_a_sale_keeps_the_period_before_it(engine):
    load(engine, sale('2010-01', 'A'), sale('2010-04', 'A'))
    assert names(engine) == [('A', '2010-01-01', None)]


def test_the_most_used_name_wins_the_month(engine):
    load(engine, sale('2010-01', 'MINOR', 1), sale('2010-01', 'MAJOR', 2))
    assert names(engine) == [('MAJOR', '2010-01-01', None)]


def test_two_names_in_one_month_always_resolve_the_same_way(engine):
    """A tie goes to the alphabetically first name, whatever the order of the lines."""
    forward = [*sale('2010-01', 'BETA'), *sale('2010-01', 'ALPHA', invoice='99999')]
    load(engine, forward)
    first = names(engine)
    load(engine, list(reversed(forward)))
    assert first == names(engine) == [('ALPHA', '2010-01-01', None)]


@pytest.mark.parametrize('other', [
    {'price': '0'},                                   # a free line
    {'quantity': '-3', 'invoice': 'C900001'},         # a cancellation
    {'quantity': '-3', 'invoice': '900002'},          # stock written off
    {'description': None},                            # no name at all
    {'description': '   '},
])
def test_only_sale_lines_with_a_price_above_zero_can_change_a_name(engine, other):
    other = {'description': 'IMPOSTOR', 'invoice_date': '2010-02-10 10:00:00', 'invoice': '900003', **other}
    load(engine, sale('2010-01', 'REAL'), [other], [{**other, 'invoice': '900004'}], [{**other, 'invoice': '900005'}])
    assert names(engine) == [('REAL', '2010-01-01', None)]


def description_in_gold(engine, month: str, code=CODE):
    return scalar(engine, f"SELECT description FROM gold.product_returns "
                          f"WHERE report_month = '{month}' AND stock_code = '{code}'")


def test_gold_shows_the_name_valid_in_that_month(engine):
    load(engine, sale('2010-01', 'OLD NAME'), sale('2010-03', 'NEW NAME'))
    assert description_in_gold(engine, '2010-01-01') == 'OLD NAME'
    assert description_in_gold(engine, '2010-03-01') == 'NEW NAME'


def test_gold_shows_the_name_of_the_period_in_a_month_with_only_returns(engine):
    returned = {'invoice_date': '2010-02-10 10:00:00', 'quantity': '-1', 'invoice': 'C900001', 'description': 'WHATEVER'}
    load(engine, sale('2010-01', 'OLD NAME'), [returned], sale('2010-03', 'NEW NAME'))
    assert description_in_gold(engine, '2010-02-01') == 'OLD NAME'


def test_a_return_before_the_first_sale_uses_its_own_most_used_name(engine):
    returns = [{'invoice_date': '2010-01-10 10:00:00', 'quantity': '-1', 'invoice': f'C90000{i}', 'description': d}
               for i, d in enumerate(['ZED', 'ALPHA', 'ZED'])]
    load(engine, returns, sale('2010-03', 'LATER NAME'))
    assert description_in_gold(engine, '2010-01-01') == 'ZED'


def test_gold_never_takes_its_name_from_the_products_table(engine):
    load(engine, sale('2010-01', 'OLD NAME', 1), sale('2010-02', 'NEW NAME', 3))
    assert scalar(engine, f"SELECT description FROM silver.products WHERE stock_code = '{CODE}'") == 'NEW NAME'
    assert description_in_gold(engine, '2010-01-01') == 'OLD NAME'


def test_names_are_rebuilt_when_a_later_week_adds_sales(engine):
    lines = make_lines(
        {'invoice_date': '2010-03-02 10:00:00', 'description': 'EARLY', 'invoice': '700001'},
        {'invoice_date': '2010-03-09 10:00:00', 'description': 'LATE', 'invoice': '700002'},
        {'invoice_date': '2010-03-10 10:00:00', 'description': 'LATE', 'invoice': '700003'},
    )
    load_these_weeks(engine, lines, '2010-03-01')
    assert names(engine) == [('EARLY', '2010-03-01', None)]
    load_these_weeks(engine, lines, '2010-03-08')
    assert names(engine) == [('LATE', '2010-03-01', None)]
