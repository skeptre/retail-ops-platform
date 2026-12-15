"""Which business week a line belongs to, and which weeks a run must load."""
from datetime import date, timedelta

import pandas as pd
import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from src.errors import PipelineError
from src.orchestrate import replay
from src.source import online_retail


def lines_of(*dates) -> pd.DataFrame:
    return pd.DataFrame({
        'line_no': [str(i + 1) for i in range(len(dates))],
        'invoice_date': list(dates),
    })


# ---- the clock -------------------------------------------------------------

def test_the_business_date_is_835_weeks_back():
    assert replay.business_date_for(date(2026, 12, 21)) == date(2010, 12, 20)


def test_the_business_date_keeps_the_weekday_over_a_leap_day():
    today = date(2028, 2, 29)
    assert replay.business_date_for(today).weekday() == today.weekday()


def test_a_week_is_due_once_its_sunday_is_before_the_business_date():
    assert date(2010, 12, 13) in replay.weeks_due(date(2010, 12, 20), [])
    assert date(2010, 12, 13) not in replay.weeks_due(date(2010, 12, 19), [])
    assert date(2010, 12, 20) not in replay.weeks_due(date(2010, 12, 20), [])


def test_the_first_run_on_21_december_2026_loads_55_weeks():
    due = replay.weeks_due(replay.business_date_for(date(2026, 12, 21)), [])
    assert (len(due), due[0], due[-1]) == (55, online_retail.FIRST_WEEK, date(2010, 12, 13))


def test_loaded_weeks_are_not_due_again():
    loaded = [online_retail.FIRST_WEEK, online_retail.FIRST_WEEK + timedelta(weeks=1)]
    due = replay.weeks_due(date(2010, 1, 1), loaded)
    assert due == [online_retail.FIRST_WEEK + timedelta(weeks=n) for n in (2, 3)]


def test_without_a_business_date_every_week_is_due():
    assert replay.weeks_due(None, []) == replay.all_weeks()


def test_no_week_is_due_after_the_last_one_is_loaded():
    everything = replay.weeks_due(date(2030, 1, 1), [])
    assert everything[-1] == online_retail.LAST_WEEK
    assert replay.weeks_due(date(2030, 1, 1), everything) == []


# ---- splitting the file ----------------------------------------------------

def test_every_week_of_the_file_is_present_even_when_empty():
    parts = replay.split_weeks(lines_of('2009-12-01 10:00:00', '2009-12-15 10:00:00'))
    assert len(parts) == len(replay.all_weeks())
    assert len(parts[date(2009, 12, 7)]) == 0


def test_a_line_goes_to_the_week_of_its_date():
    parts = replay.split_weeks(lines_of(
        '2009-12-06 23:59:59',   # Sunday: still the week of 30 Nov
        '2009-12-07 00:00:00',   # Monday: the next week
    ))
    assert list(parts[date(2009, 11, 30)]['line_no']) == ['1']
    assert list(parts[date(2009, 12, 7)]['line_no']) == ['2']


def test_a_date_without_seconds_or_with_a_timezone_still_finds_its_week():
    parts = replay.split_weeks(lines_of('2009-12-08 10:00', '2009-12-09T10:00:00+01:00'))
    assert list(parts[date(2009, 12, 7)]['line_no']) == ['1', '2']


@pytest.mark.parametrize('bad', ['2010-02-30 10:00:00', 'not a date', None, '', '2091-01-01 10:00:00',
                                 '1909-01-01 10:00:00', '0001-01-01 00:00:00'])
def test_a_bad_date_goes_to_the_week_of_the_line_above(bad):
    parts = replay.split_weeks(lines_of('2009-12-08 10:00:00', bad, '2009-12-09 10:00:00'))
    assert list(parts[date(2009, 12, 7)]['line_no']) == ['1', '2', '3']


def test_leading_bad_lines_go_to_the_first_week():
    parts = replay.split_weeks(lines_of(None, '2009-12-08 10:00:00'))
    assert list(parts[online_retail.FIRST_WEEK]['line_no']) == ['1']
    assert list(parts[date(2009, 12, 7)]['line_no']) == ['2']


def test_every_line_ends_up_in_exactly_one_week():
    frame = lines_of(*(['2009-12-01 10:00:00', 'bad', '2011-12-09 10:00:00', '2091-01-01 00:00:00'] * 3))
    assert sum(len(part) for part in replay.split_weeks(frame).values()) == len(frame)


def test_split_stops_if_the_weeks_do_not_add_up(monkeypatch):
    monkeypatch.setattr(replay.pd.DataFrame, 'groupby', lambda self, *a, **k: iter([]))
    with pytest.raises(PipelineError, match='weeks do not add up'):
        replay.split_weeks(lines_of('2009-12-01 10:00:00'))


def test_each_part_carries_its_week_as_a_column():
    parts = replay.split_weeks(lines_of('2009-12-08 10:00:00'))
    assert list(parts[date(2009, 12, 7)]['business_week']) == ['2009-12-07']


# ---- the migration ---------------------------------------------------------

def test_a_new_bronze_row_needs_a_business_week(engine):
    with pytest.raises(IntegrityError):
        with engine.begin() as conn:
            conn.execute(text("INSERT INTO bronze.raw_order_lines (line_no, invoice) VALUES ('1', '1')"))


def test_the_replay_tables_exist(engine):
    with engine.connect() as conn:
        for sql in ('SELECT week_start, source_sha256, rules_version, source_rows, run_id FROM bronze.loaded_weeks',
                    'SELECT mode, business_date, covered_from, covered_to, note FROM bronze.pipeline_runs',
                    'SELECT stock_code, name, valid_from, valid_to FROM silver.product_names',
                    'SELECT description FROM silver.order_lines'):
            conn.execute(text(sql))
