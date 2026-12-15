"""Which business weeks exist, which are due, and which week a line belongs to.

Nothing here touches the database, so it is easy to test.

The file covers about two years. Each run loads the weeks that are "due",
as if the data were arriving week by week. The business date is today minus
835 weeks (16 years, same weekday), so the file's first Monday (30 Nov 2009)
meets a real calendar that is 16 years later.
"""
from datetime import date, timedelta
from typing import Optional

import pandas as pd

from src.errors import PipelineError
from src.source import online_retail

OFFSET_WEEKS = 835

# The data ends in the week of 5 December 2011. A business date a few weeks
# later still means "everything"; one further out is more likely a typo.
LAST_BUSINESS_DATE = date(2011, 12, 31)


def business_date_for(today: date, offset_weeks: int = OFFSET_WEEKS) -> date:
    return today - timedelta(weeks=offset_weeks)


def check_business_date(business_date: date) -> None:
    """Refuse a business date given by hand that is past the end of the data.

    The clock may run past it (a replay that is complete says so), but a date
    typed by hand that far out would load every week by accident.
    """
    if business_date > LAST_BUSINESS_DATE:
        raise PipelineError(
            f'The business date {business_date} is after {LAST_BUSINESS_DATE}, and the data ends on 9 December 2011. '
            'To load every week, use --all-weeks'
        )


def all_weeks() -> list:
    """The Monday of every week from the file's first week to its last, in order."""
    first, last = online_retail.FIRST_WEEK, online_retail.LAST_WEEK
    return [first + timedelta(weeks=n) for n in range((last - first).days // 7 + 1)]


def weeks_due(business_date: Optional[date], loaded) -> list:
    """Weeks that have ended before the business date and are not loaded yet.

    A week is over once its Sunday is before the business date. Counting from
    what is already loaded (not from "the next week") lets one run catch up
    after missed runs. Without a business date every week counts.
    """
    done = set(loaded)
    return [week for week in all_weeks()
            if (business_date is None or week + timedelta(days=6) < business_date) and week not in done]


def split_weeks(lines: pd.DataFrame) -> dict:
    """Group the lines by business week. Every week of the file is a key, even an empty one.

    The week comes from the first ten characters of the date, which is enough
    for a Monday to be found even when the time part is odd. A line whose date
    cannot be read, or lies outside the file's weeks, joins the week of the
    line above it (the file is in date order). Lines before the first readable
    one go to the first week. SQL later quarantines such a line, because its
    own date is not inside the week it was given.

    Each part gets a business_week column (ISO text) for the bronze table.
    """
    weeks = all_weeks()
    days = pd.to_datetime(lines['invoice_date'].str[:10], format='%Y-%m-%d', errors='coerce')
    monday = days - pd.to_timedelta(days.dt.dayofweek, unit='D')
    in_range = monday.between(pd.Timestamp(weeks[0]), pd.Timestamp(weeks[-1]))
    monday = monday.where(in_range).ffill().fillna(pd.Timestamp(weeks[0]))

    tagged = lines.assign(business_week=monday.dt.strftime('%Y-%m-%d'))
    groups = {key: part for key, part in tagged.groupby('business_week')}
    if sum(len(part) for part in groups.values()) != len(lines):
        raise PipelineError('The weeks do not add up to the rows of the file')
    return {week: groups.get(week.isoformat(), tagged.iloc[0:0]) for week in weeks}


def day_range(weeks) -> tuple:
    """(first day, day after the last day) of the given weeks, for half-open date filters."""
    return min(weeks), max(weeks) + timedelta(days=7)


def month_range(weeks) -> tuple:
    """(first of the first month, first of the month after the last) that the weeks touch.

    A week can cross a month end, so both of its months count. Monthly gold
    is rebuilt for every month in this range.
    """
    first_day, after_last_day = day_range(weeks)
    last_day = after_last_day - timedelta(days=1)
    last_month = last_day.replace(day=1)
    next_month = (last_month + timedelta(days=32)).replace(day=1)
    return first_day.replace(day=1), next_month
