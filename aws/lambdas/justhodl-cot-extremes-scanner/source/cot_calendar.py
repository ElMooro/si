"""When the CFTC publishes a Commitments of Traders report. Pure; no clock, no network.

A report shows positions at the close of a Tuesday and is published that Friday at 3:30 pm New York time. A US
federal holiday falling from the positions day to that Friday moves publication one business day later for each
holiday (Thanksgiving week: Monday). When the Tuesday itself is a holiday the positions are Monday's.

The rule a rank is read by follows from it: a report is the current one until the next report is due. In an ordinary
week that is ten days after the positions date - the limit the first publication always used; in a holiday week it is
eleven to fourteen. A report older than that is stale: the CFTC is late, or the warehouse is.
"""
from datetime import date, timedelta

ORDINARY_LIMIT_DAYS = 10
LONGEST_LIMIT_DAYS = 14


def _nth(year, month, weekday, n):
    first = date(year, month, 1)
    return first + timedelta(days=(weekday - first.weekday()) % 7 + 7 * (n - 1))


def _last(year, month, weekday):
    nxt = date(year + (month == 12), month % 12 + 1, 1)
    last = nxt - timedelta(days=1)
    return last - timedelta(days=(last.weekday() - weekday) % 7)


def federal_holidays(year):
    """{the day it is observed: name} for one calendar year's US federal holidays (a Saturday one is observed on
    the Friday, a Sunday one on the Monday; New Year's Day of the next year can be observed on 31 December)."""
    fixed = [(date(year, 1, 1), "New Year's Day"), (date(year, 7, 4), "Independence Day"), (date(year, 11, 11), "Veterans Day"),
             (date(year, 12, 25), "Christmas Day"), (date(year + 1, 1, 1), "New Year's Day")]
    if year >= 2021:
        fixed.append((date(year, 6, 19), "Juneteenth"))
    out = {}
    for day, name in fixed:
        seen = day - timedelta(days=1) if day.weekday() == 5 else day + timedelta(days=1) if day.weekday() == 6 else day
        if seen.year == year:
            out[seen] = name
    out[_nth(year, 1, 0, 3)] = "Martin Luther King Jr. Day"
    out[_nth(year, 2, 0, 3)] = "Washington's Birthday"
    out[_last(year, 5, 0)] = "Memorial Day"
    out[_nth(year, 9, 0, 1)] = "Labor Day"
    out[_nth(year, 10, 0, 2)] = "Columbus Day"
    out[_nth(year, 11, 3, 4)] = "Thanksgiving Day"
    return out


def holiday(day):
    return federal_holidays(day.year).get(day)


def next_business_day(day):
    day += timedelta(days=1)
    while day.weekday() >= 5 or holiday(day):
        day += timedelta(days=1)
    return day


def release(positions):
    """(the day the report of positions at `positions` is due, [the holidays that moved it])."""
    friday = positions + timedelta(days=(4 - positions.weekday()) % 7)
    moved, due = [], friday
    day = positions
    while day <= friday:
        name = holiday(day)
        if name and day.weekday() < 5:
            moved.append(name)
        day += timedelta(days=1)
    for _ in moved:
        due = next_business_day(due)                 # a Friday holiday: the one move lands on Monday
    return due, moved


def next_positions(positions):
    """The positions day of the report after this one: next week's Tuesday, or its Monday when that Tuesday is a holiday."""
    tuesday = positions - timedelta(days=positions.weekday()) + timedelta(days=8)
    return tuesday - timedelta(days=1) if holiday(tuesday) else tuesday


def next_report(positions):
    """{"positions_of", "due", "moved_by"} for the report after the one of `positions`."""
    nxt = next_positions(positions)
    due, moved = release(nxt)
    return {"positions_of": nxt, "due": due, "moved_by": moved}


def current_limit_days(positions):
    """How many days after its positions date a report is still the current one: until the next is due."""
    days = (next_report(positions)["due"] - positions).days
    return max(ORDINARY_LIMIT_DAYS, min(LONGEST_LIMIT_DAYS, days))
