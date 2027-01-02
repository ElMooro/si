"""What FMP says of a fund, read into a dated reading. Pure: a document in, a row out.

FMP's description of a fund (etf/info) carries the fund's net assets and NAV as the ISSUER's own page gives them:
measured on 2026-11-30 (ops 7115) against ETF Global's figure of the same session, within 0.1% for nearly every
issuer and to the dollar for many (Schwab, JPMorgan, First Trust, Global X, WisdomTree, Goldman Sachs, Capital
Group, American Century, PIMCO, Dimensional ...). Net assets over NAV is the fund's shares outstanding; the change
in shares times NAV is its flow. For the issuers that publish no file of their own to read, this is the daily series
left when ETF Global's feed (through Massive) is gone.

Three things it is not:
  * FMP does not date the figure. It is the issuer's figure of the last session that had closed before FMP read the
    page; FMP says when it read it (updatedAt). A reading is kept only when the NET ASSETS have changed: a fund's
    assets do not stand still to the dollar from one session to the next, so net assets that have not moved while
    the NAV has are an old figure beside a new NAV (some issuers post assets once a month) - their quotient would be
    a flow nobody made. Measured on 5,729 funds read on 2026-11-30 (ops 7116): the session a reading is dated on
    carries that session's NAV at ETF Global on 98.1% of funds.
  * FMP gives NAV to the cent. Shares made of it are off by up to half a cent in the NAV - a part in several thousand
    on any one day, nothing over a week (the error does not add up: it is in the two ends only). A reader that ranks
    funds on one day's flow has to allow for it (the universe does).
  * A few issuers publish a rounded figure, once a month (Vanguard: "$1.0 trillion"; Fidelity, ARK, GMO to the ten
    million). A figure given no finer than a part in ten thousand is kept in the description and never in the ledger.

No identifier of a fund is kept: only the fields named in INFO_FIELDS are read from a document.
"""
from datetime import date, timedelta
import math
import re

VERSION = "1.0.0"
SCHEMA = "etf-assets.v1"
KEEP_ROWS = 420                 # days of ledger kept per fund
FINE = 1e-4                     # a figure given at least this finely (a part in ten thousand) can make a day's flow
INFO_FIELDS = (("issuer", "etfCompany"), ("asset_class", "assetClass"), ("expense_ratio", "expenseRatio"), ("inception", "inceptionDate"), ("holdings", "holdingsCount"),
               ("domicile", "domicile"), ("name", "name"), ("nav_currency", "navCurrency"))


def num(x):
    if isinstance(x, bool):
        return None
    if isinstance(x, (int, float)):
        return float(x) if math.isfinite(x) else None
    s = re.sub(r"[,$%\s]", "", str(x or ""))
    try:
        v = float(s)
    except ValueError:
        return None
    return v if math.isfinite(v) else None


def iso(text):
    m = re.match(r"(\d{4})-(\d{2})-(\d{2})", str(text or ""))
    if not m:
        return None
    try:
        return date(int(m.group(1)), int(m.group(2)), int(m.group(3))).isoformat()
    except ValueError:
        return None


def grain(aum):
    """How finely a figure is given: the largest power of ten that divides it, over the figure itself.
    124,071,547,788 -> 8e-12 (to the dollar); 37,758,700,000 -> 3e-6; 28,430,000,000 -> 4e-4 (to the ten million: rounded)."""
    n = int(round(aum or 0))
    if n <= 0:
        return None
    p = 1
    while n % (p * 10) == 0:
        p *= 10
    return p / n


def reading(doc):
    """FMP's document of one fund -> {aum, nav, updated, grain, fine, info} or None when it gives no net assets or NAV.
    `info` holds the named description fields and nothing else."""
    d = doc[0] if isinstance(doc, list) and doc else doc
    if not isinstance(d, dict):
        return None
    aum, nav = num(d.get("assetsUnderManagement")), num(d.get("nav"))
    info = {}
    for ours, theirs in INFO_FIELDS:
        v = d.get(theirs)
        if ours in ("expense_ratio",):
            v = num(v)
        elif ours == "holdings":
            v = int(num(v)) if num(v) is not None else None
        elif ours == "inception":
            v = iso(v)
        elif v is not None:
            v = str(v)[:120]
        if v not in (None, ""):
            info[ours] = v
    if not aum or not nav or aum <= 0 or nav <= 0:
        return {"aum": None, "nav": nav, "updated": str(d.get("updatedAt") or "")[:19], "grain": None, "fine": False, "info": info} if info else None
    g = grain(aum)
    return {"aum": aum, "nav": nav, "updated": str(d.get("updatedAt") or "")[:19], "grain": g, "fine": g is not None and g <= FINE, "info": info}


def _observed(d):
    """A holiday on a Saturday closes the Friday before, on a Sunday the Monday after."""
    if d.weekday() == 5:
        return d - timedelta(days=1)
    if d.weekday() == 6:
        return d + timedelta(days=1)
    return d


def _nth(year, month, weekday, n):
    d = date(year, month, 1)
    d += timedelta(days=(weekday - d.weekday()) % 7)
    return d + timedelta(days=7 * (n - 1))


def _last(year, month, weekday):
    d = date(year + (month == 12), month % 12 + 1, 1) - timedelta(days=1)
    return d - timedelta(days=(d.weekday() - weekday) % 7)


def _easter(year):
    a, b, c = year % 19, year // 100, year % 100
    d, e = b // 4, b % 4
    g = (8 * b + 13) // 25
    h = (19 * a + b - d - g + 15) % 30
    i, k = c // 4, c % 4
    m = (32 + 2 * e + 2 * i - h - k) % 7
    n = (a + 11 * h + 22 * m) // 451
    month, day = divmod(h + m - 7 * n + 114, 31)
    return date(year, month, day + 1)


def holidays(year):
    """The days the New York exchanges close by rule in a year (a closing by decree - a storm, a day of mourning - is
    not a rule: the sessions a large fund's own ledger holds tell of those)."""
    out = {_nth(year, 1, 0, 3), _nth(year, 2, 0, 3), _easter(year) - timedelta(days=2), _last(year, 5, 0), _nth(year, 9, 0, 1), _nth(year, 11, 3, 4),
           _observed(date(year, 7, 4)), _observed(date(year, 12, 25))}
    if year >= 2022:
        out.add(_observed(date(year, 6, 19)))
    new_year = date(year, 1, 1)
    if new_year.weekday() != 5:                       # on a Saturday it is not kept: the Friday before ends a year's books
        out.add(_observed(new_year))
    return {d.isoformat() for d in out}


def is_session(day, sessions=()):
    """A weekday that is no holiday by rule - and, inside the span the known sessions cover, one of them."""
    d = date.fromisoformat(day)
    if d.weekday() >= 5 or day in holidays(d.year):
        return False
    if sessions and sessions[0] <= day <= sessions[-1]:
        return day in set(sessions)
    return True


def session_before(day, sessions=()):
    """The newest session strictly before a calendar day."""
    d = date.fromisoformat(day) - timedelta(days=1)
    while not is_session(d.isoformat(), sessions):
        d -= timedelta(days=1)
    return d.isoformat()


def session_after(day, sessions=()):
    """The first session after a day."""
    d = date.fromisoformat(day) + timedelta(days=1)
    while not is_session(d.isoformat(), sessions):
        d += timedelta(days=1)
    return d.isoformat()


def take(ledger, ticker, rd, sessions, today):
    """Put a reading into the ledger {ticker: {"rows": [[date, nav, shares, net assets] newest first], "grain"}}.

    The figure belongs to the last session closed before FMP read the page. When that is not after the newest day
    already held and the figure differs, the figure is the NEXT session's (FMP read the page on the evening the issuer
    posted it) if that session has closed; else the day held is restated. Net assets that have not moved are no
    new reading, whatever the NAV beside them says.
    -> "added" | "same" | "restated" | "coarse" | "undated" | "none"."""
    if not rd or not rd.get("aum") or not rd.get("nav"):
        return "none"
    if not rd.get("fine"):
        return "coarse"
    read_day = iso(rd.get("updated"))
    if not read_day:
        return "undated"
    last_closed = session_before(today, sessions)
    day = min(session_before(read_day, sessions), last_closed)
    row = [day, round(rd["nav"], 6), round(rd["aum"] / rd["nav"], 2), round(rd["aum"], 2)]
    f = ledger.setdefault(ticker, {"rows": []})
    f["grain"] = rd.get("grain")
    rows = f["rows"]
    if rows:
        newest = rows[0]
        if newest[3] == row[3]:
            return "same"
        if day <= newest[0]:
            nxt = session_after(newest[0], sessions)
            if nxt <= last_closed:
                row[0] = nxt
            else:
                rows[0] = [newest[0]] + row[1:]
                return "restated"
    rows.insert(0, row)
    del rows[KEEP_ROWS:]
    return "added"


def sessions_of(*ledger_rows):
    """The days large funds' own ledgers hold (their issuers post every session): where they cover a span, a weekday
    they lack was a closing by decree. Each ledger is taken only where it has no hole of its own: from its newest day
    back to the first gap longer than a long weekend."""
    days = set()
    for rows in ledger_rows:
        run = []
        for r in sorted((r[0] for r in rows or [] if r and iso(r[0])), reverse=True):
            if run and (date.fromisoformat(run[-1]) - date.fromisoformat(r)).days > 5:
                break
            run.append(r)
        if len(run) >= 60:
            days.update(run)
    return sorted(days)
