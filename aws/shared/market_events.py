"""market_events - one dated list of market tops, crashes and funding scares for every engine that compares itself with them.

Nobody picks the cases: every date but the two in KNOWN comes from a rule.
  top      a record close of the S&P 500 followed by a fall of 10% or more before the next record (the newest may still be open)
  shock    the first day the S&P 500 closes 10% or more under its best close of the last ten sessions, with no such day in the
           quarter before: the fast falls people call black swans
  money    the Chicago Fed's National Financial Conditions Index, weekly since 1971. Zero is its own average: below zero money is
           easier to get than usual (ample liquidity), above zero scarcer. At a top it is the mean of the four weeks before; in a
           shock "money dried up" when it stood above zero in any of the eight weeks from its start. The index is re-estimated
           every week, so this is judged with hindsight and a page that shows it should say so.
  known    two funding scares that meet neither rule; show them, keep them out of averages and tests

Groups: top_ample, top_tight, shock_tight, shock_easy, known.

USE THE DATES, DON'T WORK THEM OUT AGAIN: justhodl-auction-desk writes them each weekday to data/market-events.json
({"rules", "events": [{d, kind, group, name, money, fall, low, back, first}]}). events(px, nfci, since) builds the same list from
daily S&P 500 closes [(day, close)] and the money index [(day, value)]."""
import bisect
import math
from datetime import date, timedelta

TOP_NAMES = {"1980-11": "Before the Volcker recession", "1983-10": "1983 top", "1987-08": "Before Black Monday", "1989-10": "October 1989 top", "1990-07": "Before the Gulf War", "1997-10": "Asian crisis", "1998-07": "Before Russia and LTCM", "1999-07": "Summer 1999",
             "2000-03": "Dot-com top", "2007-10": "Before the 2008 crisis", "2015-05": "Before the China scare", "2018-01": "Before the volatility blow-up", "2018-09": "Before the 2018 rate scare", "2020-02": "Before Covid",
             "2022-01": "Before the 2022 bear market", "2025-02": "Before the tariff shock"}
SHOCK_NAMES = {"1987-10": "Black Monday", "1998-08": "Russia and LTCM", "2000-04": "Dot-com crash", "2001-03": "2001 recession", "2001-09": "September 11", "2002-07": "2002 bear market low", "2008-09": "Lehman, 2008 crisis",
               "2009-02": "2009 low", "2010-05": "Flash crash and Greece", "2011-08": "US downgrade", "2015-08": "China scare", "2018-02": "Volatility blow-up", "2018-12": "December 2018", "2020-02": "Covid", "2022-06": "Inflation shock", "2025-04": "Tariff shock"}
KNOWN = (("2019-09-17", "Repo market seizes"), ("2023-03-10", "Silicon Valley Bank fails"))
MON = ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")

RULES = {"top": "A record close of the S&P 500 followed by a fall of 10% or more before the next record.",
         "shock": "The first day the S&P 500 closes 10% or more below its best close of the last ten trading days, with none in the quarter before.",
         "money": "The Chicago Fed's National Financial Conditions Index: below zero before a top is ample liquidity; above zero within eight weeks of a crash means money dried up. Re-estimated every week, so this is hindsight.",
         "known": "Well-known funding scares that meet neither rule: shown, never averaged."}


def r(x, n=2):
    return None if x is None or not math.isfinite(x) else round(x, n) + 0.0


def mean(v):
    return sum(v) / len(v) if v else None


def add(day, n):
    return (date.fromisoformat(day) + timedelta(days=n)).isoformat()


def tops(px, fall=0.10):
    out, hi, hd, low, ld = [], 0.0, None, None, None
    for d, c in px:
        if c >= hi:
            if hd and low is not None and low / hi - 1 <= -fall:
                out.append({"d": hd, "fall": r(100 * (low / hi - 1), 1), "low": ld, "back": d})
            hi, hd, low, ld = c, d, None, None
        elif low is None or c < low:
            low, ld = c, d
    if hd and low is not None and low / hi - 1 <= -fall:
        out.append({"d": hd, "fall": r(100 * (low / hi - 1), 1), "low": ld, "back": None})
    return out


def shocks(px, fall=0.10, look=10, quiet=63):
    out, last = [], None
    for i in range(look, len(px)):
        f = px[i][1] / max(c for _, c in px[i - look:i + 1]) - 1
        if f <= -fall:
            if last is None or i - last > quiet:
                j = min(len(px), i + 125)
                out.append({"d": px[i][0], "first": r(100 * f, 1), "fall": r(100 * (min(c for _, c in px[i:j]) / max(c for _, c in px[i - look:i + 1]) - 1), 1)})
            last = i
    return out


class Money:
    def __init__(self, nfci):
        self.d, self.v = [a for a, _ in nfci], [b for _, b in nfci]

    def before(self, day, weeks=4):
        i = bisect.bisect_right(self.d, day)
        return r(mean(self.v[max(0, i - weeks):i]), 2)

    def worst(self, day, days=56):
        i, j = bisect.bisect_left(self.d, day), bisect.bisect_right(self.d, add(day, days))
        return r(max(self.v[max(0, i - 1):j]), 2) if j > max(0, i - 1) else None


def month_name(d):
    return "%s %s" % (MON[int(d[5:7]) - 1], d[:4])


def events(px, nfci, since):
    m = Money(nfci)
    T, S = [], []
    for t in tops(px):
        if t["d"] >= since:
            n = m.before(t["d"])
            T.append(dict(t, kind="top", name=TOP_NAMES.get(t["d"][:7], "%s top" % month_name(t["d"])), money=n, group="top_ample" if n is not None and n < 0 else "top_tight"))
    for t in shocks(px):
        if t["d"] >= since:
            n = m.worst(t["d"])
            S.append(dict(t, kind="shock", name=SHOCK_NAMES.get(t["d"][:7], "%s fall" % month_name(t["d"])), money=n, group="shock_tight" if n is not None and n > 0 else "shock_easy"))
    K = [{"d": d, "kind": "known", "name": n, "money": m.worst(d), "group": "known"} for d, n in KNOWN]
    return T, S, K


def document(evs, as_of):
    """the shared list as every page reads it"""
    keep = ("d", "kind", "group", "name", "money", "fall", "first", "low", "back")
    return {"contract": "market-events.v1", "engine": "justhodl-auction-desk", "as_of": as_of, "rules": RULES,
            "events": sorted(({k: e[k] for k in keep if k in e} for e in evs), key=lambda e: (e["d"], e["kind"]))}
