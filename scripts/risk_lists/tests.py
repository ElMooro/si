"""Tests of the list job. Made-up closes only; no network, no bucket."""
import json
import math
import random
import sys
from datetime import date, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import run as R  # noqa: E402
import rules  # noqa: E402
import grid as G  # noqa: E402
import judge as J  # noqa: E402
import numpy as np  # noqa: E402


def test_lists_are_chosen_by_their_full_name():
    for name, k in (("Risk ON / Risk OFF", 2), ("RISK OFF: YEN OR DOLLAR STRENGTHENING", 2), ("High Yield : Show Risk Appetite : Risk On /Risk Off", 2), ("SHOWS IF INVESTORS ARE RISK ON AND RISK OFF", 2), ("Risk Indicators", 1),
                    ("3 yr bonds show Risk Appetite", 1), ("Credit Risk", 0), ("YEN : Critical to Risk assets", 0), ("", 0), (None, 0)):
        assert rules.about(name) == k, name


def test_a_row_points_the_way_of_what_it_is():
    for s, want in (("AMEX:VPL", ("px", "above")), ("TVC:VIX", ("spread", "below")), ("1/TVC:VIX", ("spread", "above")), ("TVC:US02Y", ("rate", "above")), ("FX:NZDCHF", ("px", "above")), ("FX_IDC:HKDAUD", ("px", "below")), ("TVC:JP02Y-TVC:US02Y", ("rate", "below")),
                    ("TVC:US10Y-TVC:US02Y", ("zero", "above")), ("FRED:BAMLH0A0HYM2", ("spread", "below")), ("FRED:BAMLHYH0A3CMTRIV", ("px", "above")), ("TVC:GOLD", ("px", "below")), ("CAPITALCOM:COPPER/TVC:GOLD", ("ratio", "above")), ("ECONOMICS:HKUR", ("spread", "below")),
                    ("FX:5USNOTE-FX:10USNOTE", None)):
        assert rules.kind(s) == want, (s, rules.kind(s))
    assert set(k for k, _ in filter(None, map(rules.kind, ("TVC:VIX", "FX:NZDCHF", "TVC:US02Y")))) <= set(rules.LINE)


def test_a_bond_is_never_read_as_a_bill():
    bill = "Interest Rates: 3-Month or 90-Day Rates and Yields: Interbank Rates: Total for Japan"
    assert R.other("TVC:JP03Y", bill) and not R.other("TVC:JP03MY", bill) and not R.other("ECONOMICS:JPINBR", bill) and not R.other("TVC:JP03Y", "Japan 3-year government bond yield")


def world():
    rnd, d, out, p = random.Random(4), date(1990, 1, 2), [], 300.0
    while d <= date(2026, 12, 30):
        if d.weekday() < 5:
            s = d.isoformat()
            fall = "1998-07-17" <= s <= "1998-10-08" and -.004 or "2007-10-09" <= s <= "2009-03-09" and -.0022 or "2020-02-19" <= s <= "2020-03-23" and -.018 or .0006
            p *= math.exp(fall + rnd.gauss(0, .003))
            out.append((s, p))
        d += timedelta(days=1)
    return out


SPX = world()
DAYS, CLOSE = [a for a, _ in SPX], [b for _, b in SPX]


def hist(f, start="1990"):
    return [(G.dn(a), f(a, b)) for a, b in SPX if a >= start]


def doc():
    up, late = hist(lambda a, b: b * .1), hist(lambda a, b: b * .2, "2003")
    return {"tv": "2026-12-26T14:36:00+00:00", "lists": R.chosen({"lists": [{"id": 7, "name": "Risk ON /  Risk OFF", "symbols": ["###A", "NYSE:AAA", "NYSE:BBB", "TVC:VIX", "NYSE:AAA", "XX:GONE"]}, {"id": 8, "name": "Oil", "symbols": ["NYSE:CCC"]}, {"id": 9, "name": "Risk Indicators", "symbols": ["NYSE:CCC", "NYSE:AAA"]}]}),
            "hist": {"d": DAYS, "spx": CLOSE}, "us": {"NYSE:AAA": "AAA", "NYSE:BBB": "BBB", "NYSE:CCC": "CCC"}, "notes": {}, "series": {}, "facts": {}, "rows": {}, "fred": {}, "bis": {},
            "yahoo": {"AAA": up, "BBB": late, "CCC": hist(lambda a, b: 1e4 / b)}, "bank": {"^VIX": hist(lambda a, b: 2e3 / b)}}


def test_the_document_tells_what_held_and_what_starts_too_late():
    d = R.score(doc(), {"NYSE:AAA": ["Alpha"]})
    json.dumps(d, allow_nan=False)
    assert [x["id"] for x in d["lists"]] == ["7", "9"] and d["lists"][0]["n"] == "Risk ON / Risk OFF" and d["lists"][0]["of"] == 4
    r = {x["s"]: x for x in d["rows"]}
    assert r["NYSE:AAA"]["c"] == "yyy" and r["NYSE:AAA"]["n"] == "Alpha" and r["NYSE:AAA"]["l"] == [0, 1] and r["NYSE:BBB"]["c"] == "lyy" and r["NYSE:CCC"]["c"] == "nnn" and r["XX:GONE"]["no"] == "history"
    assert d["onoff"]["held"] == 1 + (r["TVC:VIX"]["c"] == "yyy") and d["onoff"]["late98"] == 1 and d["onoff"]["none"] == 1 and d["about"] == {**d["about"], "of": 1, "held": 0}
    assert d["rows"][-1]["s"] == "XX:GONE" and not any(k in json.dumps(d["rows"]) for k in ('"v"', "close"))


def test_a_number_counts_from_the_day_it_is_out():
    t = J.Table(DAYS, CLOSE)
    x = hist(lambda a, b: b)
    a, b = t.on(x), t.on(x, 1)
    assert a[500] == CLOSE[500] and b[500] == CLOSE[499] and np.isnan(b[0])
    monthly = [(G.dn(s), float(i)) for i, s in enumerate(d for d in DAYS if d[8:] == "01")]
    m = t.on(monthly)
    k = next(i for i, d in enumerate(DAYS) if d >= "2001-06-20")
    assert G.iso(monthly[int(m[k])][0]) < "2001-05-01"                  # a monthly figure is not known in its own month
    assert J.vote(np.array([1.0] * 300), ("zero", "above"))[-1] == 1 and J.vote(np.array([1.0] * 300), ("px", "above"))[-1] == 0


if __name__ == "__main__":
    n = 0
    for k, f in list(globals().items()):
        if k.startswith("test_"):
            f()
            n += 1
    print("%d tests passed" % n)
