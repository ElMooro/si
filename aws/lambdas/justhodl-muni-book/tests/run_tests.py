"""tests for mu_build (pure)"""
import os
import sys
from datetime import date

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import mu_build as B  # noqa: E402


def payload(day, items):
    keys = ("issueName", "assetClass", "sectorName", "couponRate", "maturityDate", "yieldToWorst", "yieldToMaturity", "yieldToCall", "marketValue", "unitPrice")
    p = {"asOfDate": {"value": int(day)}}
    for i, k in enumerate(keys):
        p[k] = {"value": [it[i] for it in items]}
    return {"componentsByNameMap": {"holdings": {"containersByNameMap": {"all": {"dataPointsByNameMap": p}}}}}


def t_states():
    cases = {"UNIVERSITY TEX UNIV REVS": "TX", "NORTHWEST TEX INDPT SCH DIST": "TX", "SALT RIVER PROJ AZ": "AZ", "NEW YORK N Y CITY TRANSITIONAL FIN AUTH REV": "NY",
             "PORT AUTH N Y & N J": "NY", "KANSAS CITY MO SPL OBLIG": "MO", "WASHINGTON D C CONVENTION CTR": "DC", "CALIFORNIA ST": "CA",
             "LOS ANGELES CALIF DEPT WTR & PWR": "CA", "MASSACHUSETTS ST SCH BLDG AUTH DED": "MA", "CHICAGO ILL O HARE INTL ARPT": "IL",
             "WASHINGTON ST": "WA", "METROPOLITAN TRANSN AUTH N Y": "NY", "BLACKROCK LIQ": "?"}
    for k, v in cases.items():
        assert B.state_of(k) == v, (k, B.state_of(k), v)


def t_rows_and_curve():
    items = [("BLACKROCK LIQ MUNICASH", "Money Market", "Cash", 4.0, None, 3.2, 3.2, None, 1e9, 1.0)]
    for i in range(40):
        yrs = 1 + (i % 8) * 4
        items.append(("CALIFORNIA ST" if i % 2 else "TEXAS ST", "Fixed Income", "Various Purpose", 5.0, "%d1215" % (2026 + yrs), 2.5 + yrs * 0.05, 2.6 + yrs * 0.05, None, 1e7, 105.0))
    items.append(("OLD BOND", "Fixed Income", "X", 5.0, "20100101", None, None, None, 1e7, 100.0))
    items.append(("NO WORST", "Fixed Income", "X", 5.0, "20361215", None, 3.9, 3.7, 1e7, 100.0))
    day, rs = B.rows(payload("20261228", items))
    assert day == "2026-12-28" and len(rs) == 41, (day, len(rs))
    assert rs[-1][5] == 3.7 and rs[0][0] == "TX" and rs[1][0] == "CA"
    cv = B.curve(rs)
    assert [c[0] for c in cv] == [1, 3, 5, 7, 10, 15, 20, 30]
    assert cv[0][1] is not None and cv[0][2] >= 5
    r = B.ratios(cv, {1: 4.0, 5: 4.0, 10: 4.2, 30: 4.6})
    assert r[1] is None or r[1] > 0
    st = B.groups(rs, 0, cv)
    assert {s[0] for s in st} == {"CA", "TX", "?"} and abs(sum(s[2] for s in st) - 100) < 0.1
    m = B.month_row(day, rs, {1: 4.0, 5: 4.0, 10: 4.2, 30: 4.6})
    assert m[0] == day and m[1] == 41 and len(m) == 11


def t_tax_and_yoy_and_months():
    assert B.tax_equiv(3.0) == round(3.0 / 0.592, 3)
    h = [["2025-12-31", 1, 3, 3, 3, 3.0, 3, 3, 70, 90, 50], ["2026-12-31", 1, 3, 3, 3, 3.4, 3, 3, 70, 90, 50]]
    assert B.yoy(h, 5)[1] == ["2026-12-31", 3.4, 0.4]
    me = B.month_ends("2007-10", date(2008, 1, 15))
    assert me == [("2007-10", "2007-10-31"), ("2007-11", "2007-11-30"), ("2007-12", "2007-12-31")], me


def t_read_line():
    doc = {"curve": [[10, 3.0, 50, 1e9, 5.07, 4.1]], "ratios": {"10": 72.0}, "history": [["x", 0, 0, 0, 0, 2.5]] + [["y", 0, 0, 0, 0, 2.8]] * 11 + [["z", 0, 0, 0, 0, 3.0]]}
    t = B.read_line(doc)
    assert "3.00%" in t and "72% of the 10-year Treasury" in t and "up 0.50 points on a year" in t, t


if __name__ == "__main__":
    n = 0
    for k, f in sorted(globals().items()):
        if k.startswith("t_") and callable(f):
            f()
            n += 1
    print("ok %d tests" % n)
