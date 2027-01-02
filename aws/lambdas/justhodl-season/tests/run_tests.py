#!/usr/bin/env python3
"""justhodl-season: the arithmetic on made-up prices with known answers."""
import math
import pathlib
import sys
from datetime import date, timedelta

HERE = pathlib.Path(__file__).resolve().parent
sys.path[:0] = [str(HERE.parent / "source"), str(HERE.parents[2] / "shared")]
import sn_build as B  # noqa: E402
import sn_core as C  # noqa: E402


def tape(first, last, monthly, start=100.0):
    """weekday closes whose month m of year y moves by monthly(y, m) percent, spread evenly"""
    d, out, v = date.fromisoformat(first), [], start
    while d.isoformat() <= last:
        days = [x for x in (date(d.year, d.month, 1) + timedelta(i) for i in range(31)) if x.month == d.month and x.weekday() < 5]
        g = (1 + monthly(d.year, d.month) / 100) ** (1 / len(days))
        for x in days:
            v *= g
            if first <= x.isoformat() <= last:
                out.append((x.isoformat(), v))
        d = date(d.year + (d.month == 12), d.month % 12 + 1, 1)
    return out


def test_month_returns_need_the_month_before():
    r = C.month_returns([("2020-01-31", 100), ("2020-02-28", 110), ("2020-04-30", 121)])
    assert {C.label(k): round(v, 6) for k, v in r.items()} == {"2020-02": 10.0}
    assert C.month_returns([("2020-01-31", 1), ("2020-02-28", 9)]) == {}, "a nine-fold month is a bad print"


def test_a_season_that_repeats_is_found_and_one_carried_by_half_is_not():
    wob = lambda y, m: ((y * 7 + m * 13) % 11 - 5) * 0.6  # noqa: E731
    r = C.month_returns(tape("1995-12-01", "2025-12-31", lambda y, m: wob(y, m) + (6 if m == 1 else 0) - (6 if m == 9 else 0) + (9 if m == 4 and y < 2006 else 0)))
    sp = C.month_returns(tape("1995-12-01", "2025-12-31", lambda y, m: 0.8))
    c = C.cells(r, sp, B.RULE)
    at = {k: i for i, k in enumerate(C.CELL)}
    assert c[0][at["verdict"]] == "held_up" and c[8][at["verdict"]] == "held_down" and c[3][at["verdict"]] != "held_up", [x[at["verdict"]] for x in c]
    assert c[0][at["n"]] == 30 and 5 < c[0][at["med"]] < 7 and c[0][at["up"]] == 30
    assert abs(c[0][at["vs_sp"]] - (c[0][at["avg"]] - 0.8)) < 0.02
    assert c[8][at["loss"]] < -2 and c[8][at["worst"]] == min(r[k] for k in r if k % 12 == 8).__round__(2)
    short = C.cells({k: v for k, v in r.items() if k >= 2020 * 12}, sp, B.RULE)
    assert all(x[at["verdict"]] == "short" for x in short)


def test_the_average_year_and_this_year_add_up():
    rows = tape("2010-01-01", "2025-12-31", lambda y, m: 1.0)
    b = B.bank_row(rows, 1988 * 12, 2025 * 12 + 11)
    assert b["years"] == 15 and abs(b["path"][-1] - 100 * (1.01 ** 12 - 1)) < 0.6, (b["years"], b["path"][-1])
    assert len(b["r"]) == 16 * 12 - 1 and C.label(b["k0"]) == "2010-02"
    live = B.running([x for x in tape("2025-12-01", "2026-03-13", lambda y, m: 2.0)], 2026 * 12 + 2)
    assert 0 < live["now"] < 2 and len(live["year"]) == 11 and live["day"] == "2026-03-13", live


def test_an_old_owner_of_the_ticker_is_left_out():
    rows = [("2001-01-31", 5.0), ("2001-02-28", 6.0), ("2010-01-29", 50.0), ("2010-02-26", 55.0)]
    assert B.unbroken(rows) == rows[2:]


def test_payouts_counted_twice_are_worked_out_again():
    sys.path.insert(0, str(HERE.parents[3] / "scripts" / "season"))
    import mend as M
    px = [("2020-01-31", 100.0), ("2020-02-14", 100.0), ("2020-02-28", 100.0), ("2020-03-31", 110.0), ("2020-04-30", 110.0)]
    lists = [{"date": "2020-02-14", "dividend": 4.0, "adjDividend": 4.0}, {"date": "2020-04-04", "dividend": 1.1, "adjDividend": 1.1}]      # two for one on March 15, the first payout left as paid
    two = M.split_list([{"date": "2020-03-15", "numerator": 2, "denominator": 1}, {"date": "x", "numerator": 0, "denominator": 1}])
    assert two == [("2020-03-15", 2.0)]
    month = lambda way: {C.label(k): round(v, 3) for k, v in C.month_returns(M.line(px, M.payouts(lists, two, way))).items()}  # noqa: E731
    assert month(M.WAYS[0])["2020-02"] == 4.0 and month(M.WAYS[1]) == {"2020-02": 2.0, "2020-03": 10.0, "2020-04": 1.0}
    k = 2020 * 12
    fresh = {"k0": k + 1, "r": [4.0, 10.0, 1.0, 7.0], "path": [1], "path10": None, "years": 0, "from": "2020-01-31"}
    got = B.mended(fresh, {"k0": k + 1, "r": [2.0, 10.0, 1.0], "path": [2], "path10": None, "years": 0, "from": "2020-01-31"})
    assert got["r"] == [2.0, 10.0, 1.0, 7.0] and got["path"] == [2] and B.mended(fresh, None) is fresh


def test_who_is_measured():
    cols = ["t", "name", "kind", "cls", "sector", "industry", "mcap", "adv", "sp"]
    wide = {"cols": cols, "rows": [["AAA", "Aaa Inc", "stock", None, "Tech", "x", 2e9, 1e7, 1], ["BBB", "Bbb", "stock", None, "Tech", "x", 5e8, 1e7, 0], ["TQQQ", "ProShares UltraPro QQQ", "etf", "equity_etf", None, None, None, 1e9, 0],
                                   ["SH", "ProShares Short S&P500", "etf", "equity_etf", None, None, None, 1e8, 0], ["JPST", "JPMorgan Ultra-Short Income ETF", "etf", "bond", None, None, None, 1e8, 0], ["BIL", "Bills", "etf", "cash", None, None, None, 1e9, 0]]}
    u = B.universe(wide)
    assert "AAA" in u and "JPST" in u and not {"BBB", "TQQQ", "SH", "BIL"} & set(u) and "XLE" in u


def test_a_month_list_is_graded_on_what_came():
    g = B.grade({"up": [["A", 3, 9, 10], ["B", 2, 8, 10]], "down": []}, {"A": 5.0, "B": -1.0, "C": 1.0}, 0.5, [5.0, -1.0, 1.0])
    assert g["up"] == {"n": 2, "avg": 2.0, "rose": 1, "ahead": 1} and g["down"] is None and g["middle"] == 1.0


def test_a_whole_run_from_an_empty_bank():
    """the engine against a made-up provider: fills the bank, publishes, and a second run asks only for this year"""
    import json
    import types
    import lambda_function as L
    from datetime import datetime, timezone
    end = "2026-12-29"
    full = {"^SP500TR": tape("1987-12-01", end, lambda y, m: 0.9), "^GSPC": tape("1927-12-01", end, lambda y, m: 0.5), "AAA": tape("1987-11-16", end, lambda y, m: 5 + (y % 5 - 2) * 0.2 if m == 1 else (y % 3) - 1.0),
            "YNG": tape("2022-03-01", end, lambda y, m: 1.0)}
    asked, store = [], {}
    facts = [["AAA", "Aaa Inc", "stock", None, "Tech", "x", 2e9, 1e7, 1], ["YNG", "Young", "stock", None, "Tech", "x", 2e9, 1e7, 0]]
    store[L.WIDE] = {"cols": ["t", "name", "kind", "cls", "sector", "industry", "mcap", "adv", "sp"], "rows": facts + [["Z%d" % i, "small", "stock", None, None, None, 1.0, 1.0, 0] for i in range(3000)]}

    class Api(L.Fmp):
        def closes(self, t, start, end=None):
            asked.append((t, start))
            return {d: v for d, v in full.get(t, []) if d >= start and (end is None or d <= end)}

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 12, 30, 17, 0, tzinfo=timezone.utc)
    was = L.Fmp, L.get_json, L.put_json, L.s3, L.datetime
    sys.modules["managed_secret"] = types.SimpleNamespace(managed_secret=lambda *a: "x")
    L.Fmp, L.get_json, L.put_json, L.s3, L.datetime = Api, lambda c, k: store.get(k), lambda c, k, o, max_age=0: store.__setitem__(k, json.loads(json.dumps(o, allow_nan=False))) or 1, lambda: None, Clock
    try:
        one = L.run({}, None, lambda *a: None)
        assert one["published"] and one["names"] == 1, one
        first = len(asked)
        assert ("YNG", "2020-01-01") in asked and ("YNG", "2004-01-01") not in asked, "a young name's older windows are not asked"
        d = store["data/season.json"]
        assert d["running"] == {"month": 12, "label": "2026-12", "sessions_left": 2} and d["focus"] == 1 and d["as_of"] == "2026-12-29"
        jan = store["data/season/m/1.json"]
        row = dict(zip(jan["cols"], jan["rows"][0]))
        assert row["t"] == "AAA" and row["n"] == 39 and row["up"] == 39 and abs(row["med"] - 5) < 0.3 and row["now"] is None and row["verdict"] == "held_up", row
        dec = store["data/season/m/12.json"]
        assert dict(zip(dec["cols"], dec["rows"][0]))["now"] is not None
        assert store["data/season/live.json"]["entries"]["2027-01"]["up"][0][0] == "AAA"
        assert store["data/season/n/sp.json"]["t"][B.SP]["long"]["grid"][-1][0] == 1928
        two = L.run({}, None, lambda *a: None)
        assert two["published"] and len(asked) - first == 2, "a quiet day asks for this year's closes only"
    finally:
        L.Fmp, L.get_json, L.put_json, L.s3, L.datetime = was


if __name__ == "__main__":
    n = 0
    for k, f in sorted(globals().items()):
        if k.startswith("test_"):
            f()
            n += 1
    print("ok %d tests" % n)
