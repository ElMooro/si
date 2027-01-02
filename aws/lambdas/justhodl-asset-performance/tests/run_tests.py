"""Tests for justhodl-asset-performance's pure logic (ap_build, ap_universe). Run: python3 tests/run_tests.py"""
from datetime import date, timedelta
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))

import ap_build as B  # noqa: E402
import ap_universe as U  # noqa: E402


def days(start, end, weekdays_only=True, f=None):
    d, e, out, i = date.fromisoformat(start), date.fromisoformat(end), [], 0
    while d <= e:
        if not weekdays_only or d.weekday() < 5:
            out.append((d.isoformat(), float(f(i, d) if f else 100 + i)))
            i += 1
        d += timedelta(days=1)
    return out


def test_rebased_spots_a_split_in_the_overlap():
    old = [("2026-12-01", 100.0), ("2026-12-02", 101.0), ("2026-12-03", 102.0)]
    assert not B.rebased(old, [("2026-12-02", 101.2), ("2026-12-03", 102.0), ("2026-12-04", 103.0)])
    assert B.rebased(old, [("2026-12-02", 25.25), ("2026-12-03", 25.5), ("2026-12-04", 25.7)])     # 4-for-1 split
    assert not B.rebased(old, [("2026-12-04", 25.7)])                                               # no overlap


def test_clean():
    assert B.clean([("2020-01-03", 2), ("2020-01-02", 1), ("x", 3), ("2020-01-06", 0), ("2020-01-07", None), ("2020-01-08", float("inf"))]) == [
        ("2020-01-02", 1.0), ("2020-01-03", 2.0)]


def test_shift_months_clamps_month_end():
    assert B.shift_months(date(2026, 3, 31), 1) == date(2026, 2, 28)
    assert B.shift_months(date(2024, 3, 31), 1) == date(2024, 2, 29)
    assert B.shift_months(date(2026, 1, 15), 12) == date(2025, 1, 15)
    assert B.shift_months(date(2026, 2, 10), 6) == date(2025, 8, 10)


def test_windows_use_same_calendar_day():
    # price = 100 on every day before 2026-06-15, then 110: the week, month... all read +10%
    rows = days("2025-01-01", "2026-12-15", f=lambda i, d: 110 if d >= date(2026, 12, 15) else 100)
    r = B.returns(rows)
    assert r["at"] == "2026-12-15"
    assert r["r"]["d"] == 10.0 and r["r"]["w"] == 10.0 and r["r"]["y"] == 10.0 and r["r"]["ytd"] == 10.0
    # a known path: anchor for the month is 2026-11-15 (a Sunday) -> the Friday close 2026-11-13
    rows = days("2025-01-01", "2026-12-15")
    val = dict(rows)
    r = B.returns(rows)
    assert r["r"]["m"] == round((val["2026-12-15"] / val["2026-11-13"] - 1) * 100, 2)
    assert r["r"]["h"] == round((val["2026-12-15"] / val["2026-06-15"] - 1) * 100, 2)
    assert r["r"]["ytd"] == round((val["2026-12-15"] / val["2025-12-31"] - 1) * 100, 2)
    assert r["hi52"] == 0.0 and r["lo52"] > 0


def test_short_history_leaves_long_windows_empty():
    rows = days("2026-10-01", "2026-12-15")
    r = B.returns(rows)
    assert r["r"]["m"] is not None and r["r"]["y"] is None and r["r"]["h"] is None
    assert B.returns(rows[:1]) is None


def test_crypto_read_on_its_own_sunday_close():
    rows = days("2025-01-01", "2026-12-13", weekdays_only=False)   # 2026-12-13 is a Sunday
    r = B.returns(rows)
    assert r["at"] == "2026-12-13"
    val = dict(rows)
    assert r["r"]["w"] == round((val["2026-12-13"] / val["2026-12-06"] - 1) * 100, 2)


def test_month_ends_carry_and_last_close():
    rows = [("1995-11-30", 1.0), ("1995-12-29", 2.0), ("1996-02-15", 3.0), ("1996-02-28", 4.0), ("1996-04-01", 5.0)]
    start, c = B.month_ends(rows)
    assert start == "1995-12" and c == [2.0, 2.0, 4.0, 4.0, 5.0]   # Jan carried, Mar carried


def test_invert_currency():
    assert B.invert([("2026-01-02", 100.0)]) == [("2026-01-02", 0.01)]


def test_build_sp500_first_leaders_and_stale():
    rows = {"^GSPC": days("2025-01-01", "2026-12-15", f=lambda i, d: 100 + i * 0.1),
            "AAA": days("2025-01-01", "2026-12-15", f=lambda i, d: 100 + i),
            "BBB": days("2025-01-01", "2026-12-15", f=lambda i, d: 1000 - i),
            "OLD": days("2025-01-01", "2026-11-01", f=lambda i, d: 100 + 5 * i)}
    groups = [{"id": "key", "name": "Key", "rows": [("^GSPC", "S&P 500", "index"), ("AAA", "A", "fund")]},
              {"id": "x", "name": "X", "rows": [("BBB", "B", "stock"), ("AAA", "A again", "fund"), ("OLD", "Old", "stock"), ("ZZZ", "none", "stock")]}]
    sessions = [d for d, _ in rows["^GSPC"][-21:]]
    assets, gdocs, leaders, hist = B.build(groups, rows, {"BBB": {"cap": 5e11}}, "2026-12-15", sessions)
    assert assets[0]["s"] == "^GSPC" and [a["s"] for a in assets] == ["^GSPC", "AAA", "BBB", "OLD"]
    assert gdocs[1]["syms"] == ["BBB", "AAA", "OLD"] and "^GSPC" not in gdocs[0]["syms"]
    old = next(a for a in assets if a["s"] == "OLD")
    assert old.get("stale") is True
    assert leaders["y"]["best"][0]["s"] == "AAA" and leaders["y"]["worst"][0]["s"] == "BBB"
    assert all(x["s"] != "OLD" and x["s"] != "^GSPC" for k in leaders for x in leaders[k]["best"] + leaders[k]["worst"])
    assert next(a for a in assets if a["s"] == "BBB")["cap"] == 5e11
    assert len(assets[0]["rc"]) == 21 and assets[0]["rc"][-1] == assets[0]["last"]
    assert [h["s"] for h in hist] == ["^GSPC", "AAA", "BBB", "OLD"]


def test_universe_sp500_first_and_windows():
    assert U.GROUPS[0]["id"] == "key" and U.GROUPS[0]["rows"][0][0] == "^GSPC"
    assert [k for k, _ in U.WINDOWS] == B.WIN_KEYS
    ids = [g["id"] for g in U.GROUPS]
    assert len(ids) == len(set(ids))
    for g in U.GROUPS:
        syms = [s for s, _, _ in g["rows"]]
        assert len(syms) == len(set(syms)), g["id"]
    key = {s for s, _, _ in U.GROUPS[0]["rows"]}
    assert {"GCUSD", "BTCUSD", "ETHUSD", "^GSPC"} <= key
    assert len(U.FALLBACK_STOCKS) >= U.N_STOCKS and len(U.FALLBACK_ETFS) >= U.N_ETFS


def main():
    fns = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for fn in fns:
        fn()
    print("%d tests passed" % len(fns))


if __name__ == "__main__":
    main()
