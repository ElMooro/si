"""Tests of the pure parts of justhodl-ways-in (wi_things, wi_build, wi_scan, wi_xray). Run: python3 run_tests.py"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import wi_build as B  # noqa: E402
import wi_right as R  # noqa: E402
import wi_scan as S  # noqa: E402
import wi_things as W  # noqa: E402
import wi_xray as X  # noqa: E402

N = [0]


def fund(t, share, **k):
    return dict(dict(t=t, n=t + " fund", k="ETF", mult=1.0, opt=False, etn=False, k1=False, share=share, src=["lines", "2026-12-29"], corr=0.99, fee=0.2, aum=5e8, dv=2e7, yld=4.0, fit=True, disc=None), **k)


def rated(rows):
    for r in rows:
        r["cost"] = B.yearly_cost(r)
    return rows


def test_the_list_of_things_is_sound():
    ids = [t["id"] for t in W.THINGS]
    assert len(ids) == len(set(ids)) >= 200 and set(W.SCAN) <= set(ids) and W.THINGS[0]["id"] and W.BY_ID["ccc"]["bm"] == "XCCC"
    assert "CCC" in W.BY_ID["ccc"]["aliases"] and all(t["name"] and t["keys"] for t in W.THINGS)
    names = [t["name"].lower() for t in W.THINGS]
    assert len(names) == len(set(names))


def test_geared_and_inverse_funds_are_told_apart_from_short_term_bonds():
    assert B.gear("ProShares UltraPro QQQ", True) == 3 and B.gear("ProShares Short High Yield", True) == -1
    assert B.gear("Vanguard Short-Term Corporate Bond ETF", False) == 1 and B.gear("GraniteShares 2x Short NVDA Daily ETF", True) == -2
    assert B.gear("SPDR Gold Shares", False) == 1


def test_ccc_picks_the_pure_fund_not_the_big_one():
    rows = rated([fund("XCCC", 97.0, fee=0.4, aum=1.6e8, dv=9e6), fund("USHY", 7.0, fee=0.08, aum=2.8e10, dv=5e8), fund("YLD", 15.2, fee=0.39)])
    best, how = B.pick(rows, W.BY_ID["ccc"])
    assert best["t"] == "XCCC"
    why, risk = B.reasons(best, rows, W.BY_ID["ccc"], how)
    assert why[0].startswith("97% of it is CCC-rated junk bonds. The next closest ETF holds 15%") and "$4 a year on every $1,000" in why[1] and risk


def test_the_cheapest_plain_fund_wins_and_geared_option_and_dated_ones_never_do():
    rows = rated([fund("AAA", 99.0, fee=0.35), fund("BBB", 98.0, fee=0.05), fund("LEV", 99.0, fee=0.01, mult=2.0), fund("OPT", 99.0, fee=0.01, opt=True), fund("END", 99.0, fee=0.01, term=True), fund("OFF", 99.0, fee=0.01, corr=0.2)])
    best, _ = B.pick(rows, W.BY_ID["hy"])
    assert best["t"] == "BBB"


def test_no_pick_when_nothing_holds_a_quarter_of_it():
    best, how = B.pick(rated([fund("AAA", 6.0), fund("BBB", 5.0)]), W.BY_ID["ccc"])
    assert best is None and how["top_share"] == 6.0


def test_second_choices_say_when_the_income_came_with_a_loss():
    best = fund("AAA", 98.0, yld=2.0)
    rows = [best, fund("INC", 90.0, yld=9.0, opt=True, r1=-6.0), fund("ODD", 95.0, yld=60.0, yld_odd=True), fund("SHR", None, mult=-1.0), fund("DSC", 80.0, k="CEF", disc=-12.0, yld=2.5)]
    a = {x[0]: x for x in B.alts(rows, best)}
    assert a["income"][1] == "INC" and "lost 6%" in a["income"][2] and a["falls"][1] == "SHR" and a["discount"][1] == "DSC"


def test_a_fund_is_compared_with_itself_as_a_hundred():
    a, b = {"X": 60.0, "Y": 40.0}, {"X": 30.0, "Z": 70.0}
    assert B.overlap(a, a) == 100.0 and B.overlap(a, b) == B.overlap(b, a) == 30.0


def test_thin_trading_costs_more_than_a_low_fee_saves():
    assert B.trade_cost(1e9) < 0.03 < B.trade_cost(1e6) <= 1.5 and B.trade_cost(None) == 1.5
    assert B.yearly_cost({"fee": 0.10, "dv": 5e4, "aum": 3e7}) > B.yearly_cost({"fee": 0.40, "dv": 5e7, "aum": 1e9})


def months(a, n):
    y, m = int(a[:4]), int(a[5:7])
    return ["%04d-%02d" % (y + (m - 1 + i) // 12, (m - 1 + i) % 12 + 1) for i in range(n)]


def test_a_real_fund_takes_over_from_its_stand_in_but_never_from_an_index_that_is_better():
    old = {m: 100.0 + i for i, m in enumerate(months("1996-01", 60))}
    new = {m: 10.0 * 1.01 ** i for i, m in enumerate(months("1999-01", 30))}
    ms, st = B.splice([old, new])
    d = dict(ms)
    assert st == ["1996-01", "1999-01"] and abs(d["2001-06"] / d["1999-01"] - 1.01 ** 29) < 1e-9 and d["1998-12"] == 135.0
    ms, st = B.splice([old, new], keep=[0])
    assert dict(ms)["2000-12"] == 159.0 and st[1] == "2000-12"
    assert B.filled([("1990-01", 1), ("1990-02", 1), ("1995-01", 2), ("1995-02", 2)])[0][0] == "1995-01"


def scan_series():
    ms = months("1995-01", 372)
    out, lv = {}, dict({"sp500": 1.0, "bills": 1.0}, **{"m%02d" % i: 1.0 for i in range(24)})
    for k in lv:
        out[k] = []
    for i, m in enumerate(ms):
        for j, k in enumerate(lv):
            step = 0.002 if k == "bills" else 0.007 + 0.03 * (((i * (j + 3) * 7919) % 101) / 101.0 - 0.5)
            lv[k] *= 1 + step
            out[k].append((m, lv[k]))
    return out


def test_the_scan_uses_only_what_was_known_at_the_time():
    s = scan_series()
    ids = [k for k in s if k != "bills"]
    a = S.record(s, ids + ["bills"], start="1996-01")
    cut = {k: [(m, v if m <= "2010-12" else v * (1 + 3 * (sum(map(ord, k + m)) % 5))) for m, v in x] for k, x in s.items()}      # another future
    b = S.record(cut, ids + ["bills"], start="1996-01")
    early = lambda r: [(x["id"], x["early"]) for x in r["rules"]]                                              # noqa: E731
    assert early(a) == early(b) and a["chosen"]["rule"] == b["chosen"]["rule"] and len(a["rules"]) == 8


def test_todays_board_and_lists():
    s = scan_series()
    rows, end = S.board(s, list(s), "steadyup", {"sp500": {"n": "S&P 500"}})
    assert end == "2025-12" and len(rows) == len(s) and [r["rank"] for r in rows if r["rank"]] == sorted(r["rank"] for r in rows if r["rank"])
    ls = S.shortlists(rows)
    assert [x["id"] for x in ls] == ["steadyup", "turning", "dip"] and all(len(x["ids"]) <= 5 for x in ls)


def test_a_fund_that_borrows_is_counted_against_all_it_owns():
    x = X.of_all_it_owns({"np:corp": 110.0, "np:loan": 30.0, "np:cash": 5.0, "np:dmbond": 20.0, "r:CCC": 19.6})
    assert abs(x["r:CCC"] - 14.0) < 1e-9 and abs(x["np:corp"] + x["np:loan"] - 100) < 1e-9
    assert X.of_all_it_owns({"np:stock": 99.0, "np:cash": 9.0}) == {"np:stock": 99.0, "np:cash": 9.0}


def test_a_class_with_no_fee_is_not_one_he_can_buy():
    cost = {"C1": (0.0,), "C2": (0.70,), "C3": (0.45,)}
    c = X.retail_class([("C1", "Z Class", "AAAZX"), ("C2", "Investor Class", "AAAAX"), ("C3", "Institutional Class", "AAAIX")], cost)
    assert c[2] == "AAAAX"
    assert X.namekey("Anthropic, Inc.") == X.namekey("ANTHROPIC INC")


def test_payouts_counted_twice_are_worked_out_again():
    """a fund split 2 for 1 in December 2025 whose earlier payouts were left in old shares, as with XLU"""
    import datetime as dt
    day, px, pay = dt.date(2020, 1, 1), [], []
    while day < dt.date(2026, 6, 1):
        px.append((day.isoformat(), 50.0))
        if day.day == 15 and day.month % 3 == 0:
            pay.append({"date": day.isoformat(), "dividend": 1.0 if day.isoformat() < "2025-12-05" else 0.5, "adjDividend": 1.0 if day.isoformat() < "2025-12-05" else 0.5})
        day += dt.timedelta(1)
    splits = [{"date": "2025-12-05", "numerator": 2, "denominator": 1}]
    good = R.line(px, {x["date"]: .5 for x in pay})
    bad = R.line(px, {x["date"]: x["adjDividend"] for x in pay})
    truth = R.months(good)
    assert abs(good[-1][1] - 50) < 1e-9 and R.wrong(R.months(bad), truth) and not R.wrong(truth, truth)
    r, way = R.right(bad, truth, lambda: px, lambda: pay, lambda: splits)
    assert way == "payout by its splits" and max(abs(a[1] - b[1]) for a, b in zip(r, good)) < 1e-9
    assert R.right(good, truth, None, None, None) == (good, None)            # nothing is asked when it agrees
    assert R.right(bad, truth, lambda: px, lambda: [], lambda: [])[1] == "none agrees"
    j = R.judge({"2026-01": ["2026-01-30", 100.0, 1], "2026-02": ["2026-02-27", 103.0, 1], "2026-04": ["2026-04-30", 110.0, 1]})
    assert list(j) == ["2026-02"] and abs(j["2026-02"] - 3) < 1e-9


for name, fn in list(globals().items()):
    if name.startswith("test_"):
        fn()
        N[0] += 1
print("%d tests passed" % N[0])
