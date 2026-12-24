"""offline tests for justhodl-buy-check (pure modules, synthetic data and the repo's real bars fixture, no network)."""
import json
import math
import os
import random
import sys
from datetime import date, timedelta

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, "..", "..", "..", ".."))
sys.path.insert(0, os.path.join(HERE, "..", "..", "..", "shared"))
sys.path.insert(0, os.path.join(HERE, "..", "source"))

import bc_macro as MAC  # noqa: E402
import bc_rules as R  # noqa: E402
import bc_tech as T  # noqa: E402
import bc_test as BT  # noqa: E402
import bc_screen as SC  # noqa: E402
import lambda_function as LF  # noqa: E402

TESTS = []


def test(fn):
    TESTS.append(fn)
    return fn


def daily(start, end, f):
    d, out = date.fromisoformat(start), []
    e = date.fromisoformat(end)
    while d <= e:
        if d.weekday() < 5:
            out.append((d.isoformat(), f(d)))
        d += timedelta(days=1)
    return out


def bars_from(pts, wiggle=0.004, seed=3):
    rnd = random.Random(seed)
    out = []
    for ds, c in pts:
        t = int((date.fromisoformat(ds) - date(1970, 1, 1)).total_seconds())
        h, l = c * (1 + abs(rnd.gauss(0, wiggle))), c * (1 - abs(rnd.gauss(0, wiggle)))
        out.append({"time": t, "open": c, "high": h, "low": l, "close": c, "volume": 1e6})
    return out


def fixture():
    data = json.load(open(os.path.join(ROOT, "tests", "fixtures", "campaign-scan-bars.json")))["bars"]
    return {t: [{"time": r[0] // 1000, "open": r[1], "high": r[2], "low": r[3], "close": r[4], "volume": r[5]} for r in rows] for t, rows in data.items()}


def world(up=True):
    """a market that rises steadily (up) or falls, with calm or stressed inputs to match."""
    g = 0.0003 if up else -0.0004
    base = date(1990, 1, 1)
    spx = bars_from(daily("1990-01-01", "2026-12-18", lambda d: 300 * math.exp(g * (d - base).days + 0.02 * math.sin((d - base).days / 40.0))))
    dxy = bars_from(daily("1990-01-01", "2026-12-18", lambda d: 100 * math.exp((-g) * (d - base).days * 0.5 + 0.01 * math.sin((d - base).days / 30.0))), seed=5)
    lin = lambda a, b: (lambda d: a + b * (d - base).days / 365.0)  # noqa: E731
    fred = {
        "BAMLH0A0HYM2SYTW": daily("1997-01-01", "2026-12-18", lin(9, -0.1 if up else 0.1)), "BAMLH0A0HYM2": daily("1997-01-01", "2026-12-18", lin(5, -0.05 if up else 0.05)),
        "DGS10": daily("1990-01-01", "2026-12-18", lin(30, -0.8) if up else lin(2, 0.15)), "WALCL": daily("2002-12-18", "2026-12-18", lin(7e5, 2e5 if up else -2e5)),
        "WSHOSHO": daily("2002-12-18", "2026-12-18", lin(6e5, 1e5 if up else -1e5)), "WTREGEN": daily("2002-12-18", "2026-12-18", lambda d: 5e4),
        "RRPONTSYD": daily("2002-12-18", "2026-12-18", lambda d: 0.0), "DFF": daily("1990-01-01", "2026-12-18", lambda d: 3.0 if up else 3.6),
        "DFEDTAR": daily("1990-01-01", "2008-12-15", lambda d: 3.0), "DFEDTARU": daily("2008-12-16", "2026-12-18", lambda d: 3.25),
        "SOFR": daily("2018-04-03", "2026-12-18", lambda d: 3.1 if up else 3.6),
        "CPIAUCSL": [((date(y, m, 1)).isoformat(), 100 * (1.02 if up else 1.05) ** (y - 1990 + m / 12.0)) for y in range(1990, 2027) for m in range(1, 13)],
        "INDPRO": [((date(y, m, 1)).isoformat(), 80 * (1.02 if up else 0.99) ** (y - 1990 + m / 12.0)) for y in range(1990, 2027) for m in range(1, 13)],
        "UNRATE": [((date(y, m, 1)).isoformat(), 5.0 * (0.99 if up else 1.12) ** (y - 1990 + m / 12.0)) for y in range(1990, 2027) for m in range(1, 13)],
        "NFCI": daily("1990-01-05", "2026-12-18", lambda d: -0.5 if up else 0.4), "VIXCLS": daily("1990-01-01", "2026-12-18", lambda d: 15 if up else 35),
        "STLFSI4": daily("1994-01-07", "2026-12-18", lambda d: -0.5 if up else 1.5),
    }
    tr = lambda rate: (lambda d: 100 * math.exp(rate * (d - base).days / 365.0))  # noqa: E731
    fred.update({
        "BAMLHYH0A0HYM2TRIV": daily("1990-01-01", "2026-12-18", tr(0.07 if up else -0.15)), "BAMLHYH0A1BBTRIV": daily("1990-01-01", "2026-12-18", tr(0.06 if up else -0.15)),
        "GDPC1": [((date(y, m, 1)).isoformat(), 9000 * (1.025 if up else 0.99) ** (y - 1990 + m / 12.0)) for y in range(1990, 2027) for m in (1, 4, 7, 10)],
        "SAHMREALTIME": [((date(y, m, 1)).isoformat(), 0.1 if up else 0.8) for y in range(1990, 2027) for m in range(1, 13)],
    })
    cli = [((date(y, m, 1)).isoformat(), 100 + (0.5 if up else -0.5) * (y - 1990 + m / 12.0)) for y in range(1990, 2027) for m in range(1, 13)]
    wk = [date(2013, 1, 2) + timedelta(days=7 * i) for i in range(720)]
    fails = [(w.isoformat(), 50.0 if up else 50.0 * math.exp(0.02 * i)) for i, w in enumerate(wk) if w <= date(2026, 12, 18)]
    return {"spx_bars": spx, "dxy_bars": dxy, "fred": fred, "ciss": {}, "auctions": {}, "world": {}, "live": {}, "cli_us": cli, "fails": fails}


@test
def series_reads_only_what_was_published():
    s = MAC.Series([("2020-01-01", 1.0), ("2020-02-01", 2.0)], lag=45)
    assert s.at(date(2020, 2, 10).toordinal()) is None
    assert s.at(date(2020, 2, 16).toordinal()) == 1.0
    assert s.at(date(2020, 3, 18).toordinal()) == 2.0


@test
def rising_world_opens_the_gate_and_falling_world_closes_it():
    up, dn = MAC.Macro(world(True)), MAC.Macro(world(False))
    day = date(2026, 12, 19).toordinal()
    ru, rd = up.all(day), dn.all(day)
    assert ru["spx"]["ok"] is True and rd["spx"]["ok"] is False, (ru["spx"], rd["spx"])
    assert ru["dxy"]["ok"] is True and rd["dxy"]["ok"] is False
    for k in ("credit", "junk", "angel", "rates", "fed", "repo", "fails", "infl", "lei", "cycle", "mfg", "jobs", "crisis"):
        assert ru[k]["ok"] is True, (k, ru[k])
        assert rd[k]["ok"] is False, (k, rd[k])
    assert MAC.gate(ru)["open"] and not MAC.gate(rd)["open"]


@test
def a_rule_with_no_data_is_left_out_not_failed():
    m = MAC.Macro(world(True))
    r = m.all(date(1999, 6, 4).toordinal())
    assert r["fed"]["ok"] is None and "2002" in r["fed"]["why"]
    g = MAC.gate(r)
    assert "fed" not in g["failed"]


@test
def repo_reads_sofr_after_april_2018_and_fed_funds_before():
    m = MAC.Macro(world(True))
    assert m.repo_rule(date(2010, 6, 4).toordinal())["val"]["name"] == "fed funds"
    assert m.repo_rule(date(2022, 6, 3).toordinal())["val"]["name"] == "SOFR"


@test
def trend_reads_the_three_month_bars_then_the_monthly_ones():
    b = bars_from(daily("2015-01-01", "2026-12-18", lambda d: 100 + 30 * math.sin((d - date(2015, 1, 1)).days / 500.0)))
    t = R.big_trend(b)
    assert t["dir"] in ("Ascending", "Descending", "Sideways")
    assert t["tf"] == "3M" or t["q"] == "Sideways"


@test
def asset_rules_on_real_bars_have_every_rule_and_a_verdict():
    fx = fixture()
    for t, b in fx.items():
        rules = R.asset_rules(b, {})
        assert [x["id"] for x in rules] == ["own", "sector", "flows", "base", "resil", "sr3m", "theme", "ath", "tech"], t
        v = R.verdict(rules)
        assert v["of"] == 6 and "sector" in v["unknown_ids"] and "flows" in v["unknown_ids"] and "resil" in v["unknown_ids"]


@test
def holding_up_in_a_dump_then_going_higher_passes():
    fx = fixture()
    spx = fx["QQQ"]
    got = {t: [x for x in R.asset_rules(b, {"spx": spx}) if x["id"] == "resil"][0] for t, b in fx.items()}
    assert got["QQQ"]["ok"] is False and "fell with it" in got["QQQ"]["why"]       # the index against itself never holds up
    assert got["LULU"]["ok"] is False and "held" in got["LULU"]["why"]          # held in November's fall, but not back up since its low
    xom = [x for x in R.asset_rules(fx["XOM"][:-410], {"spx": spx}) if x["id"] == "resil"][0]
    assert xom["ok"] is True and xom["data"]["asset_fall"] >= xom["data"]["spx_fall"] / 2 and xom["data"]["vs_before"] > 0


@test
def the_all_time_high_from_a_longer_history_counts():
    b = fixture()["NVDA"]
    near = [x for x in R.asset_rules(b, {}) if x["id"] == "ath"][0]
    far = [x for x in R.asset_rules(b, {"ath": {"high": b[-1]["close"] * 3, "since": "1999-01-22"}}) if x["id"] == "ath"][0]
    assert far["ok"] is True and far["data"]["from_high"] < -0.6 and "1999-01-22" in far["why"]
    assert near["data"]["high"] <= far["data"]["high"]


@test
def a_double_top_fails_the_technicals():
    rise = [100 + i for i in range(60)]
    top = [160 - abs(30 - i) * 0.9 for i in range(61)]
    dip = [133 + i * 0.6 for i in range(45)]
    pts = rise + top + dip + [160 - i * 0.3 for i in range(25)]
    d0 = date(2024, 1, 1)
    b = bars_from([((d0 + timedelta(days=i)).isoformat(), v) for i, v in enumerate(pts)], wiggle=0.001)
    pats = T.patterns(b, 250, 5, 10, 0.06)
    tech = [x for x in R.asset_rules(b, {}) if x["id"] == "tech"][0]
    if any(p["name"] == "Double top" for p in pats):
        assert tech["ok"] is False


@test
def the_record_needs_both_periods():
    rows = []
    for i in range(1400):
        d = date(1996, 1, 5).toordinal() + 7 * i
        ok = i % 2 == 0
        rows.append((d, ok, 0.03 if ok else 0.01, 0.05, -0.02 if ok else -0.05))
    j = BT.judge(rows)
    assert j["verdict"] == "edge", j
    rows2 = [(d, ok, (0.03 if ok else 0.01) if d <= BT.SPLIT else (0.0 if ok else 0.02), f26, -0.03) for d, ok, _a, f26, _b in rows]
    assert BT.judge(rows2)["verdict"] in ("no edge", "late years only")


@test
def the_switch_is_in_bills_while_the_gate_is_closed():
    days = [date(2000, 1, 7).toordinal() + 7 * i for i in range(600)]
    closes = [100 * (1.002 ** i) for i in range(600)]
    s_all = BT.switch(days, closes, [False] * 600, [5.0] * 600)
    assert abs(s_all["all"]["gate_cagr"] - ((1 + 0.05 / 52) ** 52 - 1)) < 0.003
    assert s_all["all"]["time_in"] == 0


@test
def asset_history_runs_on_real_bars():
    fx = fixture()
    mes = [date(y, m, 1).toordinal() - 1 for y in (2023, 2024, 2025) for m in (1, 4, 7, 10)]
    rec = BT.asset_history(fx, mes, lambda o: True)
    assert rec["universe"] == 6 and rec["readings"] > 20
    assert set(rec) >= {"own", "base", "ath", "tech", "sr3m", "bars_all", "bars_all_gate"}


@test
def lean_score_is_set_on_early_years_only():
    import random
    rnd = random.Random(7)
    ords = [date(1996, 1, 5).toordinal() + 7 * i for i in range(1600)]
    blk = [rnd.choice([0, 1]) for _ in range(len(ords) // 13 + 2)]
    a = [blk[i // 13] for i in range(len(ords))]     # rule a: S&P rises while (and after) it passes
    b = [rnd.choice([0, 1]) for _ in ords]          # rule b: no help
    px, c = [], 100.0
    for i in range(len(ords)):
        px.append(c)
        c *= 1.004 if a[i] else 0.999
    st = {"a": a, "b": b, "c": [None] * len(ords)}
    rec, score = BT.lean_history(st, ords, px, [3.0] * len(ords))
    assert rec["weights"].get("a", 0) > 0.6 and "c" not in rec["weights"], rec["weights"]
    assert rec["threshold"] in BT.LEAN_TH and len(score) == len(ords)
    late = [i for i, d in enumerate(ords) if d > BT.SPLIT]
    st2 = {"a": a, "b": [1 - b[i] if i in set(late) else b[i] for i in range(len(ords))], "c": st["c"]}
    rec2, _ = BT.lean_history(st2, ords, px, [3.0] * len(ords))
    assert rec2["weights"] == rec["weights"] and rec2["threshold"] == rec["threshold"]   # 2011 on never moves the weights
    assert BT.lean_score({"a": 0.7, "b": 0.3}, {"a": True, "b": None}) == 100.0
    assert BT.lean_score({"a": 0.3, "b": 0.7}, {"a": True, "b": None}) is None          # under half the weight readable


@test
def a_dead_market_a_wrong_unit_and_an_alarm_word_are_caught():
    d0 = date(2026, 12, 18)
    live = [((d0 - timedelta(days=7 * i)).isoformat(), 100.0 + i) for i in range(80)]
    dead = [((d0 - timedelta(days=400 + 7 * i)).isoformat(), 100.0 - i * 0.1) for i in range(80)]
    M = MAC.Macro({"world": {"groups": {"emerging": {"A": live, "B": live, "C": dead}, "frontier": {}}},
                   "fred": {"WALCL": [["2026-12-16", 6700000.0]], "RRPONTSYD": [["2026-12-16", 12.0]], "WTREGEN": [["2026-12-16", 800000.0]]},
                   "live": {"canary": {"band": "HIGH RISK"}}})
    assert M.group_read("emerging", d0.toordinal() + 1)["n"] == 2
    assert M.rrp.at(d0.toordinal()) == 12000.0 and M.tga.at(d0.toordinal()) == 800000.0
    M.nfci = MAC.Series([["2026-12-11", -0.4]], 5)
    assert M.crisis_rule(d0.toordinal() + 1, live=True)["ok"] is False


@test
def auctions_count_reopenings_and_never_inflation_linked():
    doc = {"auctions": [{"original_term": "10-Year", "instrument_kind": "NOMINAL_COUPON", "auction_date": "2026-12-08", "btc": 2.64, "pd": 1.5, "competitive_accepted": 38.0},
                        {"original_term": "10-Year", "instrument_kind": "TIPS", "auction_date": "2026-11-19", "btc": 2.43, "pd": 1.1, "competitive_accepted": 18.0}]}
    rows = LF.desk_auctions(doc, "10-Year")
    assert [r[0] for r in rows] == ["2026-12-08"] and abs(rows[0][2] - 1.5 / 38) < 1e-9
    src = open(LF.__file__, encoding="utf-8").read()
    assert "original_security_term:eq" in src and "inflation_index_security" in src


@test
def bars_carry_the_exchanges_own_day():
    day = lambda b: date.fromordinal(b[0]["time"] // 86400 + 719163).isoformat()  # noqa: E731
    t = 1797811200                                                                  # 2026-12-21 00:00 UTC
    assert day(LF._bar_list([(t, 1, 1, 1, 1, 0)], LF.session_zone("^N225"))) == "2026-12-21"
    assert day(LF._bar_list([(t, 1, 1, 1, 1, 0)], LF.session_zone("BTC-USD"))) == "2026-12-21"
    assert day(LF._bar_list([(t + 52200, 1, 1, 1, 1, 0)], LF.session_zone("^GSPC"))) == "2026-12-21"


@test
def geared_payout_and_note_names_are_told_apart():
    g = lambda n: bool(SC.GEARED_RX.search(n))  # noqa: E731
    assert g("iPath Series B S&P 500 VIX Short-Term Futures ETN") and g("DB Gold Double Long ETN") and g("ProShares - Short High Yield")
    assert not g("VanEck Short High Yield Muni ETF") and not g("Invesco S&P 500 Low Volatility ETF") and not g("Schwab Short-Term U.S. Treasury ETF")
    assert SC.PAYOUT_RX.search("YieldMax AMD Option Income Strategy ETF") and not SC.PAYOUT_RX.search("iShares MSCI Indonesia ETF")
    n = lambda x: bool(SC.NOT_COMMON_NAME.search(x))  # noqa: E731
    assert n("Southern Company (The) Series 2") and n("ABC Corp 5.75% Notes due 2061") and not n("Preferred Bank") and not n("Alphabet Inc.")


@test
def an_old_high_is_read_once_and_follows_later_splits():
    mk = lambda d, c: {"time": (date.fromisoformat(d).toordinal() - 719163) * 86400, "open": c, "high": c, "low": c, "close": c, "volume": 0}  # noqa: E731
    calls = []
    keep = SC.wh_bars
    SC.wh_bars = lambda _c, t: calls.append(t) or [mk("2007-10-01", 500.0), mk("2021-12-20", 100.0)]
    try:
        cache = {}
        b = [mk("2021-12-20", 50.0), mk("2026-12-21", 40.0)]                           # the bank is on a 2-for-1 basis
        assert SC.older_high(None, "X", b, None, cache, True) == {"high": 250.0, "since": "2007-10-01"}
        b2 = [mk("2021-12-20", 25.0), mk("2026-12-21", 20.0)]                          # another 2-for-1 later
        assert SC.older_high(None, "X", b2, None, cache, True)["high"] == 125.0 and calls == ["X"]
        assert SC.older_high(None, "Y", b, "2015-01-01", {}, True) is None              # an older company behind a reused ticker
    finally:
        SC.wh_bars = keep


if __name__ == "__main__":
    ok = 0
    for fn in TESTS:
        try:
            fn()
            ok += 1
            print("ok  ", fn.__name__)
        except Exception as e:  # noqa: BLE001
            import traceback
            traceback.print_exc()
            print("FAIL", fn.__name__, e)
    print("%d tests passed of %d" % (ok, len(TESTS)))
    sys.exit(0 if ok == len(TESTS) else 1)
