"""Fixed synthetic data tests for sf_build (no network). Run: python tests/run_tests.py"""
import importlib.util
import json
import math
import os
import random
import sys
from datetime import date, datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "..", "..", "shared"))   # flow_calendar
spec = importlib.util.spec_from_file_location("sf_build", os.path.join(HERE, "..", "source", "sf_build.py"))
B = importlib.util.module_from_spec(spec)
spec.loader.exec_module(B)

PASSED = 0


def check(cond, msg):
    global PASSED
    if not cond:
        raise AssertionError(msg)
    PASSED += 1


def days(start, n):
    out, d = [], start
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += timedelta(days=1)
    return out


def walk(n, drift, vol, seed, start=date(1993, 1, 4), p0=100.0):
    rnd = random.Random(seed)
    ds = days(start, n)
    p, out = p0, []
    for d in ds:
        p *= math.exp(drift + vol * rnd.gauss(0, 1))
        out.append((d, p))
    return out


def test_cta_up_and_down():
    n = 8600
    prices = {}
    for i, (mid, name, cls, w, code) in enumerate(B.MARKETS):
        drift = 0.002 if i % 2 == 0 else -0.002
        prices[mid] = walk(n, drift, 0.008, seed=i)
    out = B.build_cta(prices)
    rows = {r["id"]: r for r in out["markets"]}
    check(len(rows) == len(B.MARKETS), "every market modelled")
    check(rows["SPX"]["pos"] > 40, "steady rise -> long (%s)" % rows["SPX"]["pos"])
    check(rows["NDX"]["pos"] < -40, "steady fall -> short (%s)" % rows["NDX"]["pos"])
    for r in rows.values():
        check(-100 <= r["pos"] <= 100, "position bounded")
        check(r["full_bn"] > 0, "full size positive")
        f = r["flows_1d"]
        check(f["-5"] <= f["5"] + 1e-9, "selling on falls, buying on rises (%s)" % r["id"])
    spx = rows["SPX"]
    if spx["flip"]:
        check(spx["flip"]["dist_pct"] < 0, "long flips on a fall")
    check(out["ladder"][0]["move"] == -10 and out["ladder"][-1]["move"] == 10, "ladder -10..+10")
    check(out["ladder"][0]["flow_1d_bn"] <= out["ladder"][-1]["flow_1d_bn"], "ladder monotone ends")
    h = out["history"]
    check(h["dates"][0] >= "1996-01-01", "history from 1996")
    check("cls:eq" in h["cols"] and len(h["cols"]["SPX"]) == len(h["dates"]), "history columns line up")
    check(out["model"] is not None, "model returns")
    json.dumps(out, allow_nan=False)


def test_flip_level_crosses_zero():
    px = walk(600, 0.0008, 0.008, seed=42)
    d, pos, sds, _ = B.cta_series(px)
    n = len(px)
    piv = [(L, px[n - L][1]) for L in B.LOOKBACKS]
    f = B.flip_level(px[-1][1], piv, sds[-1])
    if f:
        a = B.position_at(f * 1.001, piv, sds[-1])
        b = B.position_at(f * 0.999, piv, sds[-1])
        check(a * b <= 0 or abs(a) < 0.02 or abs(b) < 0.02, "flip level is where the sign changes")


def test_vol_control():
    calm = walk(1500, 0.0003, 0.003, seed=7)
    v = B.build_vol_control(calm)
    check(v["exposure_pct"] == 150.0, "calm market -> capped at 150%% (%s)" % v["exposure_pct"])
    wild = walk(1500, 0.0, 0.03, seed=8)
    w = B.build_vol_control(wild)
    check(w["exposure_pct"] < 30, "wild market -> small exposure (%s)" % w["exposure_pct"])
    down = [s for s in w["shocks"] if s["move"] == -5][0]
    check(down["change_bn"] <= 0, "a big fall makes vol-control sell")
    json.dumps(v, allow_nan=False)


def test_risk_parity():
    st = walk(2000, 0.0003, 0.012, seed=1)
    bd = walk(2000, 0.0001, 0.004, seed=2)
    cm = walk(2000, 0.0, 0.015, seed=3)
    rp = B.build_risk_parity(st, bd, cm)
    e = rp["exposure_pct"]
    check(e["bonds"] > e["stocks"], "quiet bonds get the larger weight")
    check(1 <= rp["leverage"] <= B.RP_MAX_LEV, "leverage bounded (%s)" % rp["leverage"])
    check(rp["scenarios"][0]["total_bn"] < 0, "a bad day for everything makes risk parity sell")
    check(isinstance(rp["leverage_1m"], float), "1m leverage rounded")
    json.dumps(rp, allow_nan=False)


def test_bond_prices():
    y = [("2020-01-0%d" % i, 2.0 + 0.1 * i) for i in range(1, 6)]
    p = B.bond_prices(y, 8.0)
    check(p[-1][1] < p[0][1], "rising yields lower the price")
    tr = B.bond_total_return([(d, 3.0) for d, _ in y], 8.0)
    check(tr[-1][1] > tr[0][1], "flat yields earn interest")


def test_calendar():
    today = date(2026, 12, 17)
    ox = B.opex_dates(today)
    check(ox[0]["date"] == "2026-12-18" and ox[0]["kind"] == "quarterly", "December quarterly expiry is the 18th")
    check(any(o["kind"] == "vix" and o["date"] == "2027-01-20" for o in ox), "VIX expiry Jan 20 2027")
    check(any(o["date"] == "2027-03-19" for o in ox), "March 2027 expiry the 19th")
    idx = B.index_events(today)
    check(idx[0]["date"] == "2026-12-18" and idx[0]["index"] == "sp500", "S&P rebalance Dec 18")
    check(any(e["index"] == "msci" and e["date"] == "2027-02-26" for e in idx), "MSCI end of Feb 2027")
    check(any(e["index"] == "russell" and e["date"] == "2027-06-25" for e in idx), "Russell June 2027 fourth Friday")
    check(B.is_open(date(2027, 3, 26)) is False, "Good Friday 2027 closed")
    comp = [{"t": "AAA", "name": "A", "bb_usd": 50e9, "next": "2027-01-15", "last": "2026-10-15"},
            {"t": "BBB", "name": "B", "bb_usd": 10e9, "next": None, "last": "2026-11-20"}]
    bb = B.buyback_calendar(today, comp)
    check(bb["companies"] == 2, "both companies placed")
    st = {r["t"]: r for r in bb["top"]}
    check(st["AAA"]["state"] == "blackout", "AAA inside 35 days before Jan 15")
    check(st["BBB"]["guessed"] is True, "BBB next report guessed")
    check(bb["days"][0]["date"] == "2026-12-17", "days start today")
    chains = {"SPY": [("2026-12-18", "C", 1000.0, 0.5), ("2026-12-18", "P", 2000.0, -0.3), ("2026-11-20", "C", 5.0, 0.1)]}
    oe = B.options_expiry(chains, {"SPY": 600.0}, today)
    e = oe["SPY"]["2026-12-18"]
    check(abs(e["total_bn"] - 0.2) < 0.01, "notional = oi x 100 x spot")
    check("2026-11-20" not in oe["SPY"], "past expiries dropped")
    spx = walk(9000, 0.0003, 0.01, seed=5, start=date(1992, 1, 2))
    bd = B.bond_total_return([(d, 4.0) for d, _ in spx], 8.3)
    pen = B.pension_rebalance(spx, bd, 9000, 0.45, today)
    check(pen["history"][0][0] >= "1996", "pension history from 1996")
    toy = {"coming_quarter": {"date": "2026-12-31", "through": "2026-12-22", "flow_bn": 187.0, "usual_bn": 31.0}}
    fdoc = {"now": {"reading": {"date": "2026-12-31", "through": "2026-12-23", "quarter": {"stocks": -3.3, "bonds": 3.1}}, "holders": [{"books": {"full_bn": 136.0, "usual_bn": 23.0}}]}}
    check(B.one_number(dict(toy, coming_quarter=dict(toy["coming_quarter"])), fdoc)["coming_quarter"]["usual_bn"] == 23.0, "the later reading of the quarter-end engine is the one size shown")
    check(B.one_number(toy, {})["coming_quarter"]["usual_bn"] == 31.0 and B.one_number(None, fdoc) is None, "without it the own figure stays")
    for row in pen["history"][-24:]:
        if row[3] > row[4] + 1:
            check(row[2] < 0, "stocks beat bonds -> pension sells stocks")
    funds = {"columns": ["t", "name", "lev", "active", "aum"],
             "rows": [["VOO", "Vanguard S&P 500 ETF", 0, 0, 1.0e12], ["SSO", "ProShares Ultra S&P 500", 1, 0, 6e9],
                      ["QQQ", "Invesco QQQ Trust", 0, 0, 4e11]]}
    ia = B.index_fund_assets(funds)
    check(ia["sp500"]["aum_bn"] == 1000.0 and ia["sp500"]["funds"] == 1, "leveraged fund left out")
    check(ia["ndx"]["aum_bn"] == 400.0, "QQQ counts for Nasdaq-100")
    ev = B.calendar_events(today, ox, idx, ia, oe, bb, pen)
    check(ev == sorted(ev, key=lambda x: (x["date"], -(abs(x.get("size_bn") or 0)))), "events sorted")
    check(any(x["kind"] == "pension" and x["est"] for x in ev), "pension event marked estimate")
    json.dumps(ev, allow_nan=False)


def test_chain_rows():
    today = date(2026, 12, 17)
    check(abs(B.bs_delta(100, 100, 0.25, 0.2, True) - 0.5596) < 0.002, "at-the-money call delta")
    check(B.bs_delta(100, 100, 0.25, 0.2, False) < 0, "put delta negative")
    check(B.bs_delta(100, 100, 0.25, 0, True) is None, "no volatility -> no delta")
    e = int(datetime(2026, 12, 18, tzinfo=timezone.utc).timestamp())
    rows = B.chain_rows([(e, [[600.0, 1, 100000, 1, 1.1, 0.18, 0], [580.0, 0, 200000, 1, 1.1, 0.22, 0], [590.0, 0, 0, 1, 1.1, 0.2, 0]])],
                        600.0, today)
    check(len(rows) == 2 and rows[0][0] == "2026-12-18", "bank rows to (expiry, kind, oi, delta), zero oi dropped")
    check(rows[0][1] == "C" and 0.4 < rows[0][3] < 0.6, "near-money call delta about a half")
    rows2 = B.chain_rows([("2026-12-18", [{"K": 600.0, "call": False, "oi": 10, "yiv": 0.2}])], 600.0, today)
    check(rows2[0][1] == "P" and rows2[0][3] < 0, "dict rows and ISO expiries")
    oe = B.options_expiry({"SPX": rows}, {"SPX": 600.0}, today)
    check(oe["SPX"]["2026-12-18"]["delta_bn"] > 0, "delta-weighted notional from computed deltas")


def test_cftc_row():
    px = walk(800, 0.0005, 0.01, seed=11)
    d, pos, sds, _ = B.cta_series(px)
    spark = [p * 30 for p in pos[-52 * 5::5]][:52]
    m = {"date": d[-1], "g": {"lf": {"pct": 12.0, "d4_pct": 2.0, "p": {"3y": 80}, "usd": 5e9}}, "spark": {"fast": spark}}
    r = B.cftc_row(m, d, pos)
    check(r["group"] == "Leveraged funds" and r["usd_bn"] == 5.0, "COT read")


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
            print("ok", name)
    print("%d tests passed" % PASSED)
