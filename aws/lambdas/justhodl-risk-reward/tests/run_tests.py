"""Tests for the risk versus reward meter's pure math (python3 tests/run_tests.py)."""
import math
import os
import random
import sys
from datetime import date, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "source"))
sys.path.append(os.path.join(os.path.dirname(__file__), "..", "..", "..", "shared"))
import rr_build as B   # noqa: E402
import rr_math as M    # noqa: E402
import rr_universe as U   # noqa: E402
import rr_options as O   # noqa: E402
import rr_chains as C    # noqa: E402

FAILS = []
PASSES = []


def check(name, cond):
    print(("PASS " if cond else "FAIL ") + name)
    (PASSES if cond else FAILS).append(name)


def days(start, n, weekdays=True):
    out, d = [], date.fromisoformat(start)
    while len(out) < n:
        if not weekdays or d.weekday() < 5:
            out.append(d.isoformat())
        d += timedelta(days=1)
    return out


def walk(n, seed, drift=0.0003, vol=0.012, start=100.0):
    rng = random.Random(seed)
    out, p = [], start
    for _ in range(n):
        p *= math.exp(drift + vol * rng.gauss(0, 1))
        out.append(p)
    return out


def test_calendar():
    check("stocks count 252 days a year", M.per_year(days("2020-01-01", 600)) == 252)
    check("coins count 365 days a year", M.per_year(days("2020-01-01", 600, weekdays=False)) == 365)
    check("a month is 21 stock days", M.month_obs(252) == 21 and M.month_obs(365) == 30)


def test_rng_matches_the_page():
    r = M.mulberry32(42)
    got = [round(r(), 10) for _ in range(3)]
    # mulberry32(42) in JavaScript: 0.6011037519, 0.4482905590, 0.8524657935
    check("random numbers match the browser's", got == [0.6011037519, 0.448290559, 0.8524657935])
    check("seed text hashes the same every run", M.fnv1a("SPY|2026-12-16") == M.fnv1a("SPY|2026-12-16"))


def test_window_math():
    d = days("2010-01-01", 252 * 3 + 1)
    c = [100.0 * math.exp(0.10 * k / 252) for k in range(len(d))]
    w = M.window(d, c, [0.0] * len(d), 252, 0, len(d) - 1)
    check("steady growth over three years adds up", abs(w["total"] - (math.exp(0.30) - 1)) < 1e-9 and w["ret"] > 0.09)
    check("steady growth has no fall", w["dd"] == 0 or abs(w["dd"]) < 1e-12)
    c2 = c[:]
    for k in range(300, 400):
        c2[k] = c2[299] * 0.7
    w2 = M.window(d, c2, [0.0] * len(d), 252, 0, len(d) - 1)
    check("a 30% drop shows as the worst fall", abs(w2["dd"] + 0.30) < 1e-6)
    check("Calmar is return over the worst fall", abs(w2["calmar"] - w2["ret"] / 0.30) < 1e-6)


def test_capture():
    rb = [0.02, -0.01, 0.03, -0.02, 0.01, -0.03] * 3
    cap = M.capture(rb, rb)
    check("the S&P 500 against itself captures 100% both ways", abs(cap["up"] - 1) < 1e-9 and abs(cap["down"] - 1) < 1e-9)
    check("and has beta 1", abs(cap["beta"] - 1) < 1e-9)
    half = M.capture([x / 2 for x in rb], rb)
    check("a half-sized copy captures about half", 0.45 < half["up"] < 0.55 and 0.45 < half["down"] < 0.55)


def test_stretches():
    d = days("1996-01-01", 3000)
    c = [100.0 * math.exp(0.0005 * k) for k in range(len(d))]
    s = M.stretches(d, c, 63)
    check("a market that only rises wins every stretch", s and abs(s["p_up"] - 1) < 1e-12 and s["loss"] in (0, None))


def test_plan_test_has_no_look_ahead():
    d = days("1995-06-01", 4000)
    c = walk(len(d), 7)
    full = M.plan_test(d, c, 63, "vol", 1.0, 2.0, keep=10000)
    cut = 3000
    part = M.plan_test(d[:cut], c[:cut], 63, "vol", 1.0, 2.0, keep=10000)
    fs = {r[0]: r for r in full["sample"]}
    ps = {r[0]: r for r in part["sample"]}
    done = [k for k, r in ps.items() if d.index(k) + 63 < cut - 1]
    check("plans finished before a cut read the same with or without later prices",
          len(done) > 100 and all(fs[k] == ps[k] for k in done))
    check("each plan either wins, loses or times out",
          abs(full["hit_target"] + full["hit_stop"] + full["timed_out"] - 1) < 1e-9)


def test_plan_test_steady_rise_hits_target():
    d = days("1995-06-01", 2000)
    c = [100.0 * math.exp(0.004 * k) for k in range(len(d))]
    t = M.plan_test(d, c, 63, "pct", 0.10, 0.10)
    check("a steady rise hits a 10% target every time", t and abs(t["hit_target"] - 1) < 1e-12)


def test_monte_carlo():
    lr = M.log_returns(walk(6000, 3))
    a = M.monte_carlo(lr, 21, (1, 3), 500, 11, 1.0, [(math.log(0.9), math.log(1.2))])
    b = M.monte_carlo(lr, 21, (1, 3), 500, 11, 1.0, [(math.log(0.9), math.log(1.2))])
    check("the same seed draws the same paths", a == b)
    h = a["h"]["3"]
    p = h["plans"][0]
    check("plan odds add up to no more than 1", p["target"] + p["stop"] <= 1 + 1e-9)
    check("percentiles run low to high", h["p"] == sorted(h["p"]))
    wide = M.monte_carlo(lr, 21, (3,), 500, 11, 2.0)
    check("scaling volatility up widens the range",
          (wide["h"]["3"]["p"][-1] - wide["h"]["3"]["p"][0]) > (h["p"][-1] - h["p"][0]))


def test_calibration_uses_only_the_past():
    d = days("1996-01-01", 5000)
    c = walk(len(d), 5)
    one = M.calibrate(d, c, 21, 3, 200, "2001-01-01", 7, 3)
    cut = 4000
    two = M.calibrate(d[:cut], c[:cut], 21, 3, 200, "2001-01-01", 7, 3)
    a = {r[0]: r[1:4] for r in one["rows"]}
    b = {r[0]: r[1:4] for r in two["rows"]}
    shared = [k for k in b if k in a]
    check("calibration bands at a past date ignore later prices", len(shared) > 10 and all(a[k] == b[k] for k in shared))
    check("about nine in ten real outcomes land inside a 5-95 band on a random walk", 0.7 < one["inside"] <= 1.0)


def test_levels():
    lp = B.level_plan(100.0, 130.0, 90.0)
    check("target 30 up, stop 10 down is 3 to 1", lp["ok"] and abs(lp["rr"] - 3) < 1e-12 and lp["side"] == "long")
    sp = B.level_plan(100.0, 80.0, 105.0)
    check("a sell plan with target below and stop above is 4 to 1", sp["ok"] and sp["side"] == "short" and abs(sp["rr"] - 4) < 1e-12)
    check("a price past its target is flagged", B.level_plan(131.0, 130.0, 90.0)["ok"] is False)


def test_pick_rows():
    doc = {"picks": [{"ticker": "AAPL", "target": 250, "stop": 190, "name": "Apple"}],
           "table": {"columns": ["symbol", "target_price", "stop_loss"], "rows": [["BTC-USD", 120000, 80000]]}}
    rows = B.pick_rows(doc, "asset-picker")
    syms = sorted(r["s"] for r in rows)
    check("picks are read from lists and tables", syms == ["AAPL", "BTC-USD"])


def test_build_symbol():
    d = days("1995-01-02", 8200)
    spy = list(zip(d, walk(len(d), 1)))
    stock = list(zip(d, walk(len(d), 2, drift=0.0004, vol=0.02)))
    rf = [[x, 3.0] for x in d[::5]]
    px = stock[-1][1]
    picks = [{"src": "asset-picker", "target": px * 1.2, "stop": px * 0.9, "h": 63},
             {"src": "sell-strategies", "target": px * 0.85, "stop": px * 1.05, "h": 63}]
    det, row = B.build_symbol("TEST", stock, spy, rf, picks=picks, paths=400)
    check("a symbol builds its detail and board row", det is not None and row["s"] == "TEST")
    check("windows run 1, 3, 5, 10 years and since 1996", all(k in det["win"] for k in ("1y", "3y", "5y", "10y", "all")))
    check("calendar years start in 1996", det["years"][0]["y"] == 1996)
    check("the long pick reads 2 to 1", abs(det["picks"][0]["lv"]["rr"] - 2) < 1e-9)
    check("the sell pick reads 3 to 1 and is flagged short", abs(det["picks"][1]["lv"]["rr"] - 3) < 1e-9
          and det["mc"]["hist"]["plans"]["pick1"]["side"] == "short")
    spyd, spyr = B.build_symbol("SPY", spy, spy, rf, paths=400)
    check("the S&P 500 fund captures 100% of itself", abs(spyd["win"]["5y"]["cap"]["up"] - 1) < 1e-6)


def test_universe():
    check("the S&P 500 fund leads the key list", U.KEY[0] == "SPY" and U.BENCH == "SPY")
    check("history starts at the end of 1995", U.SINCE <= "1996-01-02")


def test_page_parity_file_matches_the_engine():
    """tests/fixtures/risk-reward/parity.json is what the page's jh-risk-reward.js is checked against; if the engine's
    math changes, rerun make_parity.py so the page test follows (and fix the page)."""
    import json
    import make_parity
    if not os.path.exists(make_parity.OUT):
        check("page parity file present", False)
        return
    want = json.load(open(make_parity.OUT))
    got = json.loads(json.dumps(make_parity.case()))
    check("page parity: Monte Carlo unchanged", got["mc"] == want["mc"])
    check("page parity: plan test unchanged", got["plan_test"] == want["plan_test"])


def test_range_pick_becomes_levels():
    d = days("1995-01-02", 8200)
    spy = list(zip(d, walk(len(d), 12)))
    stock = list(zip(d, walk(len(d), 11, drift=0.0004, vol=0.02)))
    rf = [[x, 3.0] for x in d[::5]]
    d0 = B.pick_rows({"ideas": [{"sym": "TEST", "name": "Test", "p10": -0.2, "p90": 0.4, "exp_12m": 0.1}]}, "asset-picker")
    check("a picker's 10%/90% range is read", d0 and d0[0]["lo"] == -0.2 and d0[0]["hi"] == 0.4)
    det, row = B.build_symbol("TEST", stock, spy, rf, picks=d0, paths=300)
    p = det["picks"][0]
    check("the range becomes a 2 to 1 plan over a year", p.get("from_range") and abs(p["lv"]["rr"] - 2) < 1e-9 and p["h"] >= 250)


def fake_chain(S=100.0, iv=0.25, days_out=45, now=1_800_000_000, r=0.04):
    e = now + days_out * 86400
    T = days_out / 365.0
    rows = []
    for k in range(60, 145, 5):
        for call in (True, False):
            p = O.bs(S, float(k), T, r, iv, call)
            rows.append({"K": float(k), "call": call, "bid": max(0.0, round(p - 0.05, 2)), "ask": round(p + 0.05, 2),
                         "yiv": iv})
    far = now + 400 * 86400
    return {"spot": S, "expiries": [(now + 3 * 86400, rows), (e, rows), (far, rows)]}, now


def test_options_payoff_map():
    ch, now = fake_chain()
    lr = [int(round(x * 100000)) for x in [0.0003 + 0.012 * math.sin(i * 1.7) for i in range(7000)]]
    m = O.payoff_map("TEST", ch, lr, now, 0.04)
    check("payoff map: the expiry near 45 days is used", m and abs(m["cal_days"] - 45) < 0.5)
    by = {x["key"]: x for x in m["strategies"]}
    check("payoff map: all nine structures priced", len(by) == 9)
    check("payoff map: buying stock can lose all and gain without limit",
          abs(by["stock"]["max_loss"] + 100) < 0.6 and by["stock"]["max_gain"] is None)
    check("payoff map: a call can lose only what it cost", abs(by["call"]["max_loss"] + 100) < 1e-6)
    cs = by["call_spread"]
    check("payoff map: the call spread's gain is capped", cs["max_gain"] is not None and cs["rr"] and cs["rr"] > 0)
    pr = by["protect"]
    check("payoff map: a put limits the stock's loss to about 5% plus its cost", -12 < pr["max_loss"] < -5)
    sp = by["sell_put"]
    check("payoff map: a cash-secured put ties up the strike", abs(sp["capital"] - 95) < 1e-9 and sp["net"] < 0)
    check("payoff map: one break-even for a bought call", len(by["call"]["be"]) == 1 and by["call"]["be"][0] > 100)
    ok = all(0 <= x["hist"]["pop"] <= 1 and 0 <= x["mkt"]["pop"] <= 1 for x in m["strategies"])
    check("payoff map: odds from history and from the market", ok and m["hist_n"] > 6000)
    check("payoff map: market odds of a stock gain near a coin flip", 0.4 < by["stock"]["mkt"]["pop"] < 0.55)
    check("payoff map: a bought put wins when a call loses (market view)", by["put"]["mkt"]["pop"] < 0.5)
    check("payoff map: curve and histograms drawn", len(by["call"]["curve"]) == 41 and len(m["mkt_hist"]) == 40
          and abs(sum(m["mkt_hist"]) - 1) < 0.02)


def test_options_no_quotes_uses_own_vol_or_skips():
    ch, now = fake_chain()
    for e, rows in ch["expiries"]:
        for c in rows:
            c["bid"] = 0.0
            c["ask"] = 0.0
    m = O.payoff_map("TEST", ch, [], now, 0.04)
    check("payoff map: with no live bids the quote's own vol prices it and says so",
          m and all(x["model"] for x in m["strategies"] if x["key"] != "stock") and m["hist_n"] == 0)
    for e, rows in ch["expiries"]:
        for c in rows:
            c["yiv"] = 0.0
    m2 = O.payoff_map("TEST", ch, [], now, 0.04)
    check("payoff map: with nothing to price, only the stock line is left",
          m2 is not None and [x["key"] for x in m2["strategies"]] == ["stock"])


def test_options_closed_market_placeholders():
    """The market is shut: no bids, Yahoo's power-of-two placeholder vols (and one wild 160%), real last trades."""
    import random as _r
    _r.seed(3)
    S, iv, days, now, r = 100.0, 0.20, 43, 1_800_000_000, 0.04
    T = days / 365.0
    rows = []
    for k in range(60, 145, 5):
        for call in (True, False):
            last = O.bs(S, float(k), T, r, iv * (1 + _r.uniform(-0.04, 0.04)), call)
            junk = 1.6 if k == 100 else (0.03125 if k % 10 else 0.046875)
            rows.append({"K": float(k), "call": call, "bid": 0.0, "ask": 0.0, "yiv": junk,
                         "last": round(last, 2) if last >= 0.05 else 0.0})
    ch = {"spot": S, "expiries": [(now + days * 86400, rows)]}
    lr = [int(round(0.0125 * (1 if i % 2 else -1) * 100000)) for i in range(7000)]   # ~20% a year
    m = O.payoff_map("TEST", ch, lr, now, r)
    by = {x["key"]: x for x in m["strategies"]} if m else {}
    check("closed market: placeholders are ignored and the vol comes from last trades",
          m and 0.17 < m["iv"] < 0.23 and 0.15 < m["hv"] < 0.25)
    c = by.get("call")
    check("closed market: a bought call costs what its last trade says, not nothing",
          c and 2.5 < c["capital"] < 3.5 and abs(c["max_loss"] + 100) < 1e-6)
    sane = all(abs(x["hist"]["ev"]) < 400 and abs(x["mkt"]["ev"]) < 400 for x in m["strategies"])
    check("closed market: no structure shows an absurd expected return", sane)
    for c2 in rows:
        c2["last"] = 0.0
    m2 = O.payoff_map("TEST", ch, lr, now, r)
    check("closed market: with only placeholders nothing but the stock is priced",
          m2 is not None and [x["key"] for x in m2["strategies"]] == ["stock"] and m2["iv"] is None)
    check("placeholder vols are spotted only when there is no bid",
          O.placeholder_iv(0.03125, 0) and O.placeholder_iv(0.04688, 0) and not O.placeholder_iv(0.03125, 1.2)
          and not O.placeholder_iv(0.2137, 0))
    v = O.implied_vol(O.bs(100, 105, 0.2, 0.04, 0.31, True), 100, 105, 0.2, 0.04, True)
    check("implied vol inverts Black-Scholes", v and abs(v - 0.31) < 1e-4)


def test_options_inverse_normal():
    check("inverse normal matches the normal curve", all(abs(O.ncdf(O.ninv(p)) - p) < 1e-7
                                                          for p in (0.001, 0.02, 0.3, 0.5, 0.77, 0.999)))


def test_chain_bank_shape():
    import gzip as _gz
    import json as _js
    from datetime import datetime as _dt, timezone as _tz

    class Body:
        def __init__(self, b):
            self.b = b

        def read(self):
            return self.b

    class Client:
        def __init__(self):
            self.asked = []

        def get_object(self, Bucket, Key):
            self.asked.append(Key)
            if Key.endswith("/SPY.json.gz") and "2026-12-16" in Key:
                d = {"spot": 680.0, "expiries": [[1800000000, [[680.0, 1, 10, 9.5, 9.9, 0.18, 0, 9.7]]]]}
                return {"Body": Body(_gz.compress(_js.dumps(d).encode()))}
            raise KeyError(Key)
    cl = Client()
    ch = C.bank_chain(cl, "b", "SPY", _dt(2026, 12, 17, 23, 50, tzinfo=_tz.utc))
    check("chain bank: yesterday's banked chain is read and unpacked",
          ch and ch["spot"] == 680.0 and ch["expiries"][0][1][0]["call"] is True and ch["expiries"][0][1][0]["bid"] == 9.5
          and ch["expiries"][0][1][0]["last"] == 9.7
          and cl.asked[0].startswith("gamma-vol-bank/chains/2026-12-17/"))


def test_fallback_universe_without_the_risk_engine_list():
    import json as _js
    import lambda_function as LF
    seen = []

    def fake_http(url, timeout=60, tries=3):
        seen.append(url.split("?")[0])
        if "sp500-constituent" in url:
            return _js.dumps([{"symbol": "BRK.B", "name": "Berkshire", "sector": "Financial Services"},
                              {"symbol": "NVDA", "name": "NVIDIA", "sector": "Technology"}]).encode()
        if "batch-quote" in url:
            return _js.dumps([{"symbol": "NVDA", "name": "NVIDIA Corp", "marketCap": 4.0e12},
                              {"symbol": "SPY", "name": "SPDR S&P 500", "marketCap": 6.0e11}]).encode()
        raise RuntimeError(url)
    old = LF.http
    LF.http = fake_http
    try:
        uni = LF.fallback_universe("k")
        none = LF.fallback_universe("")
    finally:
        LF.http = old
    check("fallback list: S&P 500 fund, key markets, funds and today's members",
          "SPY" in uni and "BTCUSD" in uni and "XLK" in uni and uni["NVDA"]["sp"] and uni["NVDA"]["k"] == "stock"
          and uni["BRK-B"]["sec"] == "Financial Services" and uni["NVDA"]["mc"] == 4.0e12 and uni["BTCUSD"]["k"] == "coin"
          and uni["SPY"]["k"] == "fund" and uni["SPY"]["n"] == "SPDR S&P 500")
    check("fallback list without a key still has the S&P 500 fund and key markets", "SPY" in none and "NVDA" not in none)


if __name__ == "__main__":
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            try:
                fn()
            except Exception as e:  # noqa: BLE001
                check(name + " raised " + repr(e), False)
    print("%d passed, %d failed" % (len(PASSES), len(FAILS)))
    sys.exit(1 if FAILS else 0)
