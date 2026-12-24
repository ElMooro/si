"""Engine tests for justhodl-pick-models (pure math and the build step on made-up series; no network, no AWS)."""
import importlib.util
import math
import os
import random
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.join(HERE, "..", "source")
sys.path.insert(0, SRC)
sys.path.insert(0, os.path.join(HERE, "..", "..", "..", "shared"))


def load(name):
    spec = importlib.util.spec_from_file_location(name, os.path.join(SRC, name + ".py"))
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


H = load("hf_stock")
T = load("hf_test")
X = load("hf_assets")
B = load("hf_build")
TESTS = []


def test(fn):
    TESTS.append(fn)
    return fn


@test
def membership_walks_back_the_changes():
    changes = [{"date": "2020-06-22", "addedTicker": "NEW", "removedTicker": "OLD"},
               {"date": "2010-01-05", "addedTicker": "OLD", "removedTicker": "GONE"}]
    at = H.membership(["AAA", "NEW"], changes)
    assert at("2026-01-31") == {"AAA", "NEW"}
    assert at("2015-01-31") == {"AAA", "OLD"}
    assert at("2005-01-31") == {"AAA", "GONE"}


def walk(n, mu, sd, seed, start=100.0):
    rnd = random.Random(seed)
    v, out = start, []
    for _ in range(n):
        v *= 1 + mu + sd * rnd.gauss(0, 1)
        out.append(v)
    return out


@test
def residual_momentum_sees_the_drift_the_market_does_not_explain():
    days = H.month_days("2000-01-31", "2006-12-31")
    rnd = random.Random(3)
    mkt_r = {d: 0.01 * rnd.gauss(0, 4) for d in days}
    def stock(alpha_late, beta, seed):
        r2 = random.Random(seed)
        c, m = 100.0, []
        for i, d in enumerate(days):
            a = alpha_late if d >= "2005-12-31" else 0.0
            c *= 1 + beta * mkt_r[d] + a + 0.01 * r2.gauss(0, 1)
            m.append([d, c, 0.2])
        return H.Stock("X", m, [], [], None)
    good, flat = stock(0.02, 1.5, 1), stock(0.0, 1.5, 2)
    d = "2006-12-31"
    sg, sf = H.price_signals(good, d, mkt_r), H.price_signals(flat, d, mkt_r)
    assert sg["resmom"] > 2 and abs(sf["resmom"]) < sg["resmom"], (sg["resmom"], sf["resmom"])
    assert abs(sf["beta"] - 1.5) < 0.15 and sf["lowbeta"] == -sf["beta"], sf["beta"]


@test
def high52_and_momentum_from_month_ends():
    days = H.month_days("2001-01-31", "2002-12-31")
    closes = [100 + i for i in range(len(days))]
    closes[-1] = 90.0
    s = H.Stock("Y", [[d, c, 0.3] for d, c in zip(days, closes)], [], [], None)
    out = H.price_signals(s, days[-1], {})
    assert abs(out["high52"] - 90 / 122) < 1e-9, out["high52"]
    assert abs(out["mom"] - (122 / 111 - 1)) < 1e-9 and out["lowvol"] == -0.3
    assert "resmom" not in out            # no market moves given: no regression


@test
def accounting_reads_use_only_known_years():
    years = [{"end": "2019-12-31", "known": "2020-02-20", "shares": 100, "assets": 1000, "revenue": 500, "net_income": 50,
              "ebit": 80, "cash": 100, "lt_debt": 200, "current_assets": 400, "current_liab": 300, "ppe": 300, "cfo": 70,
              "equity": 400, "gross_profit": 200, "liabilities": 600, "retained": 300, "receivables": 60, "sga": 50, "dep": 30},
             {"end": "2020-12-31", "known": "2021-02-20", "shares": 90, "assets": 1100, "revenue": 550, "net_income": 60,
              "ebit": 90, "cash": 100, "lt_debt": 200, "current_assets": 420, "current_liab": 300, "ppe": 320, "cfo": 80,
              "equity": 420, "gross_profit": 230, "liabilities": 680, "retained": 330, "receivables": 70, "sga": 52, "dep": 32}]
    s = H.Stock("Z", [], [["2021-01-31", 2000], ["2021-03-31", 2000]], years, "Industrials")
    before = H.fundamental_signals(s, "2021-01-31")
    after = H.fundamental_signals(s, "2021-03-31")
    assert "nsi" not in before                         # 2020's report not yet filed on Jan 31
    assert abs(after["nsi"] - (-math.log(0.9))) < 1e-9 and abs(after["agr"] + 0.1) < 1e-9
    assert abs(after["m_ey"] - 90 / 2100) < 1e-9 and abs(after["m_roc"] - 90 / 440) < 1e-9
    assert abs(after["ey"] - 0.03) < 1e-9 and abs(after["accr"] - 20 / 1100) < 1e-9
    assert after["altman"] is not None and after["beneish"] is not None
    bank = H.Stock("B", [], [["2021-03-31", 2000]], years, "Financial Services")
    assert H.fundamental_signals(bank, "2021-03-31").get("m_ey") is None     # no magic formula for banks


@test
def cross_section_blends_magic_qmj_and_industry():
    month = {}
    for i in range(30):
        sig = {"m_ey": i, "m_roc": i, "mom": i / 100, "q_gpa": i, "q_roa": i, "lowbeta": i, "q_lev": i, "nsi": i, "q_dgpa": i}
        month["S%d" % i] = {"sig": sig, "sector": "A" if i < 15 else "B"}
    H.cross_section(month)
    assert month["S29"]["sig"]["magic"] == 1.0 and month["S0"]["sig"]["magic"] < 0.1
    assert month["S29"]["sig"]["qmj"] > month["S5"]["sig"]["qmj"]
    assert abs(month["S1"]["sig"]["indmom"] - 0.07) < 1e-9 and abs(month["S20"]["sig"]["indmom"] - 0.22) < 1e-9


@test
def top_fifth_against_all():
    rows = [(i, i / 1000, "T%d" % i) for i in range(50)]
    m = T.one_month(rows)
    assert m["n"] == 50 and abs(m["pick"] - 0.0445) < 1e-9 and abs(m["all"] - 0.0245) < 1e-9 and m["ic"] > 0.99
    assert T.one_month(rows[:30]) is None


def rec_of(e_ex, e_t, l_ex, l_cagr, l_all, l_vol=0.15, l_volall=0.15, l_mdd=-0.3, l_mddall=-0.3):
    return {"early": {"excess_m": e_ex, "t": e_t}, "late": {"excess_m": l_ex, "cagr": l_cagr, "cagr_all": l_all, "vol": l_vol,
                                                            "vol_all": l_volall, "mdd": l_mdd, "mdd_all": l_mddall}}


@test
def verdict_rule():
    assert T.verdict(rec_of(0.003, 2.0, 0.001, 0.12, 0.11)) == "edge"
    assert T.verdict(rec_of(0.003, 2.0, 0.001, 0.10, 0.11)) == "none"          # average month ahead but $1 grew less
    assert T.verdict(rec_of(0.003, 1.2, 0.002, 0.12, 0.11)) == "none"          # below the bar on 1996-2010
    assert T.verdict(rec_of(-0.002, -1.0, -0.001, 0.105, 0.11, l_mdd=-0.18)) == "risk"
    assert T.verdict(rec_of(-0.002, -1.0, -0.001, 0.08, 0.11, l_mdd=-0.18)) == "none"   # gave up too much


@test
def composite_needs_half_the_models():
    month = {"A": {"sig": {"x": 1, "y": 3}}, "B": {"sig": {"x": 2, "y": 2}}, "C": {"sig": {"x": 3}}, "D": {"sig": {}}}
    sc = T.composite(month, ["x", "y"])
    assert set(sc) == {"A", "B", "C"} and sc["C"] == 1.0


@test
def dollar_conversion_and_bond_returns():
    px = {"2020-01-31": 100.0, "2020-02-29": 110.0}
    fx = {"2020-01-31": 100.0, "2020-02-29": 110.0}          # USDJPY up 10%: yen weaker
    lv = X.in_usd(px, fx, "per_usd", 0.0)
    assert abs(lv["2020-02-29"] / lv["2020-01-31"] - 1) < 1e-9
    y10 = {"2020-01-31": 2.0, "2020-02-29": 3.0}
    y3 = {"2020-01-31": 1.0, "2020-02-29": 1.0}
    b = X.bond_levels(y10, y3)
    r = b["2020-02-29"] / b["2020-01-31"] - 1
    assert abs(r - (2.0 / 1200 - 7.5 * 0.01 - 1.0 / 1200)) < 1e-12


@test
def dual_momentum_goes_to_bonds_when_stocks_lose_to_bills():
    days = H.month_days("2000-01-31", "2002-06-30")
    us = {d: 100 * (0.99 ** i) for i, d in enumerate(days)}
    intl = {d: 100 * (0.995 ** i) for i, d in enumerate(days)}
    bonds = {d: 100 * (1.003 ** i) for i, d in enumerate(days)}
    cash = {d: 0.002 for d in days}
    res = X.gem(us, intl, bonds, cash, days)
    assert res and all(p == "bonds" for _, p, _ in res[1:])
    us2 = {d: 100 * (1.02 ** i) for i, d in enumerate(days)}
    res2 = X.gem(us2, intl, bonds, cash, days)
    assert res2[-1][1] == "us"


def synth_inputs():
    rnd = random.Random(7)
    days = H.month_days("1994-06-30", "2026-12-31")
    tick = ["S%03d" % i for i in range(70)]
    stocks = {}
    rc = random.Random(11)
    common = [0.045 * rc.gauss(0, 1) for _ in days]          # a shared market move, so the average member has down months
    for k, t in enumerate(tick):
        c, m, mc, years = 50.0, [], [], []
        for i, d in enumerate(days):
            c *= 1 + 0.008 + common[i] * (0.6 + 0.01 * k) + 0.05 * rnd.gauss(0, 1)
            m.append([d, round(c, 4), 0.25])
            mc.append([d, c * 1e7])
        for y in range(1994, 2027):
            g = 1 + 0.05 * rnd.random()
            years.append({"end": "%d-12-31" % y, "known": "%d-02-25" % (y + 1), "shares": 1e7 * (1 - 0.01 * (k % 5)) ** (y - 1994),
                          "assets": 1e9 * g ** (y - 1994), "revenue": 5e8, "net_income": 4e7 + 1e6 * k, "ebit": 7e7, "cash": 1e8,
                          "lt_debt": 2e8, "current_assets": 4e8, "current_liab": 3e8, "ppe": 3e8, "cfo": 6e7, "equity": 4e8,
                          "gross_profit": 2e8 + 1e6 * k, "liabilities": 6e8, "retained": 3e8, "receivables": 5e7, "sga": 5e7, "dep": 2e7})
        stocks[t] = {"m": m, "mc": mc, "years": years, "sector": "Tech" if k % 2 else "Energy", "name": t,
                     "ann": sorted(d[:7] for i, d in enumerate(days) if (i + k) % 3 == 0)}
    def series(mu, sd, seed, start="1990-01-31"):
        r2 = random.Random(seed)
        v, out = 100.0, []
        for d in H.month_days(start, "2026-12-31"):
            v *= 1 + mu + sd * r2.gauss(0, 1)
            out.append([d, v])
        return out
    funds = {s: series(0.007, 0.05, i) for i, s in enumerate(["SPY", "EFA", "AGG"] + X.SECTORS)}
    markets = {s: series(0.006, 0.06, 100 + i) for i, s in enumerate(list(X.COUNTRIES) + list(X.COMMODITIES))}
    for i, p in enumerate(["GBPUSD", "EURUSD", "USDJPY", "USDCAD", "AUDUSD", "USDKRW", "USDCHF", "USDBRL", "USDMXN", "USDCNY", "USDINR"]):
        markets[p] = series(0.0, 0.02, 300 + i)
    fred = {"TB3MS": [[d, 3.0] for d in H.month_days("1990-01-31", "2026-11-30")],
            "GS10": [[d, 4.0 + 0.5 * math.sin(i / 20)] for i, d in enumerate(H.month_days("1990-01-31", "2026-11-30"))]}
    for j, cc in enumerate(X.BOND_CC):
        fred["IRLTLT01%sM156N" % cc] = [[d, 4 + j / 10 + math.sin(i / 15 + j)] for i, d in enumerate(H.month_days("1990-01-31", "2026-11-30"))]
        fred["IR3TIB01%sM156N" % cc] = [[d, 2 + math.sin(i / 25 + j)] for i, d in enumerate(H.month_days("1990-01-31", "2026-11-30"))]
    return {"stocks": stocks, "now": tick, "changes": [], "funds": funds, "markets": markets, "fred": fred,
            "today": "2026-12-18", "last_me": "2026-11-30"}


@test
def build_publishes_every_model_with_its_record():
    doc, record, full, hist = B.build(synth_inputs(), "2026-12-19T00:00:00+00:00", log=lambda *_: None)
    ids = [m["id"] for m in doc["models"]]
    n = len(B.STOCK_MODELS)
    assert ids[:n] == list(B.STOCK_MODELS) and "vmq" in ids and "bond" in ids and "gem" in ids and len(ids) == n + 9, ids
    dr = doc["default_risk"]["record"]
    assert dr["verdict"] in ("risk", "none") and dr["early"]["months"] > 100 and 0 <= dr["late"]["fall_share"] <= 1
    assert len(doc["tested_left_out"]) >= 5 and all(len(x) == 2 for x in doc["tested_left_out"])
    for m in doc["models"]:
        assert m["verdict"] in ("edge", "risk", "none") and m["note"], m["id"]
        assert record["curves"][m["id"]]["curve"][0][0] >= "1996-01-31"
    assert doc["bench"]["k"] == "SPY" and doc["bench"]["name"] == "S&P 500"
    assert len(full["rows"]) == 70 and full["rows"][0]["rank"] == 1
    vm = [r["vmq"] for r in full["rows"] if r["vmq"] is not None]
    assert vm == sorted(vm, reverse=True)                  # leaders first
    assert set(doc["blends_tried"]) == B.BLENDS_TRIED
    assert doc["gem"]["hold"] in ("us", "intl", "bonds") and len(doc["bond"]) >= 15
    assert all(len(v) > 300 for v in hist.values())        # month by month since 1996
    import json
    json.dumps(doc, allow_nan=False)
    json.dumps(record, allow_nan=False)


@test
def distance_to_default_and_the_default_warning():
    st = H.Stock("X", [["2025-11-30", 50.0, 0.3], ["2026-11-30", 60.0, 0.3]], [["2026-11-30", 6e9]], [])
    cur = {"current_liab": 1e9, "lt_debt": 2e9, "liabilities": 3e9}
    dd = H.distance_to_default(st, "2026-11-30", cur, 6e9)
    # V = 8e9, D = 2e9, swing of value = 6/8*0.3 + 2/8*(0.05+0.075) = 0.25625, drift = +20%
    want = (math.log(4.0) + (0.2 - 0.5 * 0.25625 ** 2)) / 0.25625
    assert abs(dd - want) < 1e-9, (dd, want)
    assert H.distance_to_default(st, "2026-11-30", {"current_liab": 0, "lt_debt": 0}, 6e9) is None
    # tail odds: the bottom fifth falls 15%+ twice as often in both periods -> risk
    panel = {}
    for i, d in enumerate(H.month_days("1996-01-31", "2026-10-31")):
        panel[d] = {"S%02d" % k: {"sig": {"dd": k}, "f1": (-0.2 if (k < 10 and (i + k) % 4 == 0) else 0.01)} for k in range(50)}
    r = T.tail_odds(panel, "dd")
    assert r["verdict"] == "risk" and r["early"]["fall_share"] > r["early"]["fall_share_all"] * 1.3, r

@test
def monthly_top_keeps_the_leavers_and_what_came_next():
    mk = lambda v, f1, f3: {"sig": {"c_vmq": v}, "f1": f1, "f3": f3}
    days = ["2020-01-31", "2020-02-29"]
    panel = {days[0]: {"A": mk(0.9, 0.1, 0.2), "GONE": mk(0.8, -0.5, None), "NOPX": mk(0.95, None, None), "B": mk(0.1, 0.02, 0.03)},
             days[1]: {"A": mk(0.2, None, None), "B": mk(0.7, None, None), "C": mk(None, None, None)}}
    r = B.monthly_top(panel, days, n=2)
    assert [x[0] for x in r[0][1]] == ["A", "GONE"] and r[0][1][1][2] == -0.5 and r[0][3] == 3
    assert abs(r[0][2] - (0.1 - 0.5 + 0.02) / 3) < 1e-4
    assert [x[0] for x in r[1][1]] == ["B", "A"] and r[1][2] is None     # the latest month end has no result yet
    doc, record, full, hist = B.build(synth_inputs(), "2026-12-19T00:00:00+00:00", log=lambda *_: None)
    assert full["monthly_top"][-1][0] == "2026-11-30" and len(full["monthly_top"][100][1]) == 10



@test
def strict_record_counts_costs_from_the_names_replaced():
    rows = [(i, i / 1000, "T%d" % i) for i in range(50)]
    m = T.one_month(rows)
    assert sorted(m["names"]) == sorted("T%d" % i for i in range(40, 50))
    months, d = [], []
    for y in range(1996, 2026):
        for mo in range(1, 13):
            d.append("%04d-%02d-28" % (y, mo))
    for k, day in enumerate(d):
        base = 0.008 + (0.02 if k % 2 else -0.02)
        months.append((day, {"pick": base + 0.003 + (0.004 if k % 3 == 0 else -0.002), "all": base,
                             "names": ["A", "B", "C", "D"] if k % 12 else ["A", "B", "C", "E"]}))
    st = T.strict_of(months, "funds", "free")
    assert st["verdict"] in ("pass", "after_costs") and st["late"]["turnover_m"] < 0.1 and st["late"]["cost_ann"] < 0.001
    churn = [(day, dict(m, names=["N%d" % k])) for k, (day, m) in enumerate(months)]
    assert T.strict_of(churn, "stocks", "partly")["late"]["cost_ann"] > st["late"]["cost_ann"]


@test
def depth_under_record_high_needs_three_years():
    class Sx:
        def __getattr__(self, k):
            if k.startswith("_"):
                raise AttributeError(k)
            return {}
    s = Sx()
    s.close = {}
    s.vol = {}
    s.ret = {}
    days = []
    for y in range(2000, 2005):
        for mo in range(1, 13):
            days.append("%04d-%02d-28" % (y, mo))
    for k, day in enumerate(days):
        s.close[day] = 100.0 if k < 30 else 50.0
    assert H.price_signals(s, days[20], {}).get("athdeep") is None
    assert abs(H.price_signals(s, days[40], {})["athdeep"] - 0.5) < 1e-9

@test
def sharadar_years_count_from_the_day_they_became_public():
    SH = sys.modules.get("hf_sharadar") or load("hf_sharadar")
    doc = {"years": {"2010-12-31": {"datekey": "2011-02-25", "reportperiod": "2010-12-25", "revenue": 5.0, "netinc": 1.0, "assets": 9.0,
                                    "ncfo": 2.0, "shareswadil": 3.0, "equity": 4.0},
                     "2011-12-31": {"datekey": "2012-02-24", "reportperiod": "2011-12-31", "revenue": 6.0, "netinc": 1.5, "assets": 10.0},
                     "2012-12-31": {"datekey": "", "reportperiod": "2012-12-31", "revenue": 6.0, "netinc": 1.5, "assets": 10.0}}}
    ys = SH.years_of(doc)
    assert [y["known"] for y in ys] == ["2011-02-26", "2012-02-25"] and ys[0]["end"] == "2010-12-25", ys
    assert ys[0]["net_income"] == 1.0 and ys[0]["cfo"] == 2.0 and ys[0]["shares"] == 3.0
    ch = SH.changes_fmp_style([["2020-06-22", "added", "NEW"], ["2020-06-22", "removed", "OLD"]])
    assert H.membership(["NEW"], ch)("2019-01-31") == {"OLD"}


@test
def sharadar_back_test_replaces_the_records_and_says_so():
    inp = synth_inputs()
    doc0, rec0, full0, hist0 = B.build(inp, "2026-12-19T00:00:00+00:00", log=lambda *_: None)
    assert doc0["test_source"]["survivor"] == "partly"
    sh = {}
    for t, b in inp["stocks"].items():
        sh[t] = {"m": [[d, c * (1.01 if t.endswith("1") else 1.0) ** i, None] for i, (d, c, _) in enumerate(b["m"]) if d >= "1997-01-31"],
                 "mc": b["mc"], "years": b["years"], "sector": b["sector"], "dead_day": None}
    names = list(sh) * 7          # MIN_NAMES is 400: repeat under new names
    big = {}
    for i, t in enumerate(names):
        big["%s_%d" % (t, i // 70)] = sh[t]
    inp2 = synth_inputs()
    inp2["sharadar"] = {"now": sorted(big), "changes": [], "stocks": big}
    doc, rec, full, hist = B.build(inp2, "2026-12-19T00:00:00+00:00", log=lambda *_: None)
    assert doc["test_source"]["source"] == "sharadar" and rec["test_source"]["survivor"] == "free"
    vmq = [m for m in doc["models"] if m["id"] == "vmq"][0]
    assert vmq["record"]["all"]["from"] >= "1997-01-31" and doc["coverage"][0][2] == 490, doc["coverage"][:2]
    old = {m["id"]: m for m in doc0["models"]}
    assert {m["id"] for m in doc["models"]} == set(old) - {"annprem"}     # no model leaves the scorecard without a word (the made-up names carry no report months)
    for m in doc["models"]:
        if m["id"] in B.NEEDS_DAILY:                                 # month-end prices can't rank on daily swings: the earlier record stays
            assert m["record"] == old[m["id"]]["record"], m["id"]
    assert full["rows"] == full0["rows"] and hist == hist0           # today's ranks and history stay on the asset picker's bank
    inp3 = synth_inputs()
    inp3["sharadar"] = {"now": ["S001"], "changes": [], "stocks": {"S001": sh["S001"]}}
    doc3, rec3, _, _ = B.build(inp3, "2026-12-19T00:00:00+00:00", log=lambda *_: None)
    assert doc3["test_source"]["source"] == "asset-picker"          # too few names: the old back test stays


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
