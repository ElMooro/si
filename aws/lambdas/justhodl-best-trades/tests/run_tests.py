"""Offline tests for justhodl-best-trades: the rule, the record and a whole run on made-up documents (no network, no AWS)."""
import json
import math
import os
import random
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [os.path.join(HERE, "..", "source"), os.path.join(HERE, "..", "..", "..", "shared")]
import bt_build as B  # noqa: E402
import bt_core as C  # noqa: E402
import lambda_function as LF  # noqa: E402

TESTS = []


def test(fn):
    TESTS.append(fn)
    return fn


def near(a, b, e=1e-9):
    assert abs(a - b) < e, (a, b)


MS = C.months("2000-01", "2003-12")


def book(lists, rets, risk=None, cash=0.002, trade=None):
    return C.Book(lists, rets, {m: cash for m in MS}, risk or {}, trade)


@test
def months_and_returns():
    assert C.nxt("1999-12") == "2000-01" and C.nxt("2000-01", -1) == "1999-12"
    r = C.rets_of({"2000-01": 100.0, "2000-02": 110.0, "2000-04": 121.0})
    assert list(r) == ["2000-02"]                       # a gap is not a one-month return
    near(r["2000-02"], 0.10)
    assert C.splice({"2000-03": 0.5}, {"2000-02": 0.1, "2000-03": 0.2, "2000-04": 0.3}) == {"2000-02": 0.1, "2000-03": 0.5}


@test
def two_from_each_list_no_name_twice_and_never_the_benchmark():
    flat = {s: {m: 0.01 for m in MS} for s in "A B C D E F G SPY XLRE VNQ".split()}
    b = book({"2000-01": {"vmq": ["A", "B", "C"], "etf": ["SPY", "A", "C", "D"], "asset": ["VNQ", "E"], "theme": ["XLRE", "F", "G"]}}, flat)
    got = C.take(b, "2000-01", 2)
    assert [(s, k) for s, k, _, _ in got] == [("A", "vmq"), ("B", "vmq"), ("C", "etf"), ("D", "etf"), ("VNQ", "asset"), ("E", "asset"), ("F", "theme"), ("G", "theme")]
    assert got[0][3] == ["vmq", "etf"]                  # also wanted by the ETF list
    assert got[4][3] == ["asset", "theme"]              # XLRE and VNQ hold the same thing
    b.rets["B"] = {}                                    # no price: the next name of the list takes the place
    assert [s for s, k, _, _ in C.take(b, "2000-01", 2) if k == "vmq"] == ["A", "C"]


@test
def the_portfolio_adds_up_with_costs_and_waits_in_bills():
    r = {"A": {m: 0.02 for m in MS}, "B": {m: 0.04 for m in MS}}
    lists = {m: {"vmq": ["A", "B"]} for m in MS}
    rs, picks, turn = C.simulate(book(lists, r), MS[:3], {"select": "top2", "weight": "eq", "gate": "cash"}, cost=0.001)
    near(rs["2000-02"], 0.03 - 0.001)                   # first buy pays for one side
    near(rs["2000-03"], 0.03)
    rs, _, _ = C.simulate(book(lists, r, risk={"2000-01": -0.1, "2000-02": -0.05}), MS[:3], {"select": "top2", "weight": "eq", "gate": "cash"}, cost=0.0)
    near(rs["2000-02"], 0.002)                          # at -0.10 the rule waits in bills
    near(rs["2000-03"], 0.03)


@test
def nothing_after_the_signal_month_changes_the_picks():
    rnd = random.Random(1)
    r = {s: {m: rnd.gauss(0.01, 0.05) for m in MS} for s in "ABCDEFGH"}
    lists = {m: {"vmq": list("ABCD"), "etf": list("EFGH")} for m in MS}
    b = book(lists, r)
    m = "2002-06"
    v0, lm0 = b.vol("A", m), C.list_means(b, MS[:40])[m]
    r2 = {s: {k: (x if k <= m else 9.9) for k, x in d.items()} for s, d in r.items()}
    b2 = book(lists, r2)
    near(v0, b2.vol("A", m))
    lm1 = C.list_means(b2, MS[:40])[m]
    for k in C.LISTS:
        near(lm0[k], lm1[k])


@test
def statistics_match_hand_results():
    rs = {m: (0.10 if i % 2 else -0.05) for i, m in enumerate(MS[:24])}
    s = C.stats(rs)
    near(s["cagr"], round((1.10 * 0.95) ** 6 - 1, 4))
    near(s["mdd"], -0.05, 1e-6)
    b = {m: v / 2 for m, v in rs.items()}
    v = C.versus(rs, b, lambda m: 0.0)
    near(v["beta"], 2.0, 1e-9)
    near(v["alpha"], 0.0, 1e-4)
    assert C.quantile([1, 2, 3, 4, 5], 0.5) == 3 and C.years(rs, b)[0][3] == 12


@test
def bad_case_good_case_and_reward_grow_with_the_swing():
    out = {"lists": {"vmq": {"exp_z": 0.3}}, "z": {10: -1.0, 90: 1.6}}
    calm, wild = C.band(out, "vmq", 0.10, 0.01), C.band(out, "vmq", 0.40, 0.01)
    near(calm["exp"], 0.025)
    near(calm["bad"], -0.04)
    assert wild["bad"] < calm["bad"] < 0 < calm["exp"] < calm["good"] and calm["rr"] > wild["rr"]


@test
def a_method_may_pick_only_when_it_beat_its_own_group_after_2010():
    assert C.may_pick({"late": {"picks": {"cagr": 0.12}, "group": {"cagr": 0.11}}})
    assert not C.may_pick({"late": {"picks": {"cagr": 0.10}, "group": {"cagr": 0.11}}}) and not C.may_pick({})
    good, bad = {"late": {"picks": {"cagr": 0.12}, "group": {"cagr": 0.11}}}, {"late": {"picks": {"cagr": 0.10}, "group": {"cagr": 0.11}}}
    assert C.may_pick(good, good, good) and not C.may_pick(good, bad) and not C.may_pick(good, good, bad)


@test
def a_list_carried_by_one_coin_or_by_the_same_fund_twice_does_not_pass():
    ms = C.months("2011-01", "2014-12")
    cash = {m: 0.0 for m in ms}
    rets = {"BTCUSD": {m: 0.2 for m in ms}, "GLD": {m: 0.0 for m in ms}, "IAU": {m: 0.0 for m in ms}, "UUP": {m: -0.01 for m in ms}}
    b = C.Book({m: {"asset": ["BTCUSD", "GLD", "IAU", "UUP"]} for m in ms}, rets, cash, {})
    grp = {m: 0.005 for m in ms}
    a, _ = C.list_record(b, ms[:-1], "asset", grp)
    n, rs = C.list_record(b, ms[:-1], "asset", grp, coins=False)
    assert C.ahead(a) and not C.ahead(n)
    assert abs(rs["2012-05"] + 0.005) < 1e-9        # GLD once (0%) and UUP (-1%), not GLD, IAU and UUP


@test
def the_market_banner_follows_the_tested_switch_only():
    inp = {"rv": {"headline": {"risk": "Risk off", "risk_score": -0.3}}, "cs": {"spx": {"score": 80, "read": "buy"}},
           "dd": {"conclusion": {"stance": "Defensive", "stance_text": "hold less"}},
           "bc": {"macro": {"gate": {"open": False, "pass": 11, "of": 17}}, "screener": {"lean": {"market": {"score": 65.6, "threshold": 40, "on": True}}}}}
    m = B.market(inp)
    assert m["action"] == "wait" and [r["lean"] for r in m["reads"]] == ["wait", "wait", "wait", "buy", "buy"] and m["wait_count"] == 3
    inp["rv"]["headline"]["risk_score"] = -0.05
    assert B.market(inp)["action"] == "buy"
    inp["rv"]["headline"].update({"risk_score": -0.14, "by": {"on": 9, "of": 28, "more": 5, "since": "2026-11-20", "state": "off"}})
    m = B.market(inp)
    assert m["action"] == "wait" and m["by"]["more"] == 5 and m["reads"][0]["page"] == "/risk-on-off.html" and "9 of 28" in m["reads"][0]["note"]


def fake():
    """documents shaped like the published ones, on made-up prices."""
    rnd = random.Random(5)
    end = "2026-11"
    ms = C.months("1995-01", end)
    px, docs = {}, {}
    stocks = ["S%02d" % i for i in range(30)]
    funds = ["XLV", "XLP", "SCHD", "USMV", "XLK", "XLE", "DBC", "SHY", "IEF", "VNQ", "TLT", "GLD", "UUP", "EWG", "SPY", "CIBR", "XBI", "ITA", "PHO", "IBIT"]
    for i, s in enumerate(stocks + funds + ["DX-Y.NYB", "^GDAXI", "GCUSD"]):
        c, d = 50.0, {}
        for m in ms:
            c *= max(0.5, 1 + rnd.gauss(0.008, 0.03 + 0.001 * i))
            d[m] = round(c, 4)
        px[s] = d
    ret = lambda s, m, n=1: (px[s][C.nxt(m, n)] / px[s][m] - 1) if C.nxt(m, n) in px[s] else None
    sig = C.months("1996-01", end)
    mt = []
    for m in sig:
        t = rnd.sample(stocks, 10)
        mt.append([m + "-28", [[x, 0.9, ret(x, m), ret(x, m, 3)] for x in t], 0.01 if m < end else None, 30])
    docs["data/pick-models/monthly-top.json"] = {"rows": mt}
    docs["data/pick-models.json"] = {"as_of": "2026-12-18", "stocks": [{"t": s, "name": "Name " + s, "vmq": 100 - i, "rank": i + 1, "p": {"resmom": 90, "qmj": 40},
                                     "v": {"ey": 0.06, "bp": 0.5, "mom": 0.2}, "traps": ["altman"] if i == 1 else []} for i, s in enumerate(stocks[:12])]}
    ef, ac = ["XLV", "XLP", "SCHD", "USMV", "XLK", "XLE"], ["DX-Y.NYB", "VNQ", "SHY", "DBC", "IEF", "TLT"]
    rb = C.months("2001-01", "2026-10")
    g = 1.0
    cv = []
    for m in rb:
        g *= 1.005
        cv.append([C.nxt(m), g * 1.1, g, g])
    docs["data/regime-board/history.json"] = {"top": [{"m": m, "top": {"etfs": rnd.sample(ef, 5), "assets": rnd.sample(ac, 5)}} for m in rb], "curves": {"etfs": cv, "assets": cv}}
    row = lambda s, gr, i: {"s": s, "n": s + " fund", "g": gr, "hold": 1, "score": 0.2 - i / 100, "x": 0.01, "tot": 0.012, "p10": -0.04, "hit": 0.6, "rec": {"picked": 40, "beat_bills": 0.4 if i else 0.7}}
    docs["data/regime-board/picks.json"] = {"as_of": "2026-12", "rows": [row(s, "etfs", i) for i, s in enumerate(ef)] + [row(s, "assets", i) for i, s in enumerate(ac)]}
    th = {"cyber": "CIBR", "bio": "XBI", "defense": "ITA", "water": "PHO", "semis": "XLK", "oil": "XLE", "coin": "IBIT"}
    lines = {k: [[m, px[v][m], 0] for m in ms] for k, v in th.items()}
    docs["data/theme-heat/history.json"] = {"themes": {k: {"name": k, "kind": "theme", "line": lines[k]} for k in th}, "record": {"picks": [[m, rnd.sample(list(th), 5)] for m in C.months("1996-01", "2026-10")]}}
    docs["data/theme-heat.json"] = {"as_of": "2026-12-21", "themes": [{"id": k, "name": k.title(), "kind": "theme", "line": v, "pillars": {"momentum": 100 - 9 * i, "attention": 50, "inflows": 10},
                                    "rel": {"m6": 20.0}, "ret": {}, "volume_surge_pct": 30.0, "flows": {"w20": -2e8}} for i, (k, v) in enumerate(th.items())]}
    cs = ["SPY", "^GDAXI", "GCUSD", "DX-Y.NYB", "XLV", "XLP", "TLT", "VNQ", "DBC", "XLE", "XLK", "UST10Y", "FX:EURUSD"]
    docs["data/combined-score/history.json"] = {"assets": {s: [[m, rnd.uniform(0, 100)] for m in sig] for s in cs}}
    docs["data/combined-score.json"] = {"as_of": "2026-12-21", "spx": {"score": 28.5, "read": "sell"}, "board": [
        {"id": s, "n": s, "score": 90 - 5 * i, "read": "buy" if i < 3 else "hold", "chg_1y": 10, "parts": [{"t": "tsm", "c": 0.2}, {"t": "carry", "c": 0.1}]} for i, s in enumerate(cs)]}
    months = C.months("1996-01", "2026-12")
    docs["data/regime-verdict/history.json"] = {"months": months, "axes": {"risk": [round(math.sin(i / 7) * 0.4, 3) for i in range(len(months) - 2)] + [-0.3, -0.3]}}
    docs["data/regime-verdict.json"] = {"as_of": "2026-12-18", "headline": {"risk": "Risk off", "risk_score": -0.3}}
    docs["data/sell-signals.json"] = {"rows": [{"t": "S00", "v": "Sell", "why": "Cut", "d0": "2026-12-18", "lv": {"ma200": 40}}]}
    docs["data/earnings.json"] = {"upcoming": [{"t": "S01", "date": "2026-12-28"}]}
    docs["data/buy-check/screener.json"] = {"rows": [{"sym": "XLV", "ok": {"own": True, "sector": False, "flows": None}}]}
    return docs, px


def rehearse(docs, px, event=None):
    store = {}

    def gj(client, key):
        if key in store:
            return json.loads(json.dumps(store[key]))
        if key in docs:
            return docs[key]
        if key.startswith("risk-engine-bank/"):
            from urllib.parse import unquote
            s = unquote(key.split("/")[-1][:-len(".json.gz")])
            return {"rows": [[m + "-28", v] for m, v in px[s].items()]} if s in px else None
        return None
    LF.get_json, LF.s3, LF.secret = gj, (lambda: None), (lambda *a: "k")
    LF.put_json = lambda c, k, o, max_age=0: (store.__setitem__(k, json.loads(json.dumps(o, allow_nan=False))), 1)[1]
    LF.bills = lambda k: {m: 3.0 for m in C.months("1995-01", "2026-11")}
    LF.daily = lambda t: (t, [["2026-12-%02d" % d, 50.0 + d] for d in range(1, 19)])
    return LF.run(event or {}, log=lambda *_: None), store


@test
def a_whole_run_publishes_the_page_the_history_and_the_dated_picks():
    docs, px = fake()
    st, w = rehearse(docs, px)
    d = w["data/best-trades.json"]
    assert st["ok"] and d["benchmark"]["t"] == "SPY" and d["market"]["action"] == "wait" and d["held"]["position"] == "cash"
    ps = d["picks"]
    assert len(ps) == 10 and len({p["t"] for p in ps}) == 10 and "SPY" not in [p["t"] for p in ps]
    act = w["data/best-trades.json"]["record"]["active"] if "data/best-trades.json" in w else None
    assert {p["list"] for p in ps} <= set(C.LISTS) and [p["rank"] for p in ps] == list(range(1, len(ps) + 1)) and (act is None or {p["list"] for p in ps} == set(act))
    assert [p["reward_risk"] for p in ps] == sorted([p["reward_risk"] for p in ps], reverse=True)
    for p in ps:
        assert p["why"] and p["sell_rule"].startswith("Sell at the month end when") and p["bad_3m"] < 0 < p["good_3m"] and not p["t"].startswith(("^", "T:")), p
        near(p["stop"], round(p["px"] * 0.85, 2))
    by = {p["t"]: p for p in ps}
    assert by["S00"]["sell_signal"]["v"] == "Sell" and any("sell it" in x for x in by["S00"]["against"])
    assert by["S01"]["earnings"] == "2026-12-28" and any("money trouble" in x for x in by["S01"]["against"])
    assert "UUP" in by or "EWG" in by                    # an index is bought through its fund
    assert len(d["record"]["grid"]) == len(C.RULES) == 36 and d["methods"][0]["id"] == "vmq"
    h = w["data/best-trades/history.json"]
    assert h["curve"][0][0] == "1996-02" and h["curve"][-1][0] == "2026-11" and h["yoy"][0][0] == "1997-02" and len(h["picks"]) == 370
    key = [k for k in w if k.startswith("data/best-trades/picks/20")][0]
    q = w[key]
    assert q["schema"] == "best-trades-picks.v1" and q["market"]["position"] == "cash" and len(q["picks"]) == 10
    assert set(q["picks"][0]) == {"rank", "t", "name", "asset_class", "list", "source_engine", "side", "px", "px_date", "stop", "exp_3m", "bad_3m",
                                  "good_3m", "reward_risk", "weight", "sell_rule"}
    assert w["data/best-trades/picks/index.json"]["days"][0]["t"] == [p["t"] for p in ps]


@test
def a_day_already_published_is_never_rewritten():
    docs, px = fake()
    _, w = rehearse(docs, px)
    key = [k for k in w if k.startswith("data/best-trades/picks/20")][0]
    first = json.dumps(w[key])
    docs[key] = dict(w[key], generated_at="earlier")
    docs["data/best-trades/picks/index.json"] = {"schema": "best-trades-index.v1", "days": [{"date": key[-15:-5], "t": ["OLD"]}]}
    _, w2 = rehearse(docs, px)
    assert key not in w2 and w2["data/best-trades.json"]["recent_days"][0]["t"] == ["OLD"] and first
    _, w3 = rehearse(docs, px, {"rewrite": True})
    assert key in w3


@test
def it_refuses_to_publish_without_its_inputs():
    docs, px = fake()
    del docs["data/regime-verdict.json"]
    try:
        rehearse(docs, px)
    except RuntimeError as e:
        assert "regime-verdict" in str(e)
    else:
        raise AssertionError("published without the market regime")


@test
def a_pick_in_a_badly_scored_industry_is_told_and_nothing_else_changes():
    import boom_signs_read as Q
    d = {"industries": [["Steel", 91, 88], ["Gold", 3, 21], ["Silver", 1, 39]], "t": {"AAA": 0, "BBB": 1}, "funds": {"GDX": [1, 2]}, "test": {"since": {"gap": -0.021, "t": -2.4}}}
    assert Q.of(d, "AAA") == {"industry": "Steel", "score": 91, "was": 88, "read": "boom"} and Q.warning(d, "AAA") is None
    assert Q.warning(d, "BBB") == "Its industry, Gold, has some of the worst signs of all (3 of 100). Since 2011 stocks of such industries did 2.1 points worse over six months."
    assert Q.of(d, "GDX")["score"] == 2 and Q.of(d, "ZZZ") is None and Q.of(None, "AAA") is None
    d["test"]["since"]["t"] = -1.2
    assert Q.warning(d, "BBB").endswith("(3 of 100).")          # luck is not told as a fact
    rows = B.attach([{"t": t, "list": "vmq", "against": []} for t in ("AAA", "BBB", "ZZZ")], {"signs": {t: {"read": Q.of(d, t), "against": Q.warning(d, t)} for t in ("AAA", "BBB")}})
    assert [len(r["against"]) for r in rows] == [0, 1, 0] and "industry_signs" not in rows[2] and rows[0]["industry_signs"]["score"] == 91

    class S3:
        def get_object(self, Bucket, Key):
            import io
            assert Key == Q.KEY
            return {"Body": io.BytesIO(json.dumps(dict(d, generated_at=self.at)).encode())}
    from datetime import datetime, timezone
    c, now = S3(), datetime(2026, 12, 30, tzinfo=timezone.utc)
    c.at = "2026-12-29T12:00:00Z"
    assert Q.load(c, now=now)
    c.at = "2026-12-20T12:00:00Z"
    assert Q.load(c, now=now) is None and Q.load(None, now=now) is None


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
