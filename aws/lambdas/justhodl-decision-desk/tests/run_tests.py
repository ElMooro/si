"""offline tests for justhodl-decision-desk (pure modules only, synthetic data, no network)."""
import math
import os
import random
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))

import dd_assets as A  # noqa: E402
import dd_build as B  # noqa: E402
import dd_context as C  # noqa: E402
import dd_math as M  # noqa: E402

TESTS = []


def test(fn):
    TESTS.append(fn)
    return fn


def world(seed=11, end="2026-11"):
    """a fake world: closes for every asset and sector, a combined-score history that partly signals the S&P 500's next
    3 months, regime verdict axes and history, FRED series."""
    rnd = random.Random(seed)
    ms = M.month_range("1990-01", end)
    closes, cs = {}, {}
    syms = ["risk:SPY", "risk:QQQ", "risk:EFA", "risk:EEM", "risk:BTCUSD", "ap:GCUSD", "ap:CLUSD", "ap:HGUSD", "ap:^GSPC", "ap:^NDX"] + \
           ["risk:" + s for s, _ in A.SECTORS]
    lead = [rnd.gauss(0, 1) for _ in ms]
    for sym in syms:
        lv, row = 100.0, {}
        for k, m in enumerate(ms):
            drift = 0.004 + (0.03 * lead[k - 1] if sym in ("risk:SPY", "ap:^GSPC") and k else 0.0)
            lv *= math.exp(drift + 0.04 * rnd.gauss(0, 1))
            row[m] = lv
        closes[sym] = row
    for sym, cid in (("risk:SPY", "SPY"), ("risk:QQQ", "QQQ"), ("risk:EFA", "EFA"), ("risk:EEM", "EEM"), ("ap:GCUSD", "GCUSD"),
                     ("ap:CLUSD", "CLUSD"), ("ap:HGUSD", "HGUSD"), ("risk:BTCUSD", "BTCUSD"), ("ust", "UST30Y")):
        cs[cid] = [[m, max(0.0, min(100.0, 50 + 18 * (lead[k] if cid == "SPY" else rnd.gauss(0, 1))))] for k, m in enumerate(ms) if m >= "1996-01"]
    for s, _ in A.SECTORS:
        cs[s] = [[m, 50 + 20 * rnd.gauss(0, 1)] for m in ms if m >= "2001-01"]
    fred = {}
    for sid, base, sd in (("DGS30", 6.0, 0.2), ("DGS10", 5.0, 0.2), ("TB3MS", 3.0, 0.1), ("DFII10", 2.0, 0.15), ("T10YIE", 2.2, 0.1),
                          ("T10Y3M", 1.5, 0.2), ("PCOPPUSDM", 5000, 200), ("DTWEXBGS", 100, 1.5), ("BAMLH0A0HYM2", 4.5, 0.3)):
        v, pts = base, []
        for m in ms:
            v = max(0.1, v + sd * rnd.gauss(0, 1) * 0.5)
            pts.append((m + "-15", v))
        fred[sid] = pts
    rv_months = [m for m in ms if m >= "1996-01"]
    rv_hist = {"months": rv_months, "axes": {ax: [rnd.gauss(0, 0.3) for _ in rv_months] for ax, _ in B.MACRO},
               "truth": {"spx": [closes["risk:SPY"][m] for m in rv_months]}, "truth_names": {"spx": "S&P 500"}}
    axes = []
    for ax, name in B.MACRO:
        axes.append({"id": ax, "call": "down", "label": "%s down" % name, "score": -0.3, "p_up": 40.0, "confidence": 60.0, "agreement": 80,
                     "verdict": "edge" if ax == "inflation" else "no edge", "month": end, "h": 3, "outcome": "x",
                     "train": {"hit": 60}, "test": {"hit": 58, "t": 2.5 if ax == "inflation" else 0.2},
                     "legs": [{"name": "leg one", "source": "FRED", "w": 2.0, "z": -0.4, "lean": "down", "pull": -0.8,
                               "train": {"t": 2.0, "n": 180}, "test": {"t": 2.4 if ax == "inflation" else 0.3, "n": 180}},
                              {"name": "leg two", "source": "regime board", "w": 0.0, "z": 0.1, "lean": "up", "pull": 0.0,
                               "train": {"t": 0.4, "n": 180}, "test": {"t": 0.1, "n": 180}}]})
    rv = {"as_of": "2026-11-30", "axes": axes, "headline": {"text": "Risk off. Disinflation.", "macro": "Disinflation with growth steady"},
          "engines": [{"engine": "Crisis score", "page": "/crisis-score.html", "read": "82, elevated", "lean": {"risk": "down"}, "as_of": "2026-11-30"}]}
    inp = {"rv": rv, "rv_hist": rv_hist, "closes": closes, "cs_hist": {"assets": cs}, "fred": fred}
    return inp


def built(seed=11):
    inp = world(seed)
    docs = {"data/vol-desk.json": {"now": {"vix": 25.0, "vix_pct": 85.0, "term": "BACKWARDATION", "skew": 140, "skew_pct": 80, "date": "2026-11-30"}},
            "data/yield-curve.json": {"calls_eligible": False, "decision": {"verb": "WAIT", "meaning": "abstain"}},
            "data/dollar-desk.json": {"dollar": {"dxy": {"last": 105.0, "state": "PUMPING", "chg": {"3M": 4.0}, "date": "2026-11-30"}}}}
    rows = C.rows(docs)
    ages = {"data/vol-desk.json": 10.0, "data/yield-curve.json": 500.0, "data/dollar-desk.json": 5.0}
    return B.build(inp, "2026-11", rows, ages, {"data/yield-curve.json": 96.0}, "2026-12-01T00:00:00+00:00"), rows


@test
def every_topic_is_built_with_engines_ranked_and_graded():
    (doc, hist, state), _ = built()
    ids = [t["id"] for t in doc["topics"]]
    assert ids[:7] == [a for a, _ in B.MACRO], ids
    assert "spy" in ids and "sectors" in ids and len(ids) == 17, ids
    for t in doc["topics"]:
        ranks = [r["rank"] for r in t["engines"]]
        assert ranks == list(range(1, len(ranks) + 1)), (t["id"], ranks)
        order = [(0 if r["w"] > 0 else 1, B.GRADE_ORDER.index(r["grade"])) for r in t["engines"]]
        assert order == sorted(order), (t["id"], order)
        assert t["grade"] in B.GRADE_ORDER


@test
def spy_is_first_among_markets_and_its_signal_is_found():
    (doc, _, _), _ = built()
    mk = [t for t in doc["topics"] if t["group"] == "Markets"]
    assert mk[0]["id"] == "spy"
    cs = next(r for r in mk[0]["engines"] if r["name"].startswith("Combined score"))
    assert cs["w"] > 0 and cs["grade"] in ("A", "B"), cs


@test
def weights_come_from_the_training_years_only():
    inp = world(5)
    P = A.shared_panel(inp)
    b1 = A.build_asset(A.ASSET["spy"], inp, P, "2026-11")
    inp2 = world(5)
    for m in list(inp2["closes"]["risk:SPY"]):
        if m >= "2011-06":
            inp2["closes"]["risk:SPY"][m] *= 1.0 + 0.3 * math.sin(int(m[:4]) + int(m[5:]))
    b2 = A.build_asset(A.ASSET["spy"], inp2, A.shared_panel(inp2), "2026-11")
    w1 = {g["id"]: g["w"] for g in b1["legs"]}
    w2 = {g["id"]: g["w"] for g in b2["legs"]}
    for k in ("cs", "rv_risk", "rv_credit"):
        assert w1[k] == w2[k], (k, w1[k], w2[k])


@test
def no_look_ahead_in_scores():
    inp = world(3)
    P = A.shared_panel(inp)
    full = A.build_asset(A.ASSET["gold"], inp, P, "2026-11")
    cut = world(3)
    for sym in cut["closes"]:
        cut["closes"][sym] = {m: v for m, v in cut["closes"][sym].items() if m <= "2015-06"}
    for k in cut["cs_hist"]["assets"]:
        cut["cs_hist"]["assets"][k] = [r for r in cut["cs_hist"]["assets"][k] if r[0] <= "2015-06"]
    for k in cut["fred"]:
        cut["fred"][k] = [p for p in cut["fred"][k] if p[0][:7] <= "2015-06"]
    part = A.build_asset(A.ASSET["gold"], cut, A.shared_panel(cut), "2015-06")
    for g1 in full["legs"]:
        g2 = next((g for g in part["legs"] if g["id"] == g1["id"]), None)
        if g2 is None:
            continue
        for m in ("2005-03", "2009-11", "2014-02"):
            if m in g1["z"] and m in g2["z"]:
                assert abs(g1["z"][m] - g2["z"][m]) < 1e-9, (g1["id"], m)


@test
def grades_follow_the_record():
    assert B.grade_tested(2.0, {"t": 2}, {"t": 2.3}) == "A"
    assert B.grade_tested(2.0, {"t": 2}, {"t": 1.2}) == "B"
    assert B.grade_tested(2.0, {"t": 2}, {"t": -0.5}) == "C"
    assert B.grade_tested(0.0, {"t": 0.3}, {"t": 2.5}) == "D"
    assert B.grade_tested(0.0, None, None) == "E"
    assert B.grade_context({"abstains": True}, False) == "E"
    assert B.grade_context({"own": {"verdict": "edge"}}, False) == "B"
    assert B.grade_context({"own": {"verdict": "edge"}}, True) == "F"


@test
def abstaining_and_stale_engines_are_shown_never_counted():
    (doc, _, _), rows = built()
    rates = next(t for t in doc["topics"] if t["id"] == "rates")
    yc = next(r for r in rates["engines"] if r["name"] == "Yield curve desk")
    assert yc["grade"] == "F" and yc["w"] == 0 and yc["abstains"], yc
    for t in doc["topics"]:
        for r in t["engines"]:
            if r["kind"] == "context":
                assert r["w"] == 0 and r["pull"] == 0, r


@test
def macro_topics_are_the_regime_verdicts_calls():
    (doc, _, _), _ = built()
    infl = next(t for t in doc["topics"] if t["id"] == "inflation")
    assert infl["label"] == "Inflation down" and infl["grade"] == "A" and infl["verdict"] == "edge"
    leg = next(r for r in infl["engines"] if r["name"] == "leg one")
    assert leg["grade"] == "A" and leg["rank"] == 1
    risk = next(t for t in doc["topics"] if t["id"] == "risk")
    assert any(r["name"] == "Crisis score" and r["lean"] == "down" for r in risk["engines"])
    spy = next(t for t in doc["topics"] if t["id"] == "spy")
    assert any(r["name"] == "Crisis score" for r in spy["engines"]), "risk-leaning engines also speak to US stocks"


@test
def conclusion_names_a_stance_and_lists_markets():
    (doc, _, _), _ = built()
    c = doc["conclusion"]
    assert c["stance"] in ("Offensive", "Defensive", "Cautious", "Balanced", "Balanced, leaning in")
    assert c["text"].startswith(c["stance"])
    assert len(c["reward_risk"]) == 9
    for f in c["favor"]:
        assert f["id"] in A.ASSET


@test
def history_runs_from_1996_with_every_topic():
    (_, hist, _), _ = built()
    assert hist["months"][0] == "1996-01"
    for k in ("spy", "gold", "bonds", "risk", "inflation"):
        assert k in hist["topics"] and len(hist["topics"][k]) == len(hist["months"]), k
    assert len(hist["sector_lead"]) == len(hist["months"])


@test
def bond_levels_follow_the_yield():
    ys = {"2000-01": 6.0, "2000-02": 5.0, "2000-03": 5.0}
    lv = A.bond_levels(ys)
    assert lv["2000-02"] > lv["2000-01"] * 1.15, lv
    assert abs(lv["2000-03"] / lv["2000-02"] - (1 + 5.0 / 1200)) < 1e-9


@test
def splice_joins_sources_at_their_meeting_month():
    inp = {"closes": {"risk:QQQ": {"1999-03": 100.0, "1999-04": 110.0}, "ap:^NDX": {"1999-01": 1800.0, "1999-02": 1900.0, "1999-03": 2000.0}}}
    px = A._closes(inp, A.ASSET["qqq"])
    assert abs(px["1999-02"] - 95.0) < 1e-9 and px["1999-04"] == 110.0, px


@test
def brain_rules_feed_each_topic_as_a_graded_context_engine():
    """his brain notes, as the brain check's tested rules (derived fields only), one context row per topic that never moves a call"""
    bt = {"US stocks": [{"key": "a", "idea": "Spreads widening come before falls", "verdict": "held", "dir": -1, "target": "spx_dd12",
                         "on_now": True, "strength": 1.2, "events": 8, "p_shift": 0.02},
                        {"key": "b", "idea": "Cheap stocks do well", "verdict": "chance", "dir": 1, "target": "spx_12m", "on_now": True}],
          "Growth": [{"key": "c", "idea": "Curve inversion comes before recessions", "verdict": "held_thin", "dir": 1, "target": "rec12",
                      "on_now": False, "strength": 0.8}],
          "Dollar": [{"key": "d", "idea": "Euro rises when", "verdict": "held", "dir": 1, "target": "eur_3m", "on_now": True, "strength": 1}],
          "Other": [{"key": "e", "verdict": "held", "dir": 1, "target": "x"}]}
    rs = [r for r in C.rows({"data/brain-check.json": {"by_topic": bt}}) if r["engine"] == "Brain notes"]
    by = {list(r["lean"])[0]: r for r in rs}
    assert set(by) == {"spy", "growth", "dollar"}, by
    assert by["spy"]["lean"]["spy"] == "down" and by["spy"]["own"]["verdict"] == "edge" and "1 rule" in by["spy"]["read"], by["spy"]
    assert by["growth"]["lean"]["growth"] == "flat" and by["growth"]["own"]["verdict"] == "weak edge", by["growth"]
    assert by["dollar"]["lean"]["dollar"] == "down", by["dollar"]  # the euro up is the dollar down
    assert all(len(r["read"]) <= 200 for r in rs)
    assert "data/brain-check.json" in C.KEYS


@test
def a_call_counts_only_when_it_beats_the_plain_way_of_holding_less():
    rt = {"hit": 55.1, "best_guess": 75.1, "t": -0.47, "ic": -0.06, "avg_when_down": 4.05, "avg_all": 3.03}
    tm = {"rule": {"worst": -9.9}, "even": {"worst": -12.0}, "sharpe_rule": 1.2, "sharpe_hold": 0.87}
    assert A.verdict(rt, tm) == "no edge"                              # the S&P 500 did better after its down calls
    ok = dict(rt, ic=0.1, t=0.8, avg_when_down=-0.11)
    assert A.verdict(ok, tm) == "cuts risk"
    assert A.verdict(ok, dict(tm, sharpe_rule=0.9)) == "no edge"       # no better than half a position held all the time
    assert A.verdict(ok, dict(tm, even={"worst": -9.0})) == "no edge"
    assert A.verdict(dict(ok, t=1.4), dict(tm, sharpe_rule=0.9)) == "weak edge"
    assert B.asset_label("down", "D", 0.4).startswith("Leans down") and B.asset_label("down", "C", 0.6) == "Hold less than usual"
    assert B.asset_label("down", "C", 0.4) == "Reduce" and B.asset_label("up", "A", 0.7) == "Favor"


@test
def a_lean_without_an_edge_moves_no_conclusion():
    def t(i, g, c, grp="Markets"):
        return {"id": i, "name": i, "short": i, "group": grp, "call": c, "grade": g, "counted": g in B.COUNTED, "score": -0.3, "label": "Risk off"}
    c = B.conclusion([t("risk", "D", "down", "Macro"), t("spy", "D", "down"), t("bonds", "B", "up"), t("gold", "C", "down"), t("oil", "D", "down")], {})
    assert c["stance"] == "No tested call on stocks" and [x["id"] for x in c["favor"]] == ["bonds"] and [x["id"] for x in c["avoid"]] == ["gold"]
    assert {x["id"] for x in c["leans"]} == {"risk", "spy", "oil"} and [x["id"] for x in c["trusted"]] == ["bonds"]
    c = B.conclusion([t("risk", "B", "down", "Macro"), t("spy", "C", "down")], {})
    assert c["stance"] == "Defensive"


@test
def signs_their_own_test_found_inverted_lean_no_way():
    rs = C.rows({"data/crypto-exchange-flows.json": {"interpretation": "BTC", "regime": "HEAVY ACCUMULATION", "btc": {"event_study": {"verdict": "INVERTED"}}},
                 "data/crypto-liquidity.json": {"regime": "DRY-POWDER LOADED", "liquidity_score": 90, "forecast_supported": False},
                 "data/eia-energy.json": {"oil_markets": {"W": {"name": "WTI Crude ($/bbl)", "data": {"value": 77.7, "yoy": 36.0, "period": "2026-12-15"}}}},
                 "data/fx-decomposition.json": {"usd_state": "USD_FIRM"}})
    by = {r["doc"]: r for r in rs}
    assert by["data/crypto-exchange-flows.json"]["lean"] == {"btc": "flat"} and by["data/crypto-liquidity.json"]["lean"] == {"btc": "flat"}
    assert "77.70" in by["data/eia-energy.json"]["read"] and by["data/fx-decomposition.json"]["lean"]["dollar"] == "up"


@test
def the_month_end_trade_leans_only_in_the_last_days_and_after_a_wide_gap():
    def rows(**k):
        rd = dict({"date": "2026-12-31", "read_on": "2026-12-23", "gap": 1.1, "side": "middle", "sessions_left": 5, "final": True}, **k)
        return [r for r in C.rows({"data/flow-dates.json": {"now": {"reading": rd}}}) if r["doc"] == "data/flow-dates.json"]
    assert rows()[0]["lean"] == {"spy": "flat", "bonds": "flat"} and "+1.1 points" in rows()[0]["read"]
    assert rows(side="lagged", gap=-4.0)[0]["lean"] == {"spy": "up", "bonds": "down"} and rows(side="led", gap=5.0)[0]["lean"]["spy"] == "down"
    assert rows(sessions_left=12, final=False) == [] and "data/flow-dates.json" in C.KEYS


@test
def the_chance_of_a_fall_is_said_with_and_without_his_lists():
    d = {}
    assert B.fall_odds(d, None, "decisions", -0.4, lambda *a, **k: None) is None and d == {}
    t = B.fall_odds(d, {}, "decisions", -0.4, lambda *a, **k: {"odds": 0.37, "own_odds": 0.351, "usual": 0.222})
    assert d["fall"] is t and "37% of days like today. Without them it was 35%, and the usual is 22%." in t["text"]


def main():
    ok = 0
    for fn in TESTS:
        try:
            fn()
            ok += 1
            print("ok  ", fn.__name__)
        except AssertionError as e:
            print("FAIL", fn.__name__, str(e)[:400])
        except Exception as e:  # noqa: BLE001
            print("ERROR", fn.__name__, type(e).__name__, str(e)[:400])
    print("%d tests passed of %d" % (ok, len(TESTS)))
    sys.exit(0 if ok == len(TESTS) else 1)


if __name__ == "__main__":
    main()
