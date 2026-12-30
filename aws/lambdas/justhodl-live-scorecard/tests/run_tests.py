"""offline tests for justhodl-live-scorecard (pure modules, and the whole handler against an in-memory bucket; no network)."""
import copy
import gzip
import io
import json
import os
import sys
from datetime import date, datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, "..", "..", "..", ".."))
sys.path.insert(0, os.path.join(ROOT, "aws", "shared"))
sys.path.insert(0, os.path.join(HERE, "..", "source"))

import price_bank as PB  # noqa: E402
import ls_build as B  # noqa: E402
import ls_core as K  # noqa: E402
import ls_sources as S  # noqa: E402
import lambda_function as L  # noqa: E402

TESTS = []


def test(fn):
    TESTS.append(fn)
    return fn


def close(a, b, tol=1e-6):
    assert a is not None and abs(a - b) <= tol, (a, b)


CAL = ["2026-12-17", "2026-12-18", "2026-12-21", "2026-12-22", "2026-12-23", "2026-12-24", "2026-12-28", "2026-12-29", "2026-12-30", "2026-12-31"]


def ser(vals):
    return {"tr": list(vals), "p": list(vals), "problem": None}


def world():
    return {"SPY": ser([100, 101, 102, 100, 101, 102, 103, 104, 105, 106]), K.BILLS: ser([100 + i * .01 for i in range(10)]),
            "AAA": ser([10, 10, 10, 10, 11, 12, 12, 12, 12, 13]), "BBB": ser([50, 50, 50, 50, 49, 48, 47, 46, 45, 44]),
            "CCC": ser([20, 20, 20, 20, 21, None, None, None, None, None])}


def part(pid, t, sources):
    return {"id": pid, "day": t[:10], "logged_at": t, "sources": sources, "n_calls": 0}


def calls(side, *ks, **kw):
    return {"status": "read" if ks else "empty", "calls": [dict({"k": k, "s": side, "r": i + 1}, **kw) for i, k in enumerate(ks)]}


KN = {"b": "buy", "s": "sell", "t": "timing", "w": "book", "m": "macro"}


@test
def a_call_starts_at_the_first_close_after_it_was_logged():
    # logged after the Dec 21 close -> Dec 22; logged before the Dec 22 open -> also Dec 22; one minute before the close -> that close
    assert CAL[K.first_after(CAL, "2026-12-21T22:30:00+00:00")] == "2026-12-22"
    assert CAL[K.first_after(CAL, "2026-12-22T13:10:00+00:00")] == "2026-12-22"
    assert CAL[K.first_after(CAL, "2026-12-22T20:59:00+00:00")] == "2026-12-22"
    assert CAL[K.first_after(CAL, "2026-12-22T21:00:00+00:00")] == "2026-12-23"
    assert CAL[K.first_after(CAL, "2026-12-25T13:10:00+00:00")] == "2026-12-28"
    assert K.first_after(CAL, "2026-12-31T22:00:00+00:00") == len(CAL)


@test
def buys_and_sells_are_right_against_the_index():
    st = K.new_state("x")
    K.apply_part(st, part("1", "2026-12-21T22:30:00+00:00", {"b": calls("buy", "AAA", "BBB", "SPY"), "s": calls("sell", "BBB", "AAA", "SPY")}), KN)
    K.grade_episodes(st, CAL, world())
    e = {(x["q"], x["k"]): x for x in st["eps"]}
    a = e[("b", "AAA")]
    assert a["e"] == "2026-12-22" and a["x"] == "2026-12-31"
    close(a["ret"], 13 / 10 - 1), close(a["ben"], 106 / 100 - 1)
    assert a["ok"] == 1 and e[("b", "BBB")]["ok"] == 0 and e[("s", "BBB")]["ok"] == 1 and e[("s", "AAA")]["ok"] == 0
    close(e[("b", "SPY")]["ben"], 100.09 / 100.03 - 1)          # the index itself is compared with bills
    assert e[("b", "SPY")]["ok"] == 1 and e[("s", "SPY")]["ok"] == 0


@test
def a_call_ends_at_the_close_after_its_engine_dropped_it_and_is_reopened_as_a_new_one():
    st = K.new_state("x")
    K.apply_part(st, part("1", "2026-12-21T22:30:00+00:00", {"b": calls("buy", "AAA", "BBB")}), KN)
    o, c, _ = K.apply_part(st, part("2", "2026-12-24T13:10:00+00:00", {"b": calls("buy", "BBB")}), KN)
    assert not o and [x["k"] for x in c] == ["AAA"]
    K.apply_part(st, part("3", "2026-12-29T13:10:00+00:00", {"b": calls("buy", "BBB", "AAA")}), KN)
    K.grade_episodes(st, CAL, world())
    a = [x for x in st["eps"] if x["k"] == "AAA"]
    assert len(a) == 2 and a[0]["x"] == "2026-12-24" and a[0]["done"] == 1 and a[1]["e"] == "2026-12-29"
    close(a[0]["ret"], .2), close(a[1]["ret"], 13 / 12 - 1)


@test
def dropped_before_the_first_close_is_never_a_position():
    st = K.new_state("x")
    K.apply_part(st, part("1", "2026-12-21T22:30:00+00:00", {"b": calls("buy", "AAA")}), KN)
    K.apply_part(st, part("2", "2026-12-22T13:10:00+00:00", {"b": calls("buy")}), KN)
    K.grade_episodes(st, CAL, world())
    assert st["eps"][0].get("wd") == 1 and "ret" not in st["eps"][0]
    r = K.score_source("b", {"kind": "buy", "name": "b", "family": "f", "page": "/"}, st, CAL, None)
    assert r["calls"] == 0 and r["withdrawn"] == 1


@test
def a_fault_found_later_is_added_to_the_log_and_the_logged_calls_stay():
    st = K.new_state("2026-12-21T22:30:00+00:00")
    src = lambda ks: {"sell_now": {"status": "read", "calls": [{"k": k, "s": "sell"} for k in ks]}}  # noqa: E731
    kinds = {"sell_now": "sell"}
    K.apply_part(st, {"id": "2026-12-21-1", "day": "2026-12-21", "logged_at": "2026-12-21T22:30:00+00:00", "sources": src(["NOKUSD=X", "AAA"])}, kinds)
    fix = [{"id": "a", "part": "2026-12-21-1", "found": "2026-12-22", "lists": ["sell_now"], "text": "mixed up"}]
    K.apply_part(st, {"id": "2026-12-22-1", "day": "2026-12-22", "logged_at": "2026-12-22T13:20:00+00:00", "sources": src(["AAA"]), "corrections": fix}, kinds)
    cal = ["2026-12-18", "2026-12-21", "2026-12-22"]
    K.grade_episodes(st, cal, {"SPY": {"tr": [1, 1, 1], "p": [1, 1, 1]}, K.BILLS: {"tr": [1, 1, 1], "p": [1, 1, 1]}, "AAA": {"tr": [1, 1, 1], "p": [1, 1, 1]}})
    c = B.corrections(st)[0]
    assert c["calls"] == 2 and c["withdrawn"] == 1 and c["in_part"] == "2026-12-22-1" and c["day"] == "2026-12-21" and c["lists"] == ["Sell signals: sell"], c
    assert [e["k"] for e in st["eps"]] == ["NOKUSD=X", "AAA"]
    import ls_corrections as C
    assert C.pending({x["id"] for x in C.CORRECTIONS}) == [] and all(set(x["lists"]) <= set(S.META) and "\u2014" not in x["text"] for x in C.CORRECTIONS)


@test
def the_stock_named_bill_is_not_treasury_bills():
    st = K.new_state("2026-12-21T22:30:00+00:00")
    K.apply_part(st, {"id": "2026-12-21-1", "day": "2026-12-21", "logged_at": "2026-12-21T22:30:00+00:00",
                      "sources": {"sell_now": {"status": "read", "calls": [{"k": "BILL", "s": "sell"}]}}}, {"sell_now": "sell"})
    cal = ["2026-12-21", "2026-12-22", "2026-12-23"]
    px = {"SPY": {"tr": [1, 1, 1], "p": [1, 1, 1]}, "BILL": {"tr": [1, 1, 0.9], "p": [50, 50, 45]}, K.BILLS: {"tr": [1, 1, 1], "p": [None] * 3}}
    e = K.grade_episodes(st, cal, px)["eps"][0]
    assert e["ep"] == 50 and e["ret"] == -0.1 and e["ok"] == 1 and K.bench_of("SPY") == K.BILLS != "BILL", e


@test
def a_missing_or_stale_list_leaves_its_calls_alone():
    st = K.new_state("x")
    K.apply_part(st, part("1", "2026-12-21T22:30:00+00:00", {"b": calls("buy", "AAA")}), KN)
    for bad in ("missing", "stale", "unreadable"):
        K.apply_part(st, part("2" + bad, "2026-12-23T13:10:00+00:00", {"b": {"status": bad}}), KN)
    assert st["eps"][0]["t1"] is None


@test
def windows_are_kept_as_first_graded():
    st = K.new_state("x")
    K.apply_part(st, part("1", "2026-12-21T22:30:00+00:00", {"b": calls("buy", "AAA")}), KN)
    w = world()
    K.grade_episodes(st, CAL, w)
    k = st["eps"][0]["w"]["7"]
    assert k[0] == "2026-12-29", k          # 7 days after Dec 21 22:30 UTC falls after the Dec 28 close
    close(k[1], .2), close(k[2], .04)
    w["AAA"] = ser([1] * 10)
    K.grade_episodes(st, CAL, w)
    close(st["eps"][0]["w"]["7"][1], .2)
    assert "30" not in st["eps"][0]["w"]


@test
def a_name_that_stops_trading_keeps_its_last_close():
    st = K.new_state("x")
    K.apply_part(st, part("1", "2026-12-21T22:30:00+00:00", {"b": calls("buy", "CCC", "NOPE")}), KN)
    K.grade_episodes(st, CAL, world())
    c = st["eps"][0]
    assert c["x"] == "2026-12-23"
    close(c["ret"], .05), close(c["ben"], .01)
    assert st["eps"][1]["np"] == "no price" and "ret" not in st["eps"][1]


@test
def following_a_list_is_equal_parts_and_bills_when_empty():
    st, w = K.new_state("x"), world()
    K.apply_part(st, part("1", "2026-12-21T22:30:00+00:00", {"b": calls("buy", "AAA", "BBB")}), KN)
    K.apply_part(st, part("2", "2026-12-24T13:10:00+00:00", {"b": calls("buy")}), KN)
    K.grade_episodes(st, CAL, w)
    rets = {k: K.daily(v["tr"]) for k, v in w.items()}
    f = K.follow("b", "buy", st, CAL, w, rets, K.first_after(CAL, "2026-12-21T22:30:00+00:00"))
    assert f["from"] == "2026-12-22" and len(f["nav"]) == 7
    d1 = (11 / 10 - 1 + 49 / 50 - 1) / 2
    d2 = (12 / 11 - 1 + 48 / 49 - 1) / 2
    close(f["nav"][1], 100 * (1 + d1), 1e-3), close(f["nav"][2], 100 * (1 + d1) * (1 + d2), 1e-3)
    close(f["nav"][3] / f["nav"][2], 100.06 / 100.05, 1e-5)
    assert f["held"] == [2, 2, 0, 0, 0, 0]
    close(f["spx"][-1], 106, 1e-3)


@test
def an_empty_sell_list_neither_leads_nor_lags():
    st, w = K.new_state("x"), world()
    K.apply_part(st, part("1", "2026-12-21T22:30:00+00:00", {"s": calls("sell")}), KN)
    K.grade_episodes(st, CAL, w)
    rets = {k: K.daily(v["tr"]) for k, v in w.items()}
    f = K.follow("s", "sell", st, CAL, w, rets, 3)
    assert f["nav"] == f["spx"]
    r = K.score_source("s", {"kind": "sell", "name": "s", "family": "f", "page": "/"}, st, CAL, f)
    assert r["lead"] is None and r["ret"] is None and r["verdict"]["status"] == "early"


@test
def a_timing_signal_holds_its_share_of_the_index():
    st, w = K.new_state("x"), world()
    K.apply_part(st, part("1", "2026-12-21T22:30:00+00:00", {"t": {"status": "read", "expo": .5, "text": "half"}}), KN)
    _, _, ch = K.apply_part(st, part("2", "2026-12-23T13:10:00+00:00", {"t": {"status": "read", "expo": 0.0, "text": "out"}}), KN)
    assert ch == ["t"] and len(st["expo"]["t"]) == 2
    rets = {k: K.daily(v["tr"]) for k, v in w.items()}
    f = K.follow("t", "timing", st, CAL, w, rets, 3)
    close(f["nav"][1], 100 * (1 + .5 * .01 + .5 * (100.04 / 100.03 - 1)), 1e-3)     # the change logged Dec 23 morning counts from the Dec 23 close
    close(f["nav"][2] / f["nav"][1], 100.05 / 100.04, 1e-5)


@test
def a_fund_mix_uses_its_weights_and_bills_for_the_rest():
    st, w = K.new_state("x"), world()
    K.apply_part(st, part("1", "2026-12-21T22:30:00+00:00", {"w": {"status": "read", "weights": {"AAA": .6, "BBB": .2}}}), KN)
    rets = {k: K.daily(v["tr"]) for k, v in w.items()}
    f = K.follow("w", "book", st, CAL, w, rets, 3)
    close(f["nav"][1], 100 * (1 + .6 * .1 - .2 * .02 + .2 * (100.04 / 100.03 - 1)), 1e-3)


@test
def nothing_is_judged_before_126_sessions():
    import random
    rnd = random.Random(7)
    spx, nav = [100.0], [100.0]
    for _ in range(200):
        m = rnd.gauss(0, .01)
        spx.append(spx[-1] * (1 + m))
        nav.append(nav[-1] * (1 + m + .002 + rnd.gauss(0, .001)))
    assert K.verdict(nav[:100], spx[:100])["status"] == "early"
    assert K.verdict(nav, spx)["status"] == "works" and K.verdict(nav, spx, True)["status"] == "fails"
    assert K.verdict(spx, spx)["status"] == "same"


@test
def splits_and_dividends_do_not_fake_a_move():
    days = ["2026-12-21", "2026-12-22", "2026-12-23"]
    p, tr = B.total_return(days, [100.0, 50.0, 49.0], [.5, 1.0, 1.0], {"2026-12-23": 1.0})
    assert p == [50.0, 50.0, 49.0]
    close(tr[-1], 100.0)
    b = B.bill_index(["2026-12-18", "2026-12-21"], [("2026-12-17", 3.6)])
    close(b[1], 100 * (1 + .036 * 3 / 360))


@test
def macro_calls_are_graded_on_the_official_number():
    m = lambda y, k, v: ("%04d-%02d-01" % (y, k), v)  # noqa: E731
    cpi = [m(2025, k, 100.0) for k in range(1, 13)] + [m(2026, k, 104.0) for k in range(1, 13)]
    assert K.reading(cpi[:23], True) == ["2026-11-01", 4.0]
    st = K.new_state("x")
    ax = [{"id": "inflation", "call": "down", "h": 6, "base": K.macro_base("inflation", {"CPIAUCSL": cpi[:23]})},
          {"id": "credit", "call": "down", "h": 3, "base": {"BAMLH0A0HYM2": ["2026-12-18", 3.7]}},
          {"id": "growth", "call": "mixed", "h": 6}, {"id": "dollar", "call": "none", "h": 3}, {"id": "risk", "call": "down", "h": 3}]
    K.apply_part(st, part("1", "2026-12-21T22:30:00+00:00", {"m": {"status": "read", "axes": ax}}), KN)
    K.apply_part(st, part("2", "2026-12-22T13:10:00+00:00", {"m": {"status": "read", "axes": ax}}), KN)
    assert [x["a"] for x in st["macro"]] == ["inflation", "credit", "growth", "risk"]       # one a month, none for "no reading"
    later = cpi + [m(2027, k, 104.0 * 1.02) for k in range(1, 6)]
    K.grade_macro(st, CAL, world(), {"CPIAUCSL": later, "BAMLH0A0HYM2": [("2026-12-30", 4.1)]}, "x")
    i, c, g, r = st["macro"]
    assert i["done"] == 1 and i["ok"] == 1 and i["due"] == "2027-05-01"
    close(i["chg"], 2.0 - 4.0, 1e-3)
    assert c.get("done") is None and c["ok"] == 1 and round(c["chg"], 2) == -.4          # "stress rising" = a wider spread
    assert "chg" not in g
    assert r["ok"] == 0 and r["upto"] == "2026-12-31"                                     # risk off while the index rose
    ax[1]["call"] = "up"
    K.apply_part(st, part("3", "2027-01-05T13:10:00+00:00", {"m": {"status": "read", "axes": ax}}), KN)
    assert len(st["macro"]) == 8


# ---------------------------------------------------------------------------------------------- readers
NOW = datetime(2026, 12, 21, 22, 30, tzinfo=timezone.utc)


def fixture():
    syms = ["S%03d" % i for i in range(120)]
    return {
        S.DEC: {"generated_at": "g", "conclusion": {"stance": "Defensive", "text": "T"}, "topics": [
            {"id": "spy", "call": "down", "label": "Reduce", "score": -.4, "verdict": "cuts risk"}, {"id": "bonds", "call": "up", "score": .3, "name": "Long Treasuries"},
            {"id": "btc", "call": "down", "score": -.3}, {"id": "gold", "call": "mixed"},
            {"id": "sectors", "verdict": "no edge", "board": [{"sym": "XLV", "rank": 1, "call": "up"}, {"sym": "XLK", "call": "mixed"}, {"sym": "XLU", "rank": 11, "call": "down"}]}]},
        S.RV: {"axes": [{"id": "risk", "call": "down", "label": "Risk off", "h": 3, "verdict": "cuts risk"}, {"id": "rates", "call": "down", "h": 3}]},
        S.BUY: {"macro": {"gate": {"open": False, "pass": 11, "of": 17}, "lean": {"on": True, "score": 65.6, "threshold": 40}}},
        S.SCR: {"head": {"gate_open": False}, "rows": [{"sym": "S001", "fits": True, "lean": "lean buy", "px": 8.51, "date": "2026-12-18"}, {"sym": "S002", "fits": False, "lean": "lean buy"}, {"sym": "S003", "lean": "lean wait"}]},
        S.CS: {"board": [{"id": "SPY", "read": "sell", "score": 28.5}, {"id": "DX-Y.NYB", "read": "buy", "score": 78}, {"id": "UST10Y", "read": "sell", "score": 20}, {"id": "IEF", "read": "sell", "score": 21}],
               "alerts": {"states": [{"id": "vrp", "state": False, "verdict": "edge", "text": "Step out"}, {"id": "regime", "state": "stressed", "verdict": "risk"}, {"id": "blead", "state": "OFF", "verdict": "edge"},
                                     {"id": "cusum", "state": -1}, {"id": "liq", "state": None}]}},
        S.PMS: {"rows": [{"t": s, "vmq": i / 1.2, "def": 50, "p": {"resmom": 100 - i / 1.2}} for i, s in enumerate(syms)]},
        S.PM: {"models": [{"id": "vmq", "verdict": "edge"}], "gem": {"hold": "us"}, "sector": [{"k": "XLE", "sig": {"mom": .4}}, {"k": "XLV", "sig": {"mom": .2}}, {"k": "XLK", "sig": {"mom": .1}}],
               "commodity": [{"k": "CTUSX", "sig": {"mom": .1, "rev": .4}}, {"k": "CLUSD", "sig": {"mom": .4, "rev": .2}}, {"k": "GCUSD", "sig": {"mom": 0, "rev": -1}}]},
        S.OF: {"as_of": "2026-12-18", "horizon_days": 63, "rows": [{"s": "^SSMI", "px": 100, "stop": 90, "target": 120, "methods": ["ml"]}, {"s": "FX:JPY", "px": .0062, "methods": ["ml", "trend"]}, {"s": "S005", "methods": []}]},
        S.TH: {"verdict": "edge", "themes": [{"line": "T%02d" % i, "rank": i + 1, "heat": 90 - i} for i in range(12)], "top_etfs": [{"t": "BUG"}], "top_stocks": [{"t": "S007"}]},
        S.SS: {"rows": [{"t": s, "v": "Watch" if i < 5 else "Hold", "px": 1, "d0": "2026-12-18", "fire": ["a"]} for i, s in enumerate(syms)]},
        S.AI: {"edge": {"stocks": {"backed": False}}, "stocks": [{"sym": "S009"}], "assets": [{"sym": "BIL", "held_now": True}, {"sym": "SPY", "held_now": False}]},
        S.RBP: {"rows": [{"s": "SPY", "g": "assets", "hold": 6, "score": .1, "edge": "tested"}, {"s": "GCUSD", "g": "assets", "hold": None, "score": .2}, {"s": "FF:Hlth", "g": "industries", "hold": 12, "score": .3}]},
        S.WI: {"scan": {"rows": [{"id": "m%02d" % i, "n": "Market %d" % i, "b": "W%02d" % i} for i in range(60)] + [{"id": "bare", "n": "No fund", "b": None}],
                        "lists": [{"id": "steadyup", "ids": ["m03", "bare", "m01"]}, {"id": "turning", "ids": []}, {"id": "dip", "ids": ["m07"]}],
                        "record": {"ref": [{"id": "sp500", "late": {"cagr": 13.6}}], "rules": [{"id": "steadyup", "late": {"cagr": 16.2, "t_sp": .8}}, {"id": "dip", "late": {"cagr": 19, "t_sp": 2.4}}]}}},
        S.PB: {"today": {"portfolios": {"erc": {"w": {"SPY": .5, "BTCUSD": .1}, "cash": .4}}}},
    }


@test
def every_reader_takes_only_what_its_engine_calls():
    docs = fixture()
    r, con = S.collect(docs, {k: NOW - timedelta(hours=3) for k in docs}, NOW)
    ks = lambda i: [c["k"] for c in r[i]["calls"]]  # noqa: E731
    assert ks("dec_buy") == ["TLT"] and ks("dec_sell") == ["SPY", "BTC-USD"] and ks("sec_buy") == ["XLV"] and ks("sec_sell") == ["XLU"]
    assert r["dec_spy"]["expo"] == 0.0 and r["gate"]["expo"] == 0.0 and r["gate"]["text"] == "Closed: 11 of 17 market rules pass" and r["lean_mkt"]["expo"] == 1.0
    assert r["strict_now"]["status"] == "empty" and ks("strict_fit") == ["S001"] and ks("lean_buy") == ["S001", "S002"]
    assert ks("cs_buy") == ["UUP"] and ks("cs_sell") == ["IEF", "SPY"], ks("cs_sell")      # two codes, one fund: once
    assert r["vrp"]["expo"] == 0.0 and r["hmm"]["expo"] == .5 and r["cusum"]["expo"] == .5 and r["liq"]["status"] == "missing"
    assert r["blead"]["status"] == "empty"
    assert ks("pm_vmq")[0] == "S119" and all(c["v"] >= 80 for c in r["pm_vmq"]["calls"]) and r["pm_vmq"]["hist"] == "edge" and ks("pm_resmom")[0] == "S000"
    assert ks("pm_com_val") == ["CT=F"] and ks("pm_com_mom") == ["USO"] and ks("pm_gem") == ["SPY"] and ks("pm_sector") == ["XLE"]
    assert ks("opp") == ["FXY", "EWL"] and r["opp"]["calls"][1]["o"] == "^SSMI" and r["opp"]["calls"][1]["tg"] == 120
    assert ks("wi_steadyup") == ["W03", "W01"] and r["wi_steadyup"]["hist"] == "none" and r["wi_turning"]["status"] == "empty" and r["wi_dip"]["hist"] == "edge"      # more, but it could be luck: no edge
    assert ks("theme_hot") == ["T00", "T01", "T02", "T03", "T04"] and len(ks("sell_watch")) == 5 and r["sell_now"]["status"] == "empty"
    assert ks("ap_ast") == ["BIL"] and ks("rb_assets") == ["SPY"] and r["pb_erc"]["weights"] == {"SPY": .5, "BTC-USD": .1}
    assert r["best_trades"]["status"] == "missing" and con["stance"] == "Defensive" and r["rv_risk"]["hist"] == "risk"
    docs[S.BT] = {"picks": [{"t": "BRK.B", "rank": 1, "px": 100, "stop": 85, "px_date": "2026-12-18"}], "held": {"position": "cash"}}
    docs[S.TV] = {"tools": [{"id": "score", "verdict": "edge", "record": "13.4% a year"}]}
    r3, _ = S.collect(docs, {k: NOW for k in docs}, NOW)
    assert r3["best_trades"]["calls"][0]["st"] == 85 and r3["best_rule"]["weights"] == {} and r3["best_rule"]["status"] == "empty" and r3["cs_sell"]["hist"] == "edge"
    docs[S.BT]["held"] = {"position": "long", "names": [["AAA", "vmq", None], ["BBB", "theme", 2], ["AAA", "theme", 2]]}
    assert S.collect(docs, {k: NOW for k in docs}, NOW)[0]["best_rule"]["weights"] == {"AAA": .5, "BBB": .5}
    r2, _ = S.collect(docs, dict({k: NOW for k in docs}, **{S.TH: NOW - timedelta(hours=80)}), NOW)
    assert r2["theme_hot"]["status"] == "stale" and "calls" not in r2["theme_hot"]


@test
def codes_without_a_free_daily_price_are_named_not_guessed():
    assert S.instrument("FF:Hlth") is None and S.instrument("^UNKNOWN") is None and S.instrument("BRK-B") == "BRK-B" and S.instrument("USDKRW") == "USDKRW=X"
    # a code that is a currency and a ticker is read by what its engine publishes; a dollar pair is graded as the pair
    assert S.instrument("INR") == "INRUSD=X" and S.instrument("INR", listed=True) == "INR" and S.instrument("FX:INR") == "INRUSD=X"
    assert S.instrument("USDJPY") == "USDJPY=X" and S.instrument("FX:JPY") == "FXY" and S.instrument("EURUSD") == "FXE"
    assert S.read_sell({"rows": [{"t": "NOK", "v": "Sell", "n": "Nokia"}] * 100})["sell_now"]["calls"][0]["k"] == "NOK"
    assert S.instrument("NG=F") == "UNG" and S.instrument("XRPUSD") == "XRP-USD" and S.instrument("HO=F") == "HO=F"
    good, blank = S.dedupe([S.row("FF:Hlth", "buy", 1), S.row("SPY", "buy", 2), S.row("^GSPC", "buy", 3)])
    assert [g["k"] for g in good] == ["SPY"] and blank[0]["o"] == "FF:Hlth"


# ---------------------------------------------------------------------------------------------- the whole engine, in memory
class Err(Exception):
    def __init__(self, code):
        super().__init__(code)
        self.response = {"Error": {"Code": code}}


class Bucket:
    def __init__(self):
        self.d, self.t = {}, {}

    def put(self, key, obj, when):
        self.d[key], self.t[key] = gzip.compress(json.dumps(obj).encode()), when

    def get_object(self, Bucket, Key):
        if Key not in self.d:
            raise Err("NoSuchKey")
        return {"Body": io.BytesIO(self.d[Key]), "LastModified": self.t[Key]}

    def head_object(self, Bucket, Key):
        if Key not in self.d:
            raise Err("404")
        return {"LastModified": self.t[Key]}

    def put_object(self, Bucket, Key, Body, IfNoneMatch=None, **kw):
        if IfNoneMatch == "*" and Key in self.d:
            raise Err("PreconditionFailed")
        self.d[Key], self.t[Key] = Body, datetime.now(timezone.utc)

    def list_objects_v2(self, Bucket, Prefix, **kw):
        return {"Contents": [{"Key": k} for k in sorted(self.d) if k.startswith(Prefix)]}


def run_days():
    b, docs = Bucket(), fixture()
    clock = {"now": NOW}

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return clock["now"]
    L.datetime, real = Clock, L.datetime
    L.s3, L.secret = (lambda: b), (lambda n, p: "")
    L.fred = lambda sid, key: [("2026-12-0%d" % i, 3.6) for i in range(1, 9)] if sid != "CPIAUCSL" else []
    L.yahoo = lambda sym, start: {"days": CAL, "closes": [100 + i for i in range(len(CAL))], "divs": {}}
    names = {c["k"] for r in S.collect(docs, {k: NOW for k in docs}, NOW)[0].values() for c in r.get("calls", [])} | {"SPY", "BUG", "S005"}

    def prices(upto):
        for j, s in enumerate(sorted(names)):
            if "=" in s or s.endswith("-USD"):
                continue
            rows = [[PB.et_midnight_ms(d), 100 + i * ((j % 5) - 2)] for i, d in enumerate(CAL) if d <= upto]
            b.put(PB.EOD_ROOT + s + ".json.gz", {"ticker": s, "adjusted": True, "fields": ["t", "c"], "rows": rows}, clock["now"])
    outs = []
    try:
        for when, upto, change in ((NOW, "2026-12-18", None), (NOW + timedelta(minutes=10), "2026-12-18", None), (datetime(2026, 12, 22, 13, 10, tzinfo=timezone.utc), "2026-12-21", None),
                                   (datetime(2026, 12, 24, 13, 10, tzinfo=timezone.utc), "2026-12-23", "drop"), (datetime(2026, 12, 31, 13, 10, tzinfo=timezone.utc), "2026-12-30", None)):
            clock["now"] = when
            if change:
                docs[S.OF]["rows"][0]["methods"] = []
            for k, v in docs.items():
                b.put(k, v, when - timedelta(hours=1))
            b.put(L.TODAY, {"session": "2026-12-21", "fields": ["o", "h", "l", "c"], "rows": {"TLT": [1, 1, 1, 88.8]}}, when)
            prices(upto)
            outs.append(L.lambda_handler({}))
            outs[-1]["doc"] = json.loads(gzip.decompress(b.d[L.DOC]))
    finally:
        L.datetime = real
    return b, outs, clock, Clock


@test
def the_engine_logs_once_a_day_never_rewrites_and_grades_from_the_next_close():
    b, outs, clock, Clock = run_days()
    logs = [k for k in b.d if k.startswith(L.LOG)]
    assert sorted(k.rsplit("/", 1)[1] for k in logs) == ["2026-12-21-1.json.gz", "2026-12-22-1.json.gz", "2026-12-24-1.json.gz", "2026-12-31-1.json.gz"], logs
    assert outs[0]["logged"] == "2026-12-21-1" and outs[1]["logged"] is None and outs[1]["counts"]["calls"] == outs[0]["counts"]["calls"]
    p1 = json.loads(gzip.decompress(b.d[L.LOG + "2026-12-21-1.json.gz"]))
    tlt = p1["sources"]["dec_buy"]["calls"][0]
    assert tlt["k"] == "TLT" and tlt["cd"] == "2026-12-21" and tlt["c"] == 88.8, tlt          # today's close, known when it was logged
    d0, d3, d4 = outs[0]["doc"], outs[3]["doc"], outs[4]["doc"]
    assert d0["dates"] == [] and d0["sessions"] == 0 and "nothing has a result" in d0["headline"]
    assert d3["first_close"] == "2026-12-22" and d3["sessions"] == 1 and all(o["chain"]["ok"] for o in outs)
    assert d4["log"]["total"] == 4 and d4["counts"]["closed"] == 1
    rows = {r["id"]: r for r in d4["rows"]}
    assert rows["opp"]["closed"] == 1 and rows["opp"]["verdict"]["status"] == "early" and rows["gate"]["kind"] == "timing"
    assert [r.get("lead") is None for r in d4["rows"]] == sorted(r.get("lead") is None for r in d4["rows"])
    c = json.loads(gzip.decompress(b.d[L.CALLS]))
    assert outs[1]["doc"]["opened_n"] == d0["opened_n"] == d0["counts"]["calls"] and d3["closed_n"] == 1      # a second look the same day still shows what the last entry added
    first = json.loads(gzip.decompress(b.d[L.CALLS]))["rows"][0]
    assert first[1] in ("best_trades", "dec_buy", "dec_sell"), first          # best trades and final decisions lead the list
    assert c["fields"] == B.CALL_FIELDS and all(len(r) == len(c["fields"]) for r in c["rows"]) and not any(r[1] == "lean_buy" for r in c["rows"])
    # a changed log part is noticed
    k = L.LOG + "2026-12-22-1.json.gz"
    x = json.loads(gzip.decompress(b.d[k]))
    x["sources"]["dec_buy"]["calls"][0]["c"] = 1.0
    b.d[k] = gzip.compress(L.canon(x))
    L.datetime, real = Clock, L.datetime
    try:
        out = L.lambda_handler({})
    finally:
        L.datetime = real
    assert out["chain"]["ok"] is False and out["chain"]["broken_at"] == "2026-12-24-1.json.gz"


@test
def a_dry_run_writes_nothing():
    b, docs = Bucket(), fixture()
    for k, v in docs.items():
        b.put(k, v, datetime.now(timezone.utc))
    today = datetime.now(timezone.utc).date()
    days = [(today - timedelta(days=i)).isoformat() for i in range(12, 0, -1)]
    b.put(PB.EOD_ROOT + "SPY.json.gz", {"ticker": "SPY", "adjusted": True, "fields": ["t", "c"], "rows": [[PB.et_midnight_ms(d), 100] for d in days]}, datetime.now(timezone.utc))
    L.s3, L.secret = (lambda: b), (lambda n, p: "")
    L.fred = lambda sid, key: [("2026-01-01", 3.6)]
    L.yahoo = lambda sym, start: {"days": days, "closes": [1.0] * len(days), "divs": {}}
    before = copy.copy(b.d)
    out = L.lambda_handler({"dry": True})
    assert out["dry"] and b.d == before and out["log_calls"] > 50


@test
def older_signals_need_enough_calls_and_weeks():
    t = {"a": {"signals": 50, "n_alpha_vs_spy": 100, "avg_alpha_vs_spy_pct": 2.0, "weeks": 10}, "b": {"signals": 50, "n_alpha_vs_spy": 100, "avg_alpha_vs_spy_pct": 9.0, "weeks": 2},
         "c": {"signals": 5, "n_alpha_vs_spy": 100, "avg_alpha_vs_spy_pct": 20.0, "weeks": 9}, "d": {"signals": 60, "n_alpha_vs_spy": 60, "avg_alpha_vs_spy_pct": -3.0, "weeks": 9}}
    o = B.older({"by_signal_type": t, "by_status": {"graded": 7}})
    assert [r["id"] for r in o["best"]] == ["a", "d"] and o["beat"] == 1 and o["types"] == 2 and o["graded"] == 7


if __name__ == "__main__":
    ok = 0
    for fn in TESTS:
        try:
            fn()
            ok += 1
            print("ok  ", fn.__name__)
        except Exception as e:  # noqa: BLE001
            import traceback
            print("FAIL", fn.__name__, repr(e)[:400])
            traceback.print_exc()
    print("%d tests passed of %d" % (ok, len(TESTS)))
    sys.exit(0 if ok == len(TESTS) else 1)
