#!/usr/bin/env python3
"""Tests of justhodl-where-to-hide on made-up markets. No network, plain Python."""
import copy
import datetime as dt
import json
import math
import pathlib
import random
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "source"), str(ROOT.parents[1] / "shared")]
import wh_assets as A  # noqa: E402
import wh_build as B  # noqa: E402
import wh_core as C  # noqa: E402
import wh_kinds as K  # noqa: E402


def weekdays(a, b):
    out, d = [], dt.date.fromisoformat(a)
    while d.isoformat() <= b:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += dt.timedelta(1)
    return out


FALLS = [("1987-08-25", "1987-12-04", -33), ("1998-07-17", "1998-08-31", -19), ("2000-03-24", "2002-10-09", -49), ("2007-10-09", "2009-03-09", -57), ("2010-04-23", "2010-07-02", -16), ("2018-09-20", "2018-12-24", -20),
         ("2020-02-19", "2020-03-23", -34), ("2022-01-03", "2022-10-12", -25), ("2025-02-19", "2025-04-08", -19), ("2026-10-06", "2026-12-15", -12)]


def market():
    """a market that climbs unevenly to a new high every day and falls only in FALLS"""
    days = weekdays("1985-01-01", "2026-12-29")
    v, m = 100.0, []
    for k, d in enumerate(days):
        f = next((x for x in FALLS if x[0] < d <= x[1]), None)
        if f:
            n = len([x for x in days if f[0] < x <= f[1]])
            v *= math.exp(math.log(1 + f[2] / 100) / n)
        else:
            v *= math.exp(.0009 + .0008 * math.sin(k * k))
        m.append(v)
    return days, m


DAYS, SPX = market()
INDEX = list(zip(DAYS, SPX))
CS = C.crises(INDEX, B.SINCE_NAMES)


def like(beta, noise, seed, start="1997-12-31"):
    """a name that moves `beta` times the market with its own noise"""
    r, w, o = random.Random(seed), 30.0, []
    for k, d in enumerate(DAYS):
        if k:
            w *= math.exp(beta * math.log(SPX[k] / SPX[k - 1]) + r.gauss(0, noise))
        o.append(w if d >= start else None)
    return o


def pack(names, until="2026-12-18"):
    n = [d for d in DAYS if d <= until]
    cs = C.crises([x for x in INDEX if x[0] <= until], B.SINCE_NAMES)
    out = {}
    for t, (k, px, more) in names.items():
        px = px[:len(n)]
        out[t] = dict({"k": k, "n": t, "first": next(d for d, p in zip(n, px) if p), "cr": [x[:2] if x else None for x in C.table(n, px, cs)], "deep": [-1, None, None], "ann": 5.0, "ann10": 5.0, "spy_ann": 8.0, "vols": [["2025-11", 20.0], ["2025-12", 21.0]], "cor": .5, "px": px[-300:]}, **more)
    return {"as_of": n[-1], "days": n[-300:], "crises": cs, "names": out}


NAMES = {"SPY": ("fund", like(1, 0, 1), {"kind": "us"}), "CALM": ("stock", like(.4, .001, 2), {"sector": "Utilities", "cap": 50.0}), "WILD": ("stock", like(1.8, .01, 3), {"sector": "Technology", "cap": 10.0}), "YOUNG": ("stock", like(.3, .001, 4, "2023-06-01"), {"sector": "Utilities", "cap": 5.0}),
         "STAP": ("fund", like(.5, .001, 5), {"kind": "staples"}), "NEWF": ("fund", like(.2, .001, 6, "2023-01-02"), {"kind": "guard"}), "BILS": ("fund", like(0, .00001, 7), {"kind": "cash"})}
DEAL = like(1.1, .008, 8)
DEAL = DEAL[:-70] + [DEAL[-70]] * 70
NAMES["DEAL"] = ("stock", DEAL, {"sector": "Technology", "cap": 9.0})


def read(source, code):
    if source in ("bills", "yields"):
        return [(d, 5.0) for d in DAYS]
    if code in ("^GSPC", "SPY", "^SP500TR"):
        return INDEX
    px = like(.5, .003, code, "1986-01-01")
    return [(d, p) for d, p in zip(DAYS, px) if p and (source != "bank" or d >= "2003-01-02")]


def bars(day, skip=()):
    k = DAYS.index(day)
    s, f = {}, {}
    for t, (kind, px, _) in NAMES.items():
        if t not in skip and px[k]:
            (s if kind == "stock" else f)[t] = [px[k]] * 4 + [1000, px[k], px[k]]
    return day, s, f


def whole():
    return B.document(pack(NAMES), [bars(d) for d in DAYS if d > "2026-12-18"], [], INDEX, read, "t", "now")


# ---------------------------------------------------------------- crises
def test_every_planted_fall_is_found_and_nothing_else():
    got = C.crises(INDEX, "1987-01-01")
    assert [(x["d"], x["low"]) for x in got] == [(a, b) for a, b, _ in FALLS], got
    assert [x["open"] for x in got] == [False] * 9 + [True] and got[0]["name"] == "Black Monday, 1987" and got[3]["name"].startswith("Financial crisis")
    assert got[2]["big"] and not got[4]["big"]


def test_a_fall_that_never_reached_a_record_still_counts():
    """2010 fell from a year's best that was below 2007's record: a rule asking for records would hide it"""
    assert any(x["d"] == "2010-04-23" for x in CS) and max(p for d, p in INDEX if d < "2010-04-23") > dict(INDEX)["2010-04-23"]


def test_a_name_that_crashed_and_came_back_shows_its_dip():
    days = ["2020-01-%02d" % k for k in range(1, 21)]
    c = [{"id": "x", "d": days[2], "low": days[12]}]
    px = [100.0] * 3 + [90, 80, 60, 70, 80, 90, 100, 105, 110, 110] + [110.0] * 7
    assert C.table(days, px, c) == [[10.0, -40.0]]
    assert C.table(days, [None] * 4 + px[4:], c) == [None]                       # not trading at the start: not tested
    assert C.table(days, px[:7] + [None] * 13, c, near=3) == [[-30.0, -40.0, 1]]      # stopped trading inside it


# ---------------------------------------------------------------- arithmetic
def test_treasuries_from_yields():
    rows = [(d, 5.0) for d in DAYS[:253]]
    assert abs(C.from_yields(rows, 10)[-1][1] - 105.1) < .2
    up = C.from_yields([("2020-01-01", 5.0), ("2020-01-02", 5.1)], 10)[-1][1]
    assert -1.0 < up - 100 < -.6
    assert abs(C.from_bills([(d, 5.0) for d in ("2020-01-01", "2021-01-01")])[-1][1] - 105.1) < .3


def test_join_keeps_the_newer_line_and_scales_the_older():
    old, new = [("a", 1.0), ("b", 2.0), ("c", 4.0)], [("c", 100.0), ("d", 110.0)]
    assert C.join(old, new) == ([("a", 25.0), ("b", 50.0), ("c", 100.0), ("d", 110.0)], "c")
    assert C.join([("c", 5.0)], new)[1] is None


def test_splits_and_payouts_after_the_reload():
    d = ["2026-12-%02d" % k for k in range(1, 11)]
    px = [100.0] * 5 + [50.0] * 5
    got = C.fixes(d, px, [("2026-12-06", "split", 2.0), ("2026-12-08", "dividend", 1.0), ("2026-12-03", "split", 3.0)])
    assert got == [(5, .5), (7, .98)]                                             # a split the closes don't show is already in them


def test_marks_are_100_for_the_index_itself():
    cr = [[-20.0, -20.0], [-50.0, -50.0]]
    m = B.marks(cr, cr, 15.0, 15.0)
    assert (m["score"], m["pain"], m["worst"], m["calm"], m["lived"], m["rose"]) == (100, 100, 100, 100, 2, 0)
    m = B.marks([[5.0, -5.0], None], cr, 7.5, 15.0)
    assert m["pain"] == 25 and m["worst"] == 25 and m["calm"] == 50 and m["lived"] == 1 and m["rose"] == 1


# ---------------------------------------------------------------- the document
def test_document():
    doc, every = whole()
    json.dumps([doc, every], allow_nan=False)
    assert doc["as_of"] == "2026-12-29" and doc["counts"]["new_days"] == 7
    assert doc["assets"][0]["id"] == "SP500" and doc["assets"][0]["score"] == 100 and doc["assets"][1]["id"] == "BILLS"
    assert [x["score"] for x in doc["assets"][1:]] == sorted(x["score"] for x in doc["assets"][1:])
    assert [x["t"] for x in doc["stocks"]] == ["CALM", "WILD"] and doc["stocks"][0]["score"] < 60 < 120 < doc["stocks"][1]["score"]
    assert every["rows"][0][0] == "SPY" and len(every["rows"][0]) == len(every["cols"]) and len(every["crises"]) == len(CS)
    assert not any(k in every["cols"] for k in ("px", "price", "close"))
    assert doc["crises"][0]["d"] == "1987-08-25" and doc["names_from"] == 1


def test_young_names_are_never_ranked_and_deals_are_set_aside():
    doc, every = whole()
    c = {k: i for i, k in enumerate(every["cols"])}
    by = {x[0]: x for x in every["rows"]}
    assert not by["YOUNG"][c["ranked"]] and by["CALM"][c["ranked"]] and "DEAL" not in by and doc["counts"]["pinned"] == 1
    assert [x["t"] for x in doc["young"]] == ["NEWF"] and [k["k"] for k in doc["kinds"]] == ["cash", "staples"]


def test_an_open_fall_is_worked_out_again_each_day():
    p = pack(NAMES)
    n = copy.deepcopy(p["names"]["WILD"])
    k = [c["id"] for c in CS].index("2026-10-06")
    p["crises"][k]["low"] = "2026-11-20"                                             # the record was made before the low
    assert B.cells(p, p["days"], CS, dict(n, cr=n["cr"][:k] + [[-1.0, -1.0]]))[k][1] < -15
    p["crises"][k]["low"] = CS[k]["low"]
    assert B.cells(p, p["days"], CS, dict(n, cr=n["cr"][:k] + [[-1.0, -1.0]]))[k] == [-1.0, -1.0]


def test_a_missing_source_is_named_not_guessed():
    a = B.assets(lambda s, c: [] if c in ("MUB", "VWITX") else read(s, c), C.crises(INDEX, "1987-01-01"), DAYS, INDEX)
    assert a[-1]["id"] == "MUNI" and a[-1]["gone"] and a[-1]["missing"] == ["MUB", "VWITX"]


def test_history_is_written_once_a_day():
    doc, _ = whole()
    h = B.remember(None, doc)
    assert B.remember(copy.deepcopy(h), doc) == h and h["days"][0]["stocks"][0] == "CALM"


# ---------------------------------------------------------------- kinds
def test_kinds():
    want = {"ISHARES 20+ YEAR TREASURY BOND ETF": "tlong", "ISHARES 1-3 YEAR TREASURY BOND ETF": "tshort", "PROSHARES ULTRASHORT S&P500": "geared", "VANGUARD ULTRA-SHORT BOND ETF": "cash", "SPDR GOLD TRUST": "gold", "VANECK GOLD MINERS ETF": "us",
            "INVESCO S&P 500 LOW VOLATILITY ETF": "lowvol", "DIREXION DAILY S&P 500 BEAR 3X SHARES": "geared", "PROSHARES SHORT S&P500": "geared", "ISHARES BITCOIN TRUST": "crypto", "UTILITIES SELECT SECTOR SPDR": "utilities",
            "ISHARES NATIONAL MUNI BOND ETF": "muni", "ISHARES TIPS BOND ETF": "tips", "SPDR BLOOMBERG HIGH YIELD BOND ETF": "hy", "VANGUARD HIGH DIVIDEND YIELD ETF": "dividend", "SPDR S&P 500 ETF TRUST": "us", "ISHARES MSCI JAPAN ETF": "world"}
    assert {n: K.kind(n) for n in want} == want
    assert K.settle("us", 40, -.95) == "geared" and K.settle("cash", 25, .9) == "us" and K.settle("cash", .4, 0) == "cash"


def test_a_fund_from_the_names_bank_wins_over_the_outside_line():
    days = ["2026-12-0%d" % d for d in range(1, 8)]
    p = {"long": {"XLU": [[d, 50.0 + k] for k, d in enumerate(days[2:5], 2)]}, "names": {"XLU": {"px": [None, None, None, None, 27.0, 28.0, 29.0]}}}      # split in two after the record
    outside = [(d, 10.0 * (k + 1)) for k, d in enumerate(days)]
    got = B.own_lines(p, days, lambda s, c: outside)("bank", "XLU")
    assert [d for d, _ in got] == days and got[-1][1] == 29.0
    assert abs(got[2][1] - 26.0) < 1e-9 and abs(got[1][1] / got[2][1] - 20 / 30) < 1e-9
    assert B.own_lines(p, days, lambda s, c: outside)("fmp", "FSUTX") == outside and B.own_lines({"names": {}}, days, lambda s, c: outside)("bank", "XLU") == outside


def test_every_asset_class_has_a_source_and_a_name():
    ids = [a[0] for a in A.ASSETS]
    assert ids[0] == "SP500" and len(set(ids)) == len(ids)
    for a in A.ASSETS:
        assert a[4] and all(p[0] in ("bank", "fmp", "ice", "yields", "bills", "per") for p in a[4]) and "—" not in a[1] + a[5]


if __name__ == "__main__":
    t = [(k, v) for k, v in list(globals().items()) if k.startswith("test_")]
    bad = 0
    for k, v in t:
        try:
            v()
        except Exception as e:  # noqa: BLE001
            bad += 1
            print("FAIL %s: %s %s" % (k, type(e).__name__, str(e)[:600]))
    print("%d tests passed" % (len(t) - bad) + (", %d FAILED" % bad if bad else ""))
    sys.exit(1 if bad else 0)
