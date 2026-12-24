#!/usr/bin/env python3
"""Tests of justhodl-investor-styles on made-up companies and funds. No network."""
import copy
import datetime as dt
import json
import pathlib
import random
import re
import sys
from array import array

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "source"), str(ROOT.parents[1] / "shared")]
import is_facts as X  # noqa: E402
import is_lines as L  # noqa: E402
import is_live as V  # noqa: E402
import is_record as D  # noqa: E402
import is_rules as R  # noqa: E402
import is_sim as M  # noqa: E402
import is_styles as Z  # noqa: E402
import is_words as S  # noqa: E402
import is_world as W  # noqa: E402
from is_series import Series, breakouts, market_states, pivots  # noqa: E402

N, SEED = 1500, 11
raw = lambda t, i: 1.0  # noqa: E731


def make():
    """a small market: funds, lines and 120 companies with quarterly statements"""
    random.seed(SEED)
    days, d = [], dt.date(2019, 1, 1)
    while len(days) < N:
        if d.weekday() < 5:
            days.append(d.isoformat())
        d += dt.timedelta(1)

    def walk(mu, vol, p=50.0):
        out = []
        for _ in range(N):
            p *= 1 + random.gauss(mu, vol)
            out.append(p)
        return out
    bank = {t: {"rows": [[days[i], x, 1e6 * random.random()] for i, x in enumerate(walk(.0004, .012))]} for t in L.FUNDS + ["GCUSD", "SIUSD"]}
    level = {"bill": 3, "aaa": 5, "aaa_m": 5, "y10": 4, "y20": 4.5, "y30": 4.6}
    slow = [3 + 1.5 * ((i // 250) % 2) + i % 250 * (0.004 if (i // 250) % 2 == 0 else -0.004) for i in range(N)]
    fr = {n: [[days[i], level[n] if n in level else 1000 + 40 * ((i // 300) % 2) + i * 0.2 if n in ("walcl", "base") else slow[i]] for i in range(N)] for n in L.FRED}
    lines, assets, bench = L.load(days, lambda k: bank.get(k.split("/")[-1].split(".json")[0]) if k.startswith("risk") else None, None, lambda x: None, fr)
    ends = W.month_ends(days)
    stocks, rows, events, info = {}, {}, {}, {}
    for n in range(120):
        t = "S%03d" % n
        c = walk(.0004, .02, 30)
        v = array("f", [1e6 * random.random() * 3 + (6e6 if random.random() < .04 else 0) for _ in c])
        ca = array("f", c)
        s = Series(t, 0, array("f", [x * 1.01 for x in c]), array("f", [x * .99 for x in c]), ca, v, ca)
        info[t] = [t, random.choice(["Technology", "Healthcare", "Industrials", X.FINANCIAL]), "I%d" % (n % 12)]
        Q, Y, ni, g = [], [], 1e8 * (0.3 + random.random()), random.gauss(.05, .05)
        for q in range(48):
            e = dt.date(2013, 3, 31) + dt.timedelta(91 * q)
            ni *= max(0.6, 1 + g / 2 + random.gauss(0, .05))
            x = dict(rev=ni * 8, ebit=ni * 1.4, ebitda=ni * 1.7, ni=ni, eps=ni / 1e8, sh=1e8, dps=.1, cfo=ni * 1.2, capex=-ni * .2, ta=ni * 30, ca=ni * 12, tl=ni * 12, cl=ni * 6, eq=ni * 18, debt=ni * (3 + 6 * random.random()), cash=ni * 2, intang=0,
                     inv=ni * random.choice((.5, .5, .5, .8)), rec=ni, known=(e + dt.timedelta(40)).isoformat(), end=e.isoformat())
            Q.append(x)
            if q % 4 == 3:
                y = dict(x)
                for k in ("rev", "ebit", "ebitda", "ni", "eps", "dps", "cfo", "capex"):
                    y[k] = sum(z[k] for z in Q[-4:])
                Y.append(y)
        caps = {m: 1.5e8 * c[i] for m, i in enumerate(ends)}
        rows[t], events[t] = W.digest(t, s, Y, Q, info[t][1], ends, [days[i] for i in ends], caps, bench, 260)
        stocks[t] = s
    return W.assemble(days, ends, stocks, rows, events, info, assets, bench, lines)


WORLD = make()
A, B1, B2 = 300, 1300, N - 1
BOOKS = [M.Book(c()) for c in Z.STYLES]
DONE = {b.id: [] for b in BOOKS}
MID = None
for _i in range(A, B2 + 1):
    for _b in BOOKS:
        DONE[_b.id] += V.step(WORLD, _b, _i, raw)
    if _i == B1:
        MID = json.loads(json.dumps(V.save(WORLD, BOOKS, _i)))
DOC, TRADES = V.document(WORLD, BOOKS, B2, raw, {}, WORLD.days[B1], {"period": "2024-09-30", "managers": [{"name": "Berkshire Hathaway", "cik": 7, "filed": "2024-11-14", "n": 2, "holdings": [["KO", "Coca-Cola", 1, 1, 9.0, 0, 0, "unchanged"]]}]}, {}, None, "1", "now", {})


def test_no_book_borrows():
    for b in BOOKS:
        used = sum(abs(b.weight(WORLD, B2, t)) for t in b.pos)
        assert used <= 1.12, (b.id, used)                          # a short that went wrong can grow past the money, a purchase never
        assert b.cash > -0.02 * b.nav or any(p["u"] < 0 for p in b.pos.values()), (b.id, b.cash)


def test_saved_books_walk_the_same_way():
    books, i = V.load(WORLD, MID)
    assert i == B1
    for j in range(B1 + 1, B2 + 1):
        for b in books:
            V.step(WORLD, b, j, raw)
        if j % 40 == 0:
            books, _ = V.load(WORLD, json.loads(json.dumps(V.save(WORLD, books, j))))
    for a, b in zip(BOOKS, books):
        assert abs(a.nav - b.nav) < 1e-6 and [t["t"] for t in a.trades] == [t["t"] for t in b.trades], a.id


def test_a_split_moves_the_levels_not_the_result():
    b0 = next(b for b in BOOKS if b.id == "burry" and any(t in WORLD.S for t in b.pos))
    t = next(t for t in b0.pos if t in WORLD.S)
    doc = json.loads(json.dumps(V.save(WORLD, BOOKS, B2)))
    w2 = copy.copy(WORLD)
    w2.S = dict(WORLD.S)
    s = WORLD.S[t]
    half = array("f", [x / 2 for x in s.c])
    w2.S[t] = Series(t, s.i0, half, half, half, s.v, half).prepare()
    b = next(x for x in V.load(w2, doc)[0] if x.id == "burry")
    assert abs(b.value(w2, B2) - b0.value(WORLD, B2)) < 1e-6 and abs(b.gain(w2, B2, t) - b0.gain(WORLD, B2, t)) < 1e-5
    assert abs(b.pos[t]["meta"]["low"] * 2 / b0.pos[t]["meta"]["low"] - 1) < 1e-5 and abs(b.pos[t]["px"] * 2 / b0.pos[t]["px"] - 1) < 1e-5


def test_nothing_is_decided_with_tomorrows_figures():
    """cutting the future off changes no decision of the past"""
    cut = 900
    w = copy.copy(WORLD)
    books = [M.Book(c()) for c in Z.STYLES]
    for i in range(A, cut + 1):
        for b in books:
            V.step(w, b, i, raw)
    for a, b in zip(BOOKS, books):
        assert abs(a.navs[cut - A] - b.nav) < 1e-12
    s = next(iter(WORLD.S.values()))
    short = Series("x", 0, s.h, s.l, s.c[:cut], s.v[:cut], s.a[:cut], only_close=True).prepare()
    full = Series("x", 0, s.h, s.l, s.c, s.v, s.a, only_close=True).prepare()
    assert [k for k, _ in pivots(short, 260)] == [k for k, _ in pivots(full, 260) if k < cut] and [k for k, _ in breakouts(short, 260)] == [k for k, _ in breakouts(full, 260) if k < cut]
    assert market_states(short)[0] == market_states(full)[0][:cut]


def test_a_filing_counts_from_the_day_after():
    y = [{"known": "2024-02-10", "end": "2023-12-31"}]
    assert X.seen(y, "2024-02-10") == [] and X.seen(y, "2024-02-11") == y


def test_faults_of_filings_are_put_right():
    q = lambda end, ni, debt: {"end": end, "known": end, "ni": ni, "debt": debt, "ta": 1000.0}  # noqa: E731
    Q = [q("2025-03-31", 10.0, 90.0), q("2025-06-30", 20.0, None), q("2025-09-30", 30.0, 90.0), q("2025-12-31", 100.0, 500.0)]
    Y = [q("2025-12-31", 100.0, 500.0)]
    X.settle(Y, Q, 0.4)
    assert [x["ni"] for x in Q] == [10.0, 20.0, 30.0, 40.0] and [x["debt"] for x in Q] == [400.0, 400.0, 400.0, 500.0]
    one = [q("2025-03-31", 0.0, 1.0), q("2025-06-30", 0.1, 1.0), q("2025-09-30", 0.0, 1.0), q("2025-12-31", 100.0, 1.0)]
    assert X.settle(Y, one)[1][3]["ni"] == 100.0                   # a year earned in one quarter stays
    m = X.dearer({"pe": 10.0, "ni_ttm": 8.0, "oe_yield": 0.1, "value_ratio": 0.5, "ev_ebitda": 5.0, "ebit_ev": 0.1, "fcf_ev": 0.1}, 20.0, 10.0)
    assert (m["pe"], m["ni_ttm"], m["oe_yield"], m["value_ratio"], m["ev_ebitda"], m["ebit_ev"], m["fcf_ev"]) == (20.0, 4.0, 0.05, 1.0, 10.0, 0.05, 0.05)
    assert X.dearer({"pe": 10.0}, 12.0, None) == {"pe": 10.0} and "pe" not in X.dearer({"pe": 10.0}, -5.0, None)


def test_every_decision_has_its_reason_in_words():
    n = 0
    for sid, rows in DONE.items():
        for x in rows:
            n += 1
            assert R.rule(sid, x["rule"]), (sid, x["rule"])
            assert x["why"] and "?" not in x["why"] and "None" not in x["why"] and "nan" not in x["why"], (sid, x)
    assert n > 500
    for sid, d in DOC["styles"].items():
        for h in d["holdings"]:
            assert h["why"] and h["principle"] and h["how"] and set(h["plan"]) >= {"add", "exit", "wrong"} and "?" not in " ".join(str(v) for v in h["plan"].values()), (sid, h)


def test_rules_and_code_name_the_same_things():
    code = (ROOT / "source" / "is_styles.py").read_text()
    for sid in Z.ORDER:
        assert set(R.STYLES[sid]) == {"name", "who", "family", "file", "idea", "assets", "holds", "cash", "falls", "time", "cannot", "ours", "rules"}
        for rule, card in R.STYLES[sid]["rules"].items():
            assert '"%s"' % rule in code, rule
            assert card[0] and card[1] and card[2] in ("own", "quoted", "reported", "ours"), rule
    assert {r["family"] for r in R.STYLES.values()} == {f[0] for f in R.FAMILIES} and set(R.STYLES) == set(Z.ORDER)
    for t in L.FUNDS:
        assert S.NAMES[t][1] in S.CLASSES


def test_page_document():
    d = json.loads(json.dumps(DOC, allow_nan=False))
    assert d["order"] == list(Z.ORDER) and d["days_live"] == B2 - B1 and len(d["track"]["days"]) == B2 - B1 + 1
    for sid, x in d["styles"].items():
        assert abs(sum(x["mix"].values()) - 1) < 0.02 or x["mix"]["Bets on falls"] > 0, (sid, x["mix"])
        assert x["note"] and x["note_day"] <= d["as_of"]
        assert all(h["since"] <= d["as_of"] and h["rebuilt"] == (h["since"] <= d["live_from"]) for h in x["holdings"])
    assert d["styles"]["buffett"]["filing"]["period"] == "2024-09-30" and d["styles"]["graham"]["filing"] is None
    spy = [r for r in d["board"] if r["t"] == "SPY"]
    assert not spy or d["board"][0]["t"] == "SPY"                    # the S&P 500 first in every list
    assert "own picks" in d["what"]


def test_an_order_says_what_money_it_can_get():
    """what the page promises for the next close is what the book then does"""
    b = next(b for b in BOOKS if b.id == "turtles")
    books = [M.Book(c()) for c in Z.STYLES if c.id == "turtles"]
    said = done = 0
    for i in range(A, B2 + 1):
        want = {o["t"]: o["gets"] for o in V.orders(WORLD, books[0], i - 1, raw, {}) if "gets" in o} if i > A else {}
        got = {x["t"]: x["size"] for x in V.step(WORLD, books[0], i, raw) if x["what"] in ("bought", "sold short", "added", "added to the short")}
        for t, x in want.items():
            said += 1
            done += (x > 0) == (t in got)
    assert abs(books[0].nav - b.nav) < 1e-9 and said > 100 and done >= 0.97 * said, (said, done)


def test_ledger_of_a_day():
    x = V.ledger(WORLD, BOOKS, B2, {}, raw, {}, "now")
    assert x["day"] == WORLD.days[B2] and set(x["styles"]) == set(Z.ORDER) and json.dumps(x, allow_nan=False)


def test_record_carries_no_names():
    d = D.build(WORLD, BOOKS, A, [{"name": "a fall", "d": WORLD.days[700], "low": WORLD.days[760]}], {}, "1", "now")
    t = json.dumps(d, allow_nan=False)
    assert not re.search(r'"S\d{3}"', t) and set(d["styles"]) == set(Z.ORDER)


def test_dalio_is_always_in_and_graham_never_without_bonds():
    d = DOC["styles"]
    assert len(d["dalio"]["holdings"]) == 8 and d["dalio"]["mix"]["Cash (Treasury bills)"] < 0.10
    assert any(h["t"] == "IEF" for h in d["graham"]["holdings"]) and d["graham"]["mix"]["Bonds"] >= 0.2


def test_costs_by_era():
    assert M.cost("stock", "2000-06-01") > M.cost("stock", "2005-06-01") > M.cost("stock", "2020-06-01") > M.cost("fund", "2020-06-01")


if __name__ == "__main__":
    n = 0
    for name, fn in list(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
            n += 1
    print("%d tests passed" % n)
