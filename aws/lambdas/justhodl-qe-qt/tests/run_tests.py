"""QE and QT: the rules on made-up figures. What the holdings say, when a sign lights, that no later figure leaks into an earlier day, and that the page builds whole."""
import datetime as dt
import json
import math
import os
import random
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [os.path.join(HERE, "..", "source"), os.path.join(HERE, "..", "..", "..", "shared")]
import qq_build as B  # noqa: E402
import qq_core as C  # noqa: E402
import qq_facts as F  # noqa: E402

TODAY = "2027-01-02"


def span(a, b, step=1, only=None):
    d, e = C.day(a), C.day(b)
    while d <= e:
        if only is None or d.weekday() in only:
            yield d.isoformat()
        d += dt.timedelta(days=step)


WEEK = set(range(5))


def months(a, b):
    return [d for d in span(a + "-01", b + "-01") if d.endswith("-01")]


def world():
    """a whole made-up set of sources, smooth lines with a few big moves, the same every time"""
    rnd = random.Random(4)

    def walk(days, v, s, lo=None, hi=None):
        out = {}
        for d in days:
            v += rnd.gauss(0, s)
            v = max(lo, v) if lo is not None else v
            v = min(hi, v) if hi is not None else v
            out[d] = round(v, 4)
        return out
    days = list(span("1962-01-02", "2026-12-31", only=WEEK))
    since = lambda a: [d for d in days if d >= a]  # noqa: E731
    g = {"DGS30": {d: v for d, v in walk(since("1977-02-15"), 7, .05, 1, 15).items() if not "2002-02-19" <= d < "2006-02-09"}, "DGS20": walk(days, 4, .05, 1, 15), "DGS10": walk(days, 4, .05, .5, 15), "DFF": walk(days, 4, .03, 0, 19)}
    for i, d in enumerate(x for x in days if "2019-12-15" <= x <= "2020-03-09"):                                       # his sign, just before QE4
        g["DGS30"][d] = round(2.4 - .025 * i, 3)
    spx = {}
    for i, d in enumerate(since("1970-01-02")):
        spx[d] = round(90 * math.exp(i * .00027) * (1 + .06 * math.sin(i / 90)) * (.7 if "2008-10-01" <= d <= "2009-04-30" or "2020-03-01" <= d <= "2020-04-20" else 1), 2)
    g["spx"] = spx
    g["banks"], g["move"], g["dxy"], g["gold"] = walk(since("1992-07-01"), 90, .8, 20, 200), walk(since("2002-11-12"), 90, 2, 40, 250), walk(since("1971-01-04"), 100, .3, 70, 160), walk(since("2000-08-30"), 400, 4, 250, 5000)
    last = max(g["DGS30"])
    g["DGS30"].pop(last)
    g["y30now"] = {last: round(g["DGS30"][max(g["DGS30"])] + .05, 3)}
    g["DFEDTAR"] = {d: 5.5 - .25 * (int(d[:4]) % 9) for d in span("1982-09-27", "2008-12-15")}
    g["DFEDTARU"] = {d: .25 if d < "2015-12-17" or "2020-03-16" <= d < "2022-03-17" else 2.5 if d < "2020-03-16" else 4.0 if d < "2026-12-11" else 4.25 for d in span("2008-12-16", TODAY)}
    g["DFEDTARL"] = {d: round(v - .25, 2) for d, v in g["DFEDTARU"].items()}
    g["SOFR"] = {d: round(g["DFEDTARU"][d] - .05, 2) for d in since("2018-04-02")}
    for d in since("2019-09-16")[:5]:
        g["SOFR"][d] += 1
    g["IORB"] = {d: g["DFEDTARU"][d] - .1 for d in since("2021-07-29")}
    g["RRPONTSYD"] = walk(since("2003-02-07"), 200, 20, 0, 2400)
    g["VIXCLS"] = {d: 45.0 if "2008-09-29" <= d <= "2009-03-31" or "2020-03-01" <= d <= "2020-04-20" else 17.0 for d in since("1990-01-02")}
    g["T10YIE"] = walk(since("2003-01-02"), 2.3, .02, .1, 3)
    g["hy"], g["ccc"], g["ig"] = walk(since("1996-12-31"), 5, .05, 2.4, 20), walk(since("1996-12-31"), 9, .1, 5, 40), walk(since("1996-12-31"), 1.3, .02, .6, 6)
    g["ICSA"], g["MORTGAGE30US"] = walk(span("1967-01-07", "2026-12-26", 7), 300000, 6000, 180000, 900000), walk(span("1971-04-02", "2026-12-31", 7), 8, .06, 2.6, 18)
    mm = months("1960-01", "2026-11")
    g["SAHMREALTIME"], g["UNRATE"] = walk(mm, .1, .06, -.3, 3), walk(mm, 5, .1, 3.4, 12)
    g["PCEPILFE"] = {d: round(15 * math.exp(i * (.0012 if d < "2021" or d > "2026-06" else .0028)), 4) for i, d in enumerate(mm)}
    g["USREC"] = {d: 0 for d in mm}
    wk = list(span("2002-12-18", "2026-12-30", 7))
    bills, notes, mbs, h = 200000, 400000, 0, {k: {} for k in ("WSHOBL", "WSHONBNL", "WSHONBIIL", "WSHOICL", "WSHOMCB", "WSHOFADSL", "WSHOSHO", "WALCL")}
    for d in wk:
        k = C.phase(d)[0]
        if k == "QE":
            notes, mbs = notes + 9000, mbs + 7000
        elif k == "QT":
            notes, mbs = notes - 9000, mbs - 3500
        elif k == "RES":
            bills, mbs = bills + 9000, mbs - 3500
        row = (bills, notes, 20000, 3000, max(0, mbs), 0)
        for s, v in zip(("WSHOBL", "WSHONBNL", "WSHONBIIL", "WSHOICL", "WSHOMCB", "WSHOFADSL"), row):
            h[s][d] = v
        h["WSHOSHO"][d] = sum(row)
        h["WALCL"][d] = sum(row) + 250000
    g.update(h)
    g["WRESBAL"], g["TLAACBW027SBOG"], g["WTREGEN"] = {d: 2700000 for d in wk}, {d: 24000 for d in wk}, walk(wk, 500000, 20000, 20000, 1800000)
    g["SWPT"], g["WLCFLPCL"] = {d: 200000 if "2008-10" <= d <= "2009-03" else 100 for d in wk}, {d: 40000 if "2020-03-15" <= d <= "2020-06" else 5000 for d in wk}
    bm = [d[:7] for d in months("1999-12", "2026-10")]
    g["world"] = {a: {"own": {m: 900 + j * 3 + i for i, m in enumerate(bm)}, "usd": {m: 1000 + i for i, m in enumerate(bm)}} for j, a in enumerate(F.BANKS)}
    g["world"]["US"].pop("usd")
    g["world"]["US"]["own"] = {**{"%d-%02d" % (y, q): 420 + y - 1995 for y in range(1995, 2000) for q in range(1, 13)}, **g["world"]["US"]["own"]}
    g["gc"] = {"dates": [d for d in since("1998-01-05") if d < "2018-04-02"]}
    g["gc"]["values"] = [3.0] * len(g["gc"]["dates"])
    g["tone"] = {"hist": {"FED": ["1996-06", [round(math.sin(i / 9) / 2, 2) for i in range(366)]]}}
    au = [d for d in months("1980-01", "2026-12")]
    g["auctions"] = {"buckets": ["10-Year", "30-Year"], "cols": {"d": au, "b": [i % 2 for i in range(len(au))], "k": ["C"] * len(au), "cov": [2.4 + .3 * math.sin(i / 7) for i in range(len(au))]}}
    g["buyhist"] = {"d": wk, "repo": [60.0 if "2019-09-18" <= d <= "2020-06" else 0.0 for d in wk]}
    g["buying"] = {"plan": {"from": "2026-12-14", "to": "2027-01-14", "amounts": {"reserve": 10.0, "reinvest": 12.4}, "done": 11.2, "left": 11.2, "next": {"d": "2027-01-05", "max": 2.8}}, "recent": [{"side": 1, "d": "2026-12-28", "bn": 1.5}, {"side": 1, "d": "2026-12-21", "bn": 4.2}],
                   "last_day": {"d": "2026-12-28", "bought": 1.5}, "due": {"d30": 231.0, "d90": 570.4, "d365": 1061.7, "as_of": "2026-12-30"}}
    return g


G = world()
READ = C.read(G)


def rows(bills=0, notes=0, mbs=0, n=14):
    """n weeks in which the three kinds grow by these billions a week"""
    return [("x", {"bills": 200 + bills * i, "notes": 4000 + notes * i, "tips": 300, "mbs": 2000 + mbs * i, "agency": 0, "all": 6500 + (bills + notes + mbs) * i, "total": 6700}) for i in range(n)]


def test_what_the_holdings_say():
    st = lambda res=False, **k: C.state(rows(**k), 13, res)[0]  # noqa: E731
    assert st(notes=20, mbs=10) == "QE" and st(notes=-10, mbs=-4) == "QT" and st(bills=10, mbs=-4) == "RES" and st() == "STEADY"
    assert st(bills=2.3, mbs=-3) == "STEADY" and st(True, bills=2.3, mbs=-3) == "RES", "small bill purchases are only seen in the Fed's own plan"
    assert st(bills=-10, notes=10) == "QE", "Twist-like buying of long bonds reads as QE in the data; the Fed's own dates come first"
    assert C.state(rows(), 5) == (None, None, None)


def test_the_programs_follow_each_other():
    p = F.PROGRAMS
    assert all(x["b"] is None or x["a"] < x["b"] for x in p) and all(a["b"] < b["a"] or b["id"] == "qe3" for a, b in zip(p, p[1:])) and [x["id"] for x in p if x["b"] is None] == [p[-1]["id"]]
    assert all(x["said"] <= x["a"] and x["u"].startswith("https://www.") and ("newyorkfed.org" in x["u"] or "federalreserve.gov" in x["u"]) for x in p)
    assert C.phase("2008-11-24")[0] == "STEADY" and C.phase("2013-01-15")[1]["id"] == "qe3" and C.phase("2018-06-01")[0] == "QT" and C.phase("2026-09-01")[0] == "STEADY" and C.phase("2026-12-20")[1]["id"] == "res3"
    assert all(any(q["said"] == d for q in p) for n, d, k in F.STARTS)


def test_his_sign():
    days = list(span("2000-01-03", "2010-12-31", only=WEEK))
    rnd, v, y = random.Random(1), 5.0, {}
    for d in days:
        v += rnd.gauss(0, .05)
        y[d] = v
    k = days[-60:]
    for i, d in enumerate(k):                                                                                           # a fall of a point in 40 days, then flat
        y[d] = y[days[-61]] - min(i, 40) * .025
    ch, z, nm = C.dumps(y)
    assert z[days[-61]] > -C.DUMP_Z and z[k[40]] < -2 and abs(ch[k[40]] + 1) < 1e-9 and .2 < nm[k[40]] < .5
    whole = C.dumps({d: q for d, q in y.items() if d <= k[20]})
    assert whole[1][k[20]] == z[k[20]], "a day's reading never changes when later days come in"


def test_signs_use_only_what_was_out():
    cal = list(span("2020-01-01", "2020-06-30", only=WEEK))
    x = C.lay({"2020-01-01": 1, "2020-02-01": 2}, cal, lag=58, most=75)
    assert x[cal.index("2020-02-26")] is None and x[cal.index("2020-02-28")] == 1 and x[cal.index("2020-03-27")] == 1 and x[cal.index("2020-03-30")] == 2
    cal2, S2, _ = READ
    cut, old = "2019-12-31", {}
    for a, b in G.items():
        old[a] = {d: v for d, v in b.items() if d <= cut} if isinstance(b, dict) and b and all(len(str(q)) == 10 and str(q)[4] == "-" for q in list(b)[:3]) else b
    old["y30now"] = {}
    cal1, S1, _ = C.read(old)
    n = len(cal1)
    for s in ("y30", "rate", "infl", "vix", "spx", "banks", "hy", "ccc", "ig", "move", "mtg", "be", "claims", "sahm", "cut", "repo", "res", "rrp", "tga", "win", "swap"):
        assert S1[s]["on"][-300:] == S2[s]["on"][n - 300:n], s


def test_lit_for_half_a_year_and_counted_once():
    on = [False] * 50 + [True] + [False] * 30 + [True] + [False] * 300
    lit = C.held(on)
    assert not lit[49] and lit[50] and lit[81 + C.HOLD] and not lit[82 + C.HOLD] and C.spells(on) == [[50, 81]] and C.held([None, None, False, True])[:2] == [None, None]


def test_the_record():
    cal, S, X = READ
    T = C.Test(cal)
    z = [q for q in T.lights(S["y30"]["on"]) if "2019-12-15" <= q["b"] <= "2020-03-15"]
    assert z and z[-1]["to"] == "QE4" and z[-1]["kind"] == "QE", z
    assert T.early(S["y30"]["on"], T.at("2020-03-15")) >= 1 and not any(T.busy[T.at(q["a"])] for q in T.lights(S["y30"]["on"]))
    lv = C.levels(S)
    assert set(lv[T.at("2008-01-01"):]) <= {0, 1, 2, None} and sum(r["days"] for r in C.level_test(T, lv)) == len(T.days(lv))
    i = T.at("2024-06-03")
    assert lv[i] in (0, 1), "with inflation over the line the level never reads QE likely"


def test_the_page_builds_whole():
    doc, hist = B.build(TODAY, "2027-01-02T14:10:00Z", G, ["gold"])
    for x in (doc, hist):
        t = json.dumps(x, allow_nan=False)
        assert "None" not in t and "nan" not in t.lower().replace("finance", "").replace("financial", "")
    n = doc["now"]
    assert n["state"] == "RES" and n["since"] == "2026-12-14" and "not QE" in n["line"] and n["bought"]["week"] == 1.5 and n["plan"]["next"] == "2027-01-05"
    assert [x["k"] for x in n["rows"]] == ["all", "treas", "mbs", "bills", "total"] and len(doc["next"]["signs"]) == len(C.SIGNS) and doc["next"]["signs"][0]["k"] == "y30"
    assert len(doc["programs"]) == len(F.PROGRAMS) and all(p["chg"] > 0 for p in doc["programs"] if p["k"] == "QE") and all(p["chg"] < 0 for p in doc["programs"] if p["k"] == "QT")
    assert [c["k"] for c in doc["crises"]] == ["1998", "2008", "2019", "2020"] and doc["kept"] == ["gold"] and doc["world"]["rows"][0]["a"] == "US"
    assert len({len(v) for k, v in hist["own"].items()}) == 1 and hist["old"]["m"][0] == "1995-01"
    for s in json.dumps(doc, ensure_ascii=False).split('"'):
        assert "\u2014" not in s and "\u2013" not in s, s


def test_the_state_follows_the_fed_and_then_the_data():
    off = {**G, "buying": {**G["buying"], "plan": {**G["buying"]["plan"], "from": "2027-02-12", "amounts": {"reserve": 0, "reinvest": 12.4}}}}
    H = C.holdings(off)
    assert B.now_of("2027-02-20", H, off["buying"])["state"] == "STEADY"
    d, last, more = H[-1][0], dict(H[-1][1]), []
    for i in range(1, 30):                                                                                              # the Fed starts buying long bonds
        last = {**last, "notes": last["notes"] + 15, "all": last["all"] + 15, "total": last["total"] + 15}
        more.append((C.shift(d, 7 * i), last))
    q = B.now_of(more[-1][0], H + more, {"plan": {}, "recent": []})
    assert q["state"] == "QE" and "2026-12-20" < q["since"] < "2027-03-01", (q["state"], q["since"])


def fixture(path):
    """the made-up page's two documents, for tests/qe-qt-page.test.js"""
    import gzip
    doc, hist = B.build(TODAY, "2027-01-02T14:10:00Z", G, [])
    with open(path, "wb") as f:
        f.write(gzip.compress(json.dumps({"data/qe-qt.json": doc, "data/qe-qt/history.json": hist}, separators=(",", ":"), ensure_ascii=False).encode(), 9, mtime=0))


if __name__ == "__main__" and sys.argv[1:2] == ["fixture"]:
    fixture(sys.argv[2])
elif __name__ == "__main__":
    for name, f in list(globals().items()):
        if name.startswith("test_") and callable(f):
            f()
            print("ok", name)
