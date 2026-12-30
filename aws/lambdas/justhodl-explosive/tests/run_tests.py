"""justhodl-explosive: the rules of a move, the repairs, the days after the record, the ranking and the document. Made-up series here only."""
import datetime
import json
import os
import random
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "source"))
import lambda_function as L  # noqa: E402
import xp_build as B  # noqa: E402
import xp_core as X  # noqa: E402

near = lambda a, b, e=1e-6: abs(a - b) < e  # noqa: E731


def test_a_pump_and_a_dump():
    c = [100.0] * 10 + [104, 116, 130, 140, 135, 118] + [118.0] * 4 + [117, 100, 90, 80, 82, 83] + [83.0] * 12
    big = [1e9] * len(c)
    up, dn = ([m for m in X.moves(c, big, [], 0.15) if m[0] == s] for s in (1, -1))
    assert len(up) == 1 and near(up[0][5], 0.40) and up[0][1:5] == [9, 11, 13, 15] and near(up[0][6], 0.16), up       # over when half is given back
    assert len(dn) == 1 and near(dn[0][5], 80 / 140 - 1) and dn[0][4] == 33, dn                                          # over ten sessions after its low
    assert not X.moves(c, [1e5] * len(c), [], 0.15)                          # nobody could trade it
    assert not [m for m in X.moves(c, big, [12], 0.15) if m[1] < 12 <= m[3]]  # a move across an unrecorded share count is dropped
    st = X.moves(c[:13], big, [], 0.15)[0]
    assert st[4] is None and near(st[5], 0.30) and X.as_of(up[0], c, 12) == st and X.as_of(up[0], c, 10) is None


def test_walk_can_stop_and_go_on():
    random.seed(4)
    c = [50.0]
    for _ in range(3000):
        c.append(max(1.0, c[-1] * (1 + random.gauss(0, 0.05))))
    for sign in (1, -1):
        whole = X.walk(c, 1, len(c), 0.15, sign)
        a, st, fl = X.walk(c, 1, 1500, 0.15, sign)
        b = X.walk(c, 1500, len(c), 0.15, sign, st, fl)
        assert a + b[0] == whole[0] and b[1:] == whole[1:] and len(whole[0]) > 50


def test_wrong_prices_and_share_counts():
    random.seed(1)
    c = [20.0]
    for _ in range(120):
        c.append(c[-1] * (1 + random.gauss(0, 0.004)))
    d, calm = [1e7] * 121, [0.002] * 121
    bad = list(c)
    bad[80] *= 1.12
    bad[81] *= 1.12
    out, fixed, _ = X.clean(bad, d, True, calm)
    assert sum(fixed) == 2 and near(out[80], bad[79]) and near(out[82], bad[82])
    assert sum(X.clean(bad, d, True, [0.05] * 121)[1]) == 0                   # the whole market moved that day: real
    assert sum(X.clean(bad, d, False, calm)[1]) == 0                         # a stock can do that
    busy = list(d)
    busy[80] = 9e7
    assert sum(X.clean(bad, busy, True, calm)[1]) == 0                       # heavy trading: real
    s = c[:60] + [x * 10 for x in c[60:]]
    assert X.clean(s, d, False, calm)[2] == [60] and X.clean(s, d[:60] + [9e7] + d[61:], False, calm)[2] == []


def test_scores_put_the_wild_on_top():
    P = {"calm": (0.0, 0.0, 0.0, 0.0, 0.1), "mid": (0.2, 0.2, 0.3, 0.3, 0.5), "wild": (0.5, 0.5, 1.0, 0.9, 1.5), "mid2": (0.2, 0.2, 0.3, 0.3, 0.5)}
    s = X.scores(P)
    assert s["wild"] == 100 and s["calm"] == 0 and s["mid"] == s["mid2"] == 50


def days(n, y=2025):
    d, out = datetime.date(y, 1, 1), []
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += datetime.timedelta(1)
    return out


def test_days_after_the_record():
    D = days(6)
    row = lambda t, p: {"t": t, "k": "stock", "nm": t, "se": None, "x": "NYSE", "i": 0, "n": 3, "all": 3, "p": p}  # noqa: E731
    live = {"A": [row("A", 100.0), [90.0, 95.0, 100.0], [1e7] * 3], "OLD": [row("OLD", 10.0), [10.0] * 3, [1e7] * 3]}
    # day 4 pays 2 (20 in the share count of today) and closes at 98: flat; day 5 is a 1-for-10 reverse split and closes at 1,078: +10%; OLD trades as NEW from day 5
    bar = lambda p, v: [0, 0, 0, p, v, p, p]  # noqa: E731
    tail = {D[3]: {"A": bar(98.0, 1e5), "OLD": bar(11.0, 1e6)}, D[4]: {"A": bar(1078.0, 1e4), "NEW": bar(12.1, 1e6)}, D[5]: {"A": bar(1078.0, 1e4), "NEW": bar(12.1, 1e6)}}
    B.extend(live, D[3:], tail, {"A": [(D[4], 0.1)]}, {"A": {D[3]: 20.0}}, {"NEW": "OLD"})
    a, b = live["A"][1], live["NEW"][1]
    assert near(a[3], 100.0, 1e-3) and near(a[4], 110.0, 1e-3) and near(a[5], 110.0, 1e-3), a
    assert "OLD" not in live and live["NEW"][0]["was"] == "OLD" and live["NEW"][0]["all"] == 6 and near(b[3], 11.0) and near(b[4], 12.1, 1e-3), b
    rows = [[D[4], "split", "A", "", 0.1, "N/A", "N/A"], [D[4], "tickerchangefrom", "NEW", "", None, "OLD", "N/A"], [D[4], "tickerchangefrom", "X", "", None, "X", "N/A"], ["2099-01-01", "split", "A", "", 9, "", ""]]
    assert L.since(rows, D[2], D[5]) == ({"A": [(D[4], 0.1)]}, {}, {"NEW": "OLD"})


def world():
    random.seed(9)
    D = days(900, 2023)
    live, moves = {}, {}
    for j in range(90):
        t = "SPY" if j == 0 else "S%02d" % j
        k = "etf" if j == 0 or j > 80 else "stock"
        v = 0.004 if j == 0 else 0.003 + 0.0006 * j
        c = [50.0]
        for _ in range(899):
            c.append(max(0.5, c[-1] * (1 + random.gauss(0, v))))
        n = 100 if t == "S79" else 900
        live[t] = [{"t": t, "k": k, "nm": t + " Inc", "se": "Tech", "x": "NYSE", "i": 900 - n, "n": n, "all": n, "p": c[-1]}, c[-n:], [5e6 if j != 5 else 1e4] * n]
        moves[t] = []
    return D, live, moves


def test_document():
    D, live, moves = world()
    head, back = B.unpack(B.pack({"day": D[-1], "days": D}, live))
    assert head["days"] == D and near(back["S10"][1][7], live["S10"][1][7], 1e-3)
    old = [["2023-01", 1, 2, 3, 4, 5, 6], [D[-1][:7], 9, 9, 9, 9, 9, 9]]
    doc, hist = B.build(back, D, moves, {"caps_musd": {"S70": 900}, "leaders": ["S70"]}, old, D[-1])
    R = [dict(zip(doc["fields"], r)) for r in doc["rows"]]
    by = {r["t"]: r for r in R}
    st = [r for r in R if r["kind"] == "stock" and r["score"] is not None]
    assert int(st[0]["t"][1:]) >= 70 and st[-1]["score"] < 25 and "S05" not in by, st[0]
    assert by["S79"]["score"] is None and by["S79"]["sessions"] == 100 and by["S70"]["cap"] == 900 and by["S70"]["leader"] == 1
    x = by["S78"]
    assert x["pump"] >= 0.15 and x["dump"] <= -0.15 and x["top_pump"] >= x["pump"] and x["pumps"] >= 3 and x["year"] > 0 and x["year_ago"] > 0
    now = [r for r in R if r["now"]]
    assert now and all(r["now_start"] and r["now_days"] >= 1 and r["now_best"] * r["now"] >= r["now_size"] * r["now"] - 1e-6 for r in now)
    assert doc["months"][0] == old[0] and doc["months"][-1][0] == D[-1][:7] and doc["months"][-1][3] >= 40 and len(doc["months"]) == 2
    h = hist["S78"]
    assert h and all(m[0] <= m[1] for m in h) and sum(len(v) for v in B.shards(hist).values()) == len(hist)
    json.dumps(doc, allow_nan=False)


def test_who_is_who():
    tk = {"columns": ["table", "ticker", "name", "exchange", "isdelisted", "category", "sector", "industry"], "rows": [
        ["SEP", "AAA", "AAA INC", "NYSE", "N", "Domestic Common Stock", "Tech", ""], ["SEP", "AAA.W", "AAA WTS", "NYSE", "N", "Domestic Common Stock Warrant", "", ""],
        ["SFP", "BULZ", "BANK OF MONTREAL ZC SP ETN", "NYSE", "N", "ETN", "", ""], ["SFP", "TQQQ", "PROSHARES ULTRAPRO QQQ", "NASDAQ", "N", "ETF", "", ""],
        ["SFP", "BSV", "VANGUARD SHORT-TERM BOND ETF", "NYSE", "N", "ETF", "", ""], ["SFP", "SH", "PROSHARES SHORT S&P500", "NYSE", "N", "ETF", "", ""], ["SFP", "CLOSE", "A CLOSED FUND", "NYSE", "N", "CEF", "", ""]]}
    et = {"columns": ["t", "n", "lev", "bear"], "rows": [["BULZ", "MicroSectors FANG and Innovation 3X", 3, None]]}
    u = B.universe(tk, et)
    assert {t: v["k"] for (_, t), v in u.items()} == {"AAA": "stock", "BULZ": "geared", "TQQQ": "geared", "BSV": "etf", "SH": "geared"} and u["sfp", "BULZ"]["nm"].startswith("MicroSectors")


if __name__ == "__main__":
    ts = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in ts:
        t()
    print("ok %d tests" % len(ts))
