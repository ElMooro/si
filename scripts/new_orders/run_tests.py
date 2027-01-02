"""The readers and the sums of the New orders engine on small made-up answers: python3 scripts/new_orders/run_tests.py (no key, no network)"""
import math
import os
import sys

sys.path[:0] = [os.path.dirname(os.path.abspath(__file__))]
import numpy as np  # noqa: E402

import cbi  # noqa: E402
import china  # noqa: E402
import gauges as G  # noqa: E402
import measure as M  # noqa: E402
import run as R  # noqa: E402
import sources as X  # noqa: E402
import tickers as K  # noqa: E402
import trial as Y  # noqa: E402


def months(a, n):
    return [M.month(M.at(a) + i) for i in range(n)]


def test_cbi():
    page = "<p>13 January 2027 Webinar</p> Not yet a member? <h1>x</h1> 17 December 2025 <p>Total order books were reported as below normal in December but improved from last month (-32%, from -37% in November).</p> The long-run average (-14%)."
    assert cbi.read(page) == {"2025-12": -32.0, "2025-11": -37.0}
    q = "Not yet a member 24 January 2023 However, the volume of total order books fell further below normal (balance of -17%, from -6% in October)."
    assert cbi.read(q) == {"2023-01": -17.0, "2022-10": -6.0}                 # the quarterly release looks three months back
    assert cbi.read("Not yet a member 20 May 2021 Export order books (-17%) were unchanged from April (-18%)") == {}


def test_china():
    head = "<tr><td>Unit: %</td></tr><tr><td></td><td>PMI</td><td></td></tr><tr><td>Production Index</td><td>New Order Index</td><td>Raw Materials</td></tr>"
    rows = "".join("<tr><td>%s</td><td>50.1</td><td>51.0</td><td>%s</td><td>47</td></tr>" % x for x in (("2025-November", "49.2"), ("December", "50.8"), ("2026-January", "49.2"), ("February", "48.6")))
    assert china.read("<table>" + head + rows + "</table>") == {"2025-11": 49.2, "2025-12": 50.8, "2026-01": 49.2, "2026-02": 48.6}
    assert china.links('<a href="./202612/t1_2.html">23.Purchasing Managers’ Index for November 2026</a>') == [china.BASE + "202612/t1_2.html"]


def test_readers():
    c = "REF_AREA,FREQ,MEASURE,ACTIVITY,TIME_PERIOD,OBS_VALUE\nUSA,M,OI,C,2026-11,12.7\nAUS,Q,OI,C,2026-Q4,-1\nDEU,Q,OI,C,2026-Q4,3\nDEU,M,OI,C,2026-11,-1.2\n"
    v, f = X.oecd(c)
    assert v == {"USA:oi": {"2026-11": 12.7}, "AUS:oi": {"2026-12": -1.0}, "DEU:oi": {"2026-11": -1.2}} and f["AUS:oi"] == "Q" and f["DEU:oi"] == "M"
    assert X.moea("h,h,h,h,h,h\na,00,b,11511,130976,u\na,99,b,11511,5,u\n") == {"TWN:orders": {"2026-11": 130976.0}}
    assert X.buba('"",k\n2026-10,87.9,Provisional value\n2026-11,.,x\n') == {"2026-10": 87.9}
    assert X.pxweb({"data": [{"key": ["TOTALA", "B+C", "2026M10"], "values": ["101.1"]}, {"key": ["TOTALA", "B+C", "2026M11"], "values": [".."]}]}) == {("TOTALA", "B+C"): {"2026-10": 101.1}}
    s = X.splice({m: 50.0 for m in months("1999-01", 24)}, {m: 100.0 for m in months("2000-01", 24)})
    assert s["1999-05"] == 100.0 and s["2001-12"] == 100.0
    d = {"object": {"coordinate": "1.2.2.1.0.0.0.0.0.0", "vectorDataPoint": [{"refPer": "2026-10-01", "value": 82377113.0}]}}
    assert X.statcan([d]) == {"CAN:orders": {"2026-10": 82377.113}}
    assert X.found({"series": {"A.B": {"obs": [["2026-10", 5.0]]}}}, "A.B") == {"2026-10": 5.0}
    assert len(X.seed()["china"]) >= 179 and len(X.seed()["cbi"]) >= 90


def test_months():
    import calendar
    import time
    t = lambda x: calendar.timegm(time.strptime(x, "%Y-%m-%d %H:%M"))  # noqa: E731
    for stamp, month in (("2026-12-31 17:05", "2026-12"), ("2026-11-30 23:00", "2026-12"), ("2026-11-30 15:00", "2026-12"), ("2026-10-31 18:30", "2026-11"), ("2026-12-01 05:00", "2026-12"),
                         ("2026-12-31 00:00", "2026-12"), ("1998-07-31 13:30", "1998-07"), ("2003-10-31 14:30", "2003-10")):
        assert X.month_of(t(stamp)) == month, stamp


def test_measure():
    x = M.line({m: 100 * 1.01 ** i for i, m in enumerate(months("2000-01", 60))})
    y = M.reading(x, "amt")
    assert abs(y[M.last(y)] - 100 * (1.01 ** 12 - 1)) < 1e-9
    f = M.facts(x, "amt")
    assert f["m"] == "2004-12" and f["ph"] in ("up_fast", "up_slow") and not f["q"] and f["from"] == "2000-01"
    assert M.phase(np.r_[np.full(5, np.nan), 3., 2.5, 2.2, 1.]) == "up_slow" and M.phase(np.array([-5., -4, -3, -2])) == "down_less" and M.phase(np.array([-1., -2, -3, -4])) == "down_fast"
    q = M.line({m: float(i) for i, m in enumerate(months("2000-03", 120)) if i % 3 == 0})
    assert M.gap(q) == 3 and np.isfinite(M.held(q)[M.at("2000-04")]) and np.isnan(M.held(q)[M.at("2010-06")])
    a = {"a": M.line({m: 10. + (i >= 12) for i, m in enumerate(months("2020-01", 24))}), "b": M.line({m: 20. for m in months("2020-01", 24)})}
    m, whole, d, rest = M.shares(a, a["a"] + a["b"])
    assert m == "2021-12" and abs(whole - 100 / 30) < 1e-9 and abs(d["a"] - 100 / 30) < 1e-9 and abs(rest) < 1e-9


def test_trial():
    rng = np.random.default_rng(1)
    n, s = 480, np.full(M.N, np.nan)
    i0 = M.at("1985-01")
    z = np.convolve(rng.normal(size=n + 5), np.ones(6) / 6, "valid")
    s[i0:i0 + n] = z
    px = np.full(M.N, np.nan)
    px[i0:i0 + n] = 100 * np.exp(np.cumsum(.005 + .03 * np.r_[0, z[:-1]] + .01 * rng.normal(size=n)))      # a market that follows the sign a month later
    f = Y.ahead(px, 3)
    a, b = (Y.slope(s[M.at(x):M.at(y) + 1], f[M.at(x):M.at(y) + 1], 2) for x, y in (Y.ERA["then"], Y.ERA["since"]))
    assert a[1] > 2 and b[1] > 2 and Y.verdict(a, b) == "both" and Y.verdict((1, 3), (-1, -3)) == "since" and Y.verdict(None, b) == "short"
    assert Y.luck({"s": s}, {3: f}, 40)[0] == 1
    w = Y.own_past(s)
    assert np.isnan(w[i0 + 58]) and np.isfinite(w[i0 + 59])                  # nothing is judged before five years of its own past
    late = s.copy()
    late[i0 + 200:] += 50
    assert np.array_equal(Y.own_past(late)[i0 + 59:i0 + 200], w[i0 + 59:i0 + 200])      # later figures never change an earlier judgement
    rec = np.zeros(M.N)
    rec[M.at("2008-01"):M.at("2009-07")] = 1
    bal = M.line({m: (-5. if "2007-09" <= m <= "2009-06" or "2012-01" <= m <= "2012-08" else 5.) for m in months("2000-01", 300)})
    r = Y.recessions(bal, "bal", rec, lag=1)
    assert r["rows"][0][0] == "2008-01" and r["rows"][0][1] is not None and len(r["false"]) == 1 and r["false"][0].startswith("2012") and not r["on"]
    v = np.full(M.N, np.nan)
    v[i0:i0 + n] = [100. * 1.002 ** k for k in range(n)]
    t = Y.tide(s, "bal", v)
    assert len(t) == 25 and t[6][0] == 0


def test_tickers():
    tv = {"lists": [{"id": "1", "name": "New Orders", "symbols": ["###US", "ECONOMICS:USFO", "FRED:AMTMNO", "ECONOMICS:XXNO"]}, {"id": "2", "name": "Gold", "symbols": ["COMEX:GC1!"]}, {"id": "3", "name": "Countries Factory orders", "symbols": ["ECONOMICS:USFO"]}]}
    L, where = K.rows(tv)
    assert [x["name"] for x in L] == ["New Orders", "Countries Factory orders"] and where["ECONOMICS:USFO"] == ["New Orders", "Countries Factory orders"] and "COMEX:GC1!" not in where
    x = M.line({m: 100. + i for i, m in enumerate(months("2000-01", 320))})
    lines = {"us:AMTMNO": x, "USA:oi": x}
    _, rows = R.his(lines, tv, lambda ids: {})
    assert [(r["t"], r["also"], r["how"]) for r in rows] == [("ECONOMICS:USFO", ["FRED:AMTMNO"], "same"), ("ECONOMICS:XXNO", [], "none")]
    for s, (name, sid, how, note) in K.T.items():
        assert name and how in ("same", "stand", "calc", "other") and (sid or note) and (how == "same" or note), s
    assert all(len(v) == 5 for v in G.ALL.values()) and all(G.unit(k) in ("$m", "C$m", "Ybn", "ix", "pt") for k in G.ALL)


if __name__ == "__main__":
    n = 0
    for k, f in list(globals().items()):
        if k.startswith("test_"):
            f()
            n += 1
    assert math.isfinite(n)
    print("%d tests passed" % n)
