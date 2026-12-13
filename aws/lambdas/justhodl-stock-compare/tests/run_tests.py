"""Tests for justhodl-stock-compare (no network): python3 tests/run_tests.py"""
import gzip
import io
import json
import random
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(HERE / "source"), str(HERE.parents[2] / "aws" / "shared")]
import sc_core as C  # noqa: E402
import lambda_function as L  # noqa: E402

FAILS = []


def check(name, cond, info=""):
    print(("ok   " if cond else "FAIL ") + name + ("" if cond else "  " + str(info)))
    if not cond:
        FAILS.append(name)


def quarters(n, end="2026-09-30"):
    out, d = [], date.fromisoformat(end)
    for i in range(n):
        e = d - timedelta(days=91 * (n - 1 - i))
        out.append({"fy": e.year, "q": (e.month - 1) // 3 + 1, "start": "", "end": e.isoformat(),
                    "filed": (e + timedelta(days=35)).isoformat()})
    return out


def fh_doc(shares, rev, eps, ni, ocf=None, capex=None, n=None):
    qs = quarters(n or len(rev))
    cellsv = lambda arr: [[v, q["filed"]] for v, q in zip(arr, qs)]
    items = {"revenue": {"q": cellsv(rev)}, "eps_diluted": {"q": cellsv(eps)}, "net_income": {"q": cellsv(ni)},
             "shares_outstanding": {"q": [[v, q["filed"], v, q["filed"]] for v, q in zip(shares, qs)]}}
    if ocf:
        items["operating_cash_flow"] = {"q": cellsv(ocf)}
        items["capex"] = {"q": cellsv(capex)}
    return {"schema": "fundamentals-history.v1", "years": [], "quarters": qs, "items": items, "metrics": {"q": {}}}


# ---------------------------------------------------------------- share counts
shares = [100e6, 100e6, 101e6, 102e6, 104e6, 105e6, 108e6, 110e6, 115e6]
fh = fh_doc(shares, [10] * 9, [1] * 9, [1] * 9)
sc = C.share_counts(fh, "2026-11-20")
check("share count 1 year = newest against four quarters back", abs(sc["chg"]["y1"] - 100 * (115 / 104 - 1)) < 0.01, sc["chg"])
check("share count 1 quarter", abs(sc["chg"]["q1"] - 100 * (115 / 110 - 1)) < 0.01, sc["chg"])
check("share count 6 months", abs(sc["chg"]["m6"] - 100 * (115 / 108 - 1)) < 0.01, sc["chg"])
# newest count filed 2026-11-04: inside the last month, outside the last week
check("1 month moves when a new count was filed in the month", abs(sc["chg"]["m1"] - 100 * (115 / 110 - 1)) < 0.01 and sc["new_count_in"]["m1"], sc)
check("1 week stays flat with no new count that week", sc["chg"]["w1"] == 0.0 and sc["new_count_in"]["w1"] is False, sc)
check("a count filed after today is not known yet", C.share_counts(fh, "2026-10-01")["newest"]["end"] == "2026-09-30")
check("no shares -> None", C.share_counts(fh_doc([None] * 9, [10] * 9, [1] * 9, [1] * 9), "2026-11-20") is None)
check("share read word", C.share_read(sc, {})[0] == "heavy dilution")

# ---------------------------------------------------------------- fundamentals
f = C.fundamentals(fh_doc([100] * 8, [10, 10, 10, 10, 12, 12, 12, 12], [0.5] * 8, [5] * 8, [8] * 8, [-2] * 8), 40.0, 100)
check("P/E from the last four quarters of EPS", f["pe"] == 20.0, f)
check("P/S from the last four quarters of sales", f["ps"] == round(4000 / 48, 1), f)
check("sales growth over the four quarters before", f["rev_ttm_yoy"] == 20.0, f)
check("free cash flow = cash from operations minus capital spending", f["pfcf"] == round(4000 / 24, 1), f)
fl = C.fundamentals(fh_doc([100] * 8, [10] * 8, [-0.5] * 8, [-5] * 8), 40.0, 100)
check("a loss leaves P/E empty and says loss", fl["pe"] is None and fl["loss"], fl)

# ---------------------------------------------------------------- price history
xs = [100 * (1.002 ** i) for i in range(300)]
check("rising series is an uptrend", C.trend(xs)["label"] == "up")
check("falling series is a downtrend", C.trend(list(reversed(xs)))["label"] == "down")
check("too short -> no trend", C.trend(xs[:100]) is None)
days = [(date(2025, 1, 1) + timedelta(days=i)).isoformat() for i in range(400)]
at = L.closes_at_fn(days, [100.0 + i for i in range(400)])
check("1 year return from the close a year back", at(365) == (134.0, 499.0), at(365))
jumpy = [100.0] * 200 + [50.0] * 200
check("an unadjusted halving is refused", L.closes_at_fn(days, jumpy)(365) is None)

# ---------------------------------------------------------------- industry and verdict
mk = lambda t, cap, ni, rev, before, ret: {"t": t, "mcap": cap, "ni_ttm": ni, "rev_ttm": rev, "rev_before": before,
                                         "fcf_ttm": ni, "pe": cap / ni if ni > 0 else None, "ps": cap / rev,
                                         "rev_ttm_yoy": 100 * (rev / before - 1), "net": 100 * ni / rev, "sh_y1": 0.0,
                                         "eps_q_yoy": 10.0, "ret": {"y1": ret, "m6": ret / 2}}
ms = [mk("A", 1000, 50, 400, 300, 40), mk("B", 300, 10, 200, 190, 5), mk("C", 100, -5, 100, 100, -10),
      mk("D", 50, 2, 40, 40, 0), mk("E", 20, 1, 30, 30, 1)]
a = C.aggregate(ms)
check("industry P/E = total value over total earnings", a["pe"] == round(1470 / 58, 1), a)
check("industry P/S = total value over total sales", a["ps"] == round(1470 / 770, 1), a)
check("industry return is size weighted", abs(a["ret"]["y1"] - round((1000 * 40 + 300 * 5 - 1000 + 0 + 20) / 1470, 1)) < 0.11, a["ret"])
r = C.rank_in("A", ms)
check("rank 1 and leader", r["rank"] == 1 and r["leader"] and r["of"] == 5, r)
check("size classes", C.size_class(5e11) == "mega cap" and C.size_class(5e8) == "small cap" and C.size_class(1e8) == "micro cap")
check("fund for an industry with its own fund", C.fund_for("Technology", "Semiconductors")["t"] == "SMH")
check("sector fund otherwise", C.fund_for("Technology", "Consumer Electronics")["t"] == "XLK")
strong = {"t": "A", "ret": {"m6": 30, "y1": 60}, "trend": {"label": "up"}, "sh_y1": -3, "mcap": 1e12, "smart": "BUYING"}
vs = {"rev_growth": [40, 10, 30, "pts"], "pe": [20, 30, -33, "pct"], "net": [30, 15, 15, "pts"]}
fund = {"t": "SMH", "ret": {"m6": 5, "y1": 10}, "trend": {"label": "up"}, "agg": {"rev_growth": 20, "pe": 25}}
bench = {"ret": {"m6": 4, "y1": 8}, "trend": {"label": "up"}, "agg": {"rev_growth": 8, "pe": 23}}
v = C.verdict(strong, vs, fund, bench)
check("strong stock -> hold the stock", v["choice"] == "stock" and v["stock_score"] >= 2, v)
weak = {"t": "B", "ret": {"m6": -20, "y1": -30}, "trend": {"label": "down"}, "sh_y1": 9, "mcap": 5e9, "smart": "SELLING"}
v2 = C.verdict(weak, {"rev_growth": [0, 10, -10, "pts"]}, fund, bench)
check("weak stock in a good industry -> the fund", v2["choice"] == "fund", v2)
badfund = {"t": "KRE", "ret": {"m6": -10, "y1": -15}, "trend": {"label": "down"}, "agg": {"rev_growth": 2, "pe": 10}}
v3 = C.verdict(weak, {}, badfund, bench)
check("weak stock and weak fund -> the S&P 500", v3["choice"] == "sp500", v3)
check("verdict says it is not a forecast", "not a forecast" in v["caveat"])

# ---------------------------------------------------------------- retail attention
views = [[(date(2025, 11, 1) + timedelta(days=i)).isoformat(), 1000] for i in range(400)]
for row in views[-7:]:
    row[1] = 3000
att = C.attention(views, "2026-12-06")
check("views tripled -> surging", att["label"] == "surging" and att["ratio"] == 3.0, att)
check("too few days -> None", C.attention(views[:50], "2026-12-06") is None)
rr = C.retail_read(att, {"mentions": 50, "change_pct": 120, "rank": 9}, {"bull_pct": 70, "classified": 20}, None, 4.2)
check("retail read never claims buying or selling", "bought or sold" in rr["note"] and "buy" not in rr["line"].lower(), rr)
check("retail level high and rising", rr["level"] == "high and rising", rr)


# ---------------------------------------------------------------- the whole run on a fake bucket
class Missing(Exception):
    response = {"Error": {"Code": "NoSuchKey"}}


class FakeS3:
    def __init__(self, files):
        self.files, self.puts = files, {}

    def get_object(self, Bucket, Key):
        if Key in self.puts:
            return {"Body": io.BytesIO(self.puts[Key])}
        if Key not in self.files:
            raise Missing()
        return {"Body": io.BytesIO(self.files[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.puts[Key] = Body


def eod(sym, drift, n=400, seed=1):
    rnd = random.Random(seed)
    t0 = int(datetime(2025, 11, 10, 21, tzinfo=timezone.utc).timestamp() * 1000)
    p, rows = 50.0, []
    for i in range(n):
        p *= 1 + drift + rnd.gauss(0, 0.01)
        rows.append([t0 + i * 86400000, p, p, p, p, 1e6, p, 100])
    return gzip.compress(json.dumps({"ticker": sym, "adjusted": True, "fields": ["t", "o", "h", "l", "c", "v", "vw", "n"], "rows": rows}).encode())


files = {}
cols = ["t", "n", "sec", "ind", "mcap", "score", "verdict"]
rows = []
for i in range(8):
    t = "S%d" % i
    rows.append([t, "Stock %d" % i, "Technology", "Semiconductors", 1e9 * (10 - i), 0, "BUYING" if i == 0 else "NEUTRAL"])
    files[L.EOD % t] = eod(t, 0.002 - 0.0006 * i, seed=i)
    sh = [100e6 * (1 + 0.01 * i) ** k for k in range(9)]
    files[L.FH % t] = gzip.compress(json.dumps(fh_doc(sh, [10e6 * (1.05 ** k) for k in range(9)], [0.1] * 9, [1e6] * 9)).encode())
for fsym, d in (("SPY", 0.0005), ("SMH", 0.001), ("XLK", 0.0008)):
    files[L.EOD % fsym] = eod(fsym, d, seed=99)
files[L.SMART] = json.dumps({"columns": cols, "rows": rows}).encode()
files[L.FLOWS] = json.dumps({"cols": ["ticker", "sh_yoy_pct"], "rows": [["S1", 4.0]]}).encode()
files[L.SP500] = json.dumps({"valuation": {"pe_ttm": {"agg": 23.0}, "ps_ttm": {"agg": 3.3}}, "growth": {"revenue_yoy_pct": {"agg": 9.0}}}).encode()
files[L.ORDER] = json.dumps({"leaders": ["S2"]}).encode()
files[L.RETAIL] = json.dumps({"communities": {"all-stocks": {"rows": [{"symbol": "S0", "mentions": 40, "mentions_24h_ago": 10, "mention_change_pct": 300, "provider_rank": 3}]}}}).encode()

calls = []


def fake_http(url, timeout=40, tries=3, headers=None):
    calls.append(url)
    if "query.wikidata.org" in url:
        return {"results": {"bindings": [{"ticker": {"value": "S0"}, "article": {"value": "https://en.wikipedia.org/wiki/Stock_Zero"}},
                                         {"ticker": {"value": "S1"}, "article": {"value": "https://en.wikipedia.org/wiki/One"}},
                                         {"ticker": {"value": "S1"}, "article": {"value": "https://en.wikipedia.org/wiki/Other"}}]}}
    start = url.split("/daily/")[1].split("/")[0][:8]
    d0 = date(int(start[:4]), int(start[4:6]), int(start[6:8]))
    return {"items": [{"timestamp": (d0 + timedelta(days=i)).strftime("%Y%m%d00"), "views": 500 if i < 390 else 2000} for i in range(400)]}


L.http_json = fake_http
s3 = FakeS3(files)
summary, inds, per = L.run(s3, now=datetime(2026, 12, 13, 23, 40, tzinfo=timezone.utc), limit=8, log=lambda *_: None)
check("all 8 stocks built", summary["n_stocks"] == 8, summary)
check("one document per stock", sum(1 for k in s3.puts if k.startswith("data/stock-compare/t/")) == 8)
d0 = per["S0"]
check("fund is the industry fund", d0["fund"]["t"] == "SMH", d0["fund"])
check("compared with its industry (8 stocks)", d0["group"]["level"] == "industry" and d0["industry_avg"]["n"] == 8, d0["group"])
check("share windows present", set(d0["shares"]["windows"]) == {"w1", "m1", "q1", "m6", "y1"}, d0["shares"])
check("leader list is used", per["S2"]["rank"]["leader"], per["S2"]["rank"])
check("a ticker with two articles is left out of Wikipedia", d0["retail"]["wikipedia"] and per["S1"]["retail"]["wikipedia"] is None,
      (d0["retail"]["wikipedia"], per["S1"]["retail"]["wikipedia"]))
check("Reddit mentions attached", d0["retail"]["reddit"]["mentions"] == 40)
check("verdict log written", any(k.startswith("data/stock-compare/verdicts/") for k in s3.puts))
check("wiki bank written", L.WIKI_BANK in s3.puts)
check("summary keeps S&P 500 first figures", summary["sp500"]["agg"]["pe"] == 23.0)
n_first = len(calls)
calls.clear()
L.run(s3, now=datetime(2026, 12, 13, 23, 40, tzinfo=timezone.utc), limit=8, log=lambda *_: None)
check("a second run the same day asks Wikipedia for nothing new", len(calls) == 0, (n_first, calls[:3]))
json.dumps(per, allow_nan=False)
check("documents are plain JSON (no NaN)", True)


# ---------------------------------------------------------------- slim bank files, stale counts
_big = fh_doc(shares, [10e6] * 9, [0.1] * 9, [1e6] * 9, n=9)
_big["items"]["unused_line"] = {"q": [[1, "x"]] * 9, "y": [1, 2]}
_big["metrics"] = {"q": {"net_margin_pct": [5.0] * 9, "other": [1] * 9}}
_s = L.slim_fh(_big, keep=6)
check("slim keeps only the read lines and the last quarters", len(_s["quarters"]) == 6 and "unused_line" not in _s["items"]
      and len(_s["items"]["revenue"]["q"]) == 6 and list(_s["metrics"]["q"]) == ["net_margin_pct"])
check("slim of nothing is nothing", L.slim_fh(None) is None and L.slim_fh({"x": 1}) is None)
_old = fh_doc([5e6] * 4, [1e6] * 4, [0.1] * 4, [1e5] * 4)
for _q in _old["quarters"]:
    _q["end"] = "20%s" % _q["end"][2:].replace(_q["end"][2:4], "15", 1)
check("a count last filed years ago is not shown as current", C.share_counts(_old, "2026-12-13") is None)

print("\n%d failed" % len(FAILS))
sys.exit(1 if FAILS else 0)
