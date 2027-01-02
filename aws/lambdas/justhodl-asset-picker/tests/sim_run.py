"""A whole run of justhodl-asset-picker on made-up markets (no network, no AWS): fake S3, fake FMP, fake FRED.
Proves the run wires together end to end: fill, panel, tests, blend, picks, every asset, funds, ideas.
Run: python3 tests/sim_run.py   (prints a summary; exit 1 on failure)"""
import gzip
import io
import json
import math
import os
import random
import zlib  # the made-up market is the same on every run (hash() changes from run to run and failed one release)
import sys
import urllib.parse
from datetime import date, timedelta

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
sys.path.append(os.path.join(HERE, "..", "..", "..", "shared"))
import types  # noqa: E402
sys.modules.setdefault("chain_guard", types.SimpleNamespace(begin=lambda e, c=None: 0))
import lambda_function as L  # noqa: E402
import pk_universe as U  # noqa: E402

TODAY = date.today()
SECTORS = ["Information Technology", "Health Care", "Financials", "Energy", "Industrials", "Utilities"]


class FakeS3:
    def __init__(self):
        self.o = {}

    def get_object(self, Bucket, Key):
        if Key not in self.o:
            raise KeyError(Key)
        return {"Body": io.BytesIO(self.o[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.o[Key] = Body

    def put(self, key, obj, gz=False):
        b = json.dumps(obj).encode()
        self.o[key] = gzip.compress(b) if gz else b

    def get(self, key):
        b = self.o[key]
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)


def bdays(a, b):
    d = a
    while d <= b:
        if d.weekday() < 5:
            yield d
        d += timedelta(days=1)


class World:
    def __init__(self, n_now=70, n_gone=25):
        self.rng = random.Random(7)
        self.co = {}
        start = date(1994, 6, 1)
        for i in range(n_now + n_gone):
            t = "S%03d" % i
            born = start if i % 7 else date(2001 + i % 15, 3, 1)
            died = None if i < n_now else date(1998 + (i * 3) % 25, 1 + i % 12, 10)
            if died and died <= born + timedelta(days=800):
                died = born + timedelta(days=900)
            q = self.rng.gauss(0, 1)          # hidden quality: drives profits and (a little) returns
            self.co[t] = {"born": born, "died": died, "q": q, "sector": SECTORS[i % len(SECTORS)], "name": "Company %d Inc" % i,
                          "shares": 1e8 * (1 + i % 9)}
        # funds and assets share one generator
        self.px = {}

    def daily(self, sym):
        if sym in self.px:
            return self.px[sym]
        r = random.Random(zlib.crc32(str(sym).encode()) % 100000)
        c = self.co.get(sym)
        a = c["born"] if c else date(1994, 6, 1)
        b = (c["died"] if c and c["died"] else TODAY)
        drift = 0.0003 + (0.00015 * c["q"] if c else 0.0)
        v = 100.0
        rows = []
        for d in bdays(a, b):
            v *= math.exp(drift + r.gauss(0, 0.017))
            rows.append((d.isoformat(), v))
        self.px[sym] = rows
        return rows

    def statements(self, t):
        c = self.co[t]
        r = random.Random(zlib.crc32(str(t).encode()) % 99991)
        inc, bal, cfs = [], [], []
        y0 = max(1993, c["born"].year - 1)
        y1 = (c["died"].year - 1) if c["died"] else TODAY.year - 1
        assets = 1e10
        for y in range(y0, y1 + 1):
            end = "%d-12-31" % y
            filed = "%d-02-%02d" % (y + 1, 15 + r.randint(0, 10))
            rev = assets * (0.6 + 0.1 * c["q"] + r.gauss(0, 0.03))
            ni = rev * (0.08 + 0.03 * c["q"] + r.gauss(0, 0.02))
            assets *= 1.05
            base = {"date": end, "filingDate": filed, "symbol": t}
            inc.append(dict(base, revenue=rev, costOfRevenue=rev * 0.6, grossProfit=rev * 0.4, sellingGeneralAndAdministrativeExpenses=rev * 0.15,
                            operatingIncome=ni * 1.3, netIncome=ni, depreciationAndAmortization=rev * 0.04, weightedAverageShsOutDil=c["shares"]))
            bal.append(dict(base, totalAssets=assets, totalCurrentAssets=assets * 0.4, totalCurrentLiabilities=assets * 0.25,
                            totalLiabilities=assets * 0.55, netReceivables=assets * 0.1, propertyPlantEquipmentNet=assets * 0.3,
                            longTermDebt=assets * 0.2, retainedEarnings=assets * 0.2, totalStockholdersEquity=assets * 0.45,
                            shortTermInvestments=assets * 0.02, cashAndCashEquivalents=assets * 0.05))
            cfs.append(dict(base, operatingCashFlow=ni * (1.1 + 0.1 * c["q"]), depreciationAndAmortization=rev * 0.04))
        return inc[::-1], bal[::-1], cfs[::-1]


W = World()
NOW = [t for t, c in W.co.items() if not c["died"]]


def changes():
    out = []
    for t, c in W.co.items():
        if c["died"]:
            out.append({"date": c["died"].isoformat(), "addedTicker": "", "removedTicker": t, "removedSecurity": c["name"]})
        if c["born"] > date(1994, 6, 1):
            out.append({"date": (c["born"] + timedelta(days=400)).isoformat(), "addedTicker": t, "removedTicker": "", "removedSecurity": ""})
    return out


def fred_series(sid):
    r = random.Random(zlib.crc32(str(sid).encode()) % 1000)
    out = []
    d = date(1985, 1, 1)
    lvl = {"CPIAUCNS": 100.0, "DTB3": 4.0, "CFNAIMA3": 0.0}.get(sid, 100.0)
    while d <= TODAY:
        if sid == "CPIAUCNS":
            lvl *= 1 + 0.0025 + r.gauss(0, 0.002)
        elif sid == "CFNAIMA3":
            lvl = 0.8 * lvl + r.gauss(0, 0.3)
        elif sid.startswith("DGS") or sid == "DTB3":
            lvl = max(0.05, lvl + r.gauss(0, 0.15))
        else:
            lvl *= 1 + 0.005 + r.gauss(0, 0.015)
        out.append({"date": d.isoformat(), "value": "%.4f" % lvl})
        d = date(d.year + (d.month == 12), d.month % 12 + 1, 1)
    return {"observations": out}


def fake_http(url, timeout=60, tries=3):
    u = urllib.parse.urlparse(url)
    q = {k: v[0] for k, v in urllib.parse.parse_qs(u.query).items()}
    if "stlouisfed" in u.netloc:
        return fred_series(q["series_id"])
    path = u.path.split("/stable/")[-1]
    sym = q.get("symbol")
    if path == "sp500-constituent":
        return [{"symbol": t, "name": W.co[t]["name"], "sector": W.co[t]["sector"]} for t in NOW]
    if path == "historical-sp500-constituent":
        return changes()
    if path == "historical-price-eod/dividend-adjusted":
        a, b = q.get("from", "1900-01-01"), q.get("to", "9999-12-31")
        return [{"date": d, "adjClose": v} for d, v in reversed(W.daily(sym)) if a <= d <= b]
    if path == "historical-market-capitalization":
        a, b = q.get("from"), q.get("to")
        sh = W.co[sym]["shares"]
        return [{"date": d, "marketCap": v * sh} for d, v in reversed(W.daily(sym)) if a <= d <= b]
    if path in ("income-statement", "balance-sheet-statement", "cash-flow-statement"):
        i, b_, c = W.statements(sym)
        return {"income-statement": i, "balance-sheet-statement": b_, "cash-flow-statement": c}[path]
    if path == "profile":
        return [{"companyName": W.co[sym]["name"] if sym in W.co else sym, "sector": W.co.get(sym, {}).get("sector")}]
    raise AssertionError("unexpected FMP path " + path)


def seed(s3):
    random.seed(11)
    for t, c in W.co.items():
        rows = []
        for y in range(1997, TODAY.year + 1):
            for m in (2, 5, 8, 11):
                d = date(y, m, 5)
                if d < c["born"] or (c["died"] and d > c["died"]) or d > TODAY:
                    continue
                e = 1.0 + 0.1 * (y - 1997)
                rows.append({"date": d.isoformat(), "epsEstimated": e, "epsActual": e * (1 + 0.05 * c["q"] + random.gauss(0, 0.05)),
                             "revenueEstimated": 1e9, "revenueActual": 1e9 * (1 + 0.01 * c["q"])})
        s3.put(L.EARN_BANK + t + ".json.gz", {"t": t, "rows": rows}, gz=True)
        s3.put(L.INSIDER + t + ".json", {"quarterly": [["%dQ%d" % (y, q), 1e6 * max(0, c["q"]), 2e6, 0, 0, 2, 3, 0]
                                                       for y in range(2006, TODAY.year + 1) for q in (1, 2, 3, 4)]})
    s3.put(L.MARKET_MAP, {"tiles": [{"t": t, "mc": W.daily(t)[-1][1] * W.co[t]["shares"]} for t in NOW]})
    syms = set(s for s, _, _, _ in U.ASSETS) | set(b for _, _, _, b in U.ASSETS if b and ":" not in b) | set(p for _, p, _ in U.CURRENCIES)
    for s in syms:
        s3.put(L.AR_BANK + urllib.parse.quote(s, safe="") + ".json.gz", {"sym": s, "rows": [[d, v] for d, v in W.daily(s)[::5]], "basis": "total return"}, gz=True)
    cols = ["t", "name", "issuer", "cls", "cat", "focus", "region", "lev", "active", "aum", "nav", "shares", "as_of", "src", "current",
            "w1", "w5", "w20", "w60", "p5", "p20", "run", "days", "n_hold", "inception", "fee", "note"]
    rows = []
    for i in range(14):
        t = "F%02d" % i
        rows.append([t, "Fund %d" % i, "Issuer", "Equity" if i < 10 else "Fixed Income", "Large Blend" if i < 6 else "Sector", "US", "US", False, False,
                     (2 + i) * 1e9, 50, 1e7, TODAY.isoformat(), "x", True, 0, 0, 1e7, 2e7, 0, 0.5, 0, 0, 100, "2005-01-01", 0.03 * (1 + i % 3), ""])
        s3.put(L.FUND_DOC + t + ".json", {"holdings": {"columns": ["ticker", "name", "weight_pct", "shares", "value_usd"],
                                                        "rows": [[x, x, 1.0, 1, 1] for x in NOW[i:i + 30]]}})
    rows.append(["SPY", "SPDR S&P 500", "SSGA", "Equity", "Large Blend", "US", "US", False, False, 6e11, 600, 1e9, TODAY.isoformat(), "x", True,
                 0, 0, 0, 0, 0, 0, 0, 0, 503, "1993-01-29", 0.0945, ""])
    rows.append(["SQQQ", "ProShares UltraPro Short QQQ", "PS", "Equity", "Trading", "US", "US", True, False, 3e9, 50, 1e7, TODAY.isoformat(), "x", True,
                 0, 0, 0, 0, 0, 0, 0, 0, 100, "2010-01-01", 0.95, ""])
    s3.put(L.FUNDS, {"columns": cols, "rows": rows})
    for t in [r[0] for r in rows]:
        W.co.setdefault(t, None) if False else None


def main():
    s3 = FakeS3()
    seed(s3)
    L.s3 = lambda: s3
    L.secret = lambda names, params: "k"
    L.http_json = fake_http
    out = L.run({"mode": "daily", "fill_seconds": 900, "threads": 8})
    assert out.get("ok"), out
    doc = s3.get(L.DOC)
    ideas = s3.get(L.IDEAS)
    rec = s3.get(L.RECORD)
    st = doc["stocks"]
    print("run:", {k: out[k] for k in ("picks", "assets", "funds", "regime", "calls", "seconds")})
    print("log:", *out["log"], sep="\n  ")
    print("blend all:", {k: st["blend"]["all"].get(k) for k in ("hit_rate", "avg_excess_m", "info_ratio", "n_months")} if st["blend"].get("all") else None)
    print("signals:", {k: (v["record"]["all"] or {}).get("avg_ic") for k, v in st["signals"].items() if v.get("record")})
    print("asset method:", doc["assets"]["method"], "board first:", [x["sym"] for x in doc["assets"]["board"][:6]])
    print("funds:", [(x["sym"], x["ret_risk"], x.get("sp500_overlap")) for x in doc["funds"]["rows"][:5]], doc["funds"].get("error"))
    print("ideas first:", [(x["sym"], x["class"]) for x in ideas["ideas"][:8]])
    assert st["picks"], "no stock picks"
    assert doc["assets"]["board"][0]["sym"] == "SPY", "S&P 500 must lead the asset board"
    assert ideas["ideas"][0]["sym"] == "SPY", "S&P 500 must lead the ideas"
    assert doc["funds"]["rows"] and doc["funds"]["rows"][0]["sym"] == "SPY", doc["funds"]
    assert "SQQQ" not in [x["sym"] for x in doc["funds"]["rows"]]
    assert all(x["tenth"] <= 2 and not x["flags"] for x in st["picks"])
    assert rec["blend"]["all"]["months"] > 200, rec["blend"]["all"].get("months")
    json.dumps(doc, allow_nan=False)
    assert set(doc["edge"]) == {"stocks", "assets", "funds"} and all("text" in v for v in doc["edge"].values())
    board = doc["assets"]["board"]
    assert sum(1 for x in board if x["exp_12m"] is not None) >= len(board) // 2, "asset estimates blank"
    assert all("held_now" in x and "method_score" in x for x in board)
    assert all("backed" in x for x in ideas["ideas"])
    # no asset or fund ranked from fewer than MIN_SAME months like today; volatility floored when ranking
    rule = doc["ideas_rule"]
    thin = {x["sym"] for x in board if (x.get("same_months") or 0) < rule["min_same_months"]}
    assert not thin & {x["sym"] for x in ideas["ideas"] if x["class"] not in ("US stock", "Fund")}, thin
    assert set(rule["left_out"]) >= thin & {x["sym"] for x in board if x.get("score") is not None}
    assert "left_out" in ideas
    print("edge:", {k: v["backed"] for k, v in doc["edge"].items()}, "held:", [x["sym"] for x in board if x["held_now"]])
    print("SIM OK")


if __name__ == "__main__":
    main()
