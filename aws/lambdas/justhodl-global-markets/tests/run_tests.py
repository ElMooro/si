"""justhodl-global-markets offline tests: the arithmetic, the bank readers, the companies, the catalysts, and whole runs
against a made-up warehouse. No network, no AWS. Every price, yield, spread, company and headline here is made up.

Run: python3 aws/lambdas/justhodl-global-markets/tests/run_tests.py
"""
from datetime import date, datetime, timedelta, timezone
import gzip
import hashlib
import io
import json
import os
import sys
import types

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.join(HERE, "..", "source")
sys.path[:0] = [SRC, os.path.join(HERE, "..", "..", "..", "shared")]


class FakeS3:
    def __init__(self):
        self.store, self.puts = {}, []

    def get_object(self, Bucket, Key):
        if Key not in self.store:
            raise KeyError("NoSuchKey")
        return {"Body": io.BytesIO(self.store[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.store[Key] = Body if isinstance(Body, bytes) else Body.encode()
        self.puts.append(Key)

    def get_paginator(self, name):
        store = self.store

        class P:
            def paginate(self, Bucket, Prefix, **kw):
                yield {"Contents": [{"Key": k} for k in sorted(store) if k.startswith(Prefix)]}
        return P()


FAKE = FakeS3()
sys.modules.setdefault("boto3", types.SimpleNamespace(client=lambda *a, **k: FAKE))

import gm_catalysts as C          # noqa: E402
import gm_desk as D               # noqa: E402
import gm_leaders as L            # noqa: E402
import gm_legacy as G             # noqa: E402
import gm_math as M               # noqa: E402
import gm_universe as U           # noqa: E402
import gm_warehouse as W          # noqa: E402
import lambda_function as H       # noqa: E402

LAST = date(2026, 11, 27)                                  # a Friday: the made-up warehouse's newest session
NOW = datetime(2026, 11, 28, 23, 46, tzinfo=timezone.utc)


def gz(obj):
    return gzip.compress(json.dumps(obj).encode())


def seed(text):
    return int(hashlib.sha256(text.encode()).hexdigest()[:8], 16)


def walk(name, n=900, start=100.0, drift=0.0003, last=LAST):
    """A made-up daily series ending on `last`: weekdays only, a small steady drift and a wobble set by the name."""
    days, d = [], last
    while len(days) < n:
        if d.weekday() < 5:
            days.append(d)
        d -= timedelta(days=1)
    days.reverse()
    s, v, out = seed(name), start * (1 + (seed(name) % 50) / 100.0), []
    for i, day in enumerate(days):
        s = (s * 1103515245 + 12345) % (2 ** 31)
        v *= 1.0 + drift + ((s / 2 ** 31) - 0.5) * 0.02
        out.append((day.isoformat(), round(v, 4)))
    return out


def fmp_doc(series):
    return gz([{"date": d, "close": c} for d, c in reversed(series)])


def fund_doc(series):
    rows = [[int(datetime(int(d[:4]), int(d[5:7]), int(d[8:]), 21, tzinfo=timezone.utc).timestamp() * 1000), c, c, c, c, 1000000, c, 100] for d, c in series]
    return gz({"ticker": "X", "adjusted": True, "rows": rows})


PROFILE_HEADER = ["symbol", "price", "marketCap", "beta", "changePercentage", "volume", "companyName", "currency", "exchange", "industry", "sector", "country",
                  "isEtf", "isActivelyTrading", "isAdr", "isFund", "range"]


def profile_csv(rows):
    out = io.StringIO()
    out.write(",".join(PROFILE_HEADER) + "\n")
    for r in rows:
        out.write(",".join(str(r.get(h, "")) for h in PROFILE_HEADER) + "\n")
    return gzip.compress(out.getvalue().encode())


def company(sym, name, px, cap, chg, ccy, exch, dom, sec="Technology", vol=1000, adr="false", etf="false"):
    return {"symbol": sym, "price": px, "marketCap": cap, "beta": 1, "changePercentage": chg, "volume": vol, "companyName": name, "currency": ccy, "exchange": exch,
            "industry": "Made up", "sector": sec, "country": dom, "isEtf": etf, "isActivelyTrading": "true", "isAdr": adr, "isFund": "false", "range": "%s-%s" % (px * 0.8, px * 1.2)}


def companies(day_factor):
    """Ten made-up companies on every home exchange; `day_factor` scales prices and values so an earlier day stands lower."""
    rows = []
    for c in U.COUNTRIES:
        unit = c["minor"] or c["ccy"]
        for e in c["exch"][:1]:
            for i in range(10):
                px = (50 + i * 7) * day_factor * (1 + (seed(c["iso2"] + str(i)) % 7) / 100.0 * (1 if day_factor == 1 else 0))
                rows.append(company("%s%d.%s" % (c["iso2"], i, e[:2]), "%s Company %d" % (c["name"], i), round(px, 4), round(1e9 * (10 - i) * px / 50, 0),
                                    round((i - 4) * 0.5, 2), unit, e, c["iso2"], sec=("Technology", "Financial Services", "Energy")[i % 3], vol=1000 * (i + 1)))
    return rows


def make_warehouse(drop_indexes=False):
    s = {}
    for c in U.COUNTRIES:
        if c["index"] and not drop_indexes:
            s[W.price_key(c["index"]["sym"])] = fmp_doc(walk(c["index"]["sym"], start=1000))
    for ccy in sorted({c["ccy"] for c in U.COUNTRIES} - {"USD"}):
        s[W.price_key("USD" + ccy)] = fmp_doc(walk("USD" + ccy, start=20, drift=0.0))
    s[W.price_key("EURUSD")] = fmp_doc(walk("EURUSD", start=1.0, drift=0.0))
    s[W.price_key("^TNX")] = fmp_doc([(d, 4.0 + (i % 40) / 100.0) for i, (d, _) in enumerate(walk("tnx"))])
    for t in sorted({c["fund"] for c in U.COUNTRIES if c["fund"]} | {b[0] for b in U.BENCHMARKS} | {x["sym"] for x in U.LEGACY}):
        if not drop_indexes or t in {x["sym"] for x in U.LEGACY}:
            s[W.fund_key(t)] = fund_doc(walk(t, start=40))
    for day, factor in (() if drop_indexes else (("2026-11-28", 1.0), ("2026-11-21", 0.98), ("2026-10-28", 0.95), ("2026-10-24", 0.94))):
        rows = companies(factor)
        s["%spart-0/daily/%s.csv.gz" % (W.PROFILE_ROOT, day)] = profile_csv(rows[: len(rows) // 2])
        s["%spart-1/daily/%s.csv.gz" % (W.PROFILE_ROOT, day)] = profile_csv(rows[len(rows) // 2:])
    days = [(LAST - timedelta(days=k)).isoformat() for k in range(60, -1, -1)]
    s[W.YIELD_ROOT + "de-10y-bbk.json"] = json.dumps({"source": "Made-up Bundesbank", "observations": [{"date": d, "value": 3.0 + i * 0.01} for i, d in enumerate(days)]}).encode()
    series = {"RY_JAPAN": {"d": days, "v": [2.0 + i * 0.005 for i in range(len(days))]}, "RC_JAPAN": {"d": days, "v": [20.0 + i * 0.1 for i in range(len(days))]},
              "RY_BRAZIL": {"d": days, "v": [14.0 - i * 0.01 for i in range(len(days))]}, "RC_BRAZIL": {"d": days, "v": [150.0 + i for i in range(len(days))]}}
    s[W.WORLD_KEY] = json.dumps({"countries": [{"country": "Japan", "region": "Asia", "ids": {"yield_reported": "RY_JAPAN", "cds_reported": "RC_JAPAN", "yield": "WY_JAPAN"}},
                                               {"country": "Brazil", "region": "Latin America", "ids": {"yield_reported": "RY_BRAZIL", "cds_reported": "RC_BRAZIL"}},
                                               {"country": "Czech Republic", "region": "Europe", "ids": {}}],
                                 "measures": {"RC_JAPAN": {"pctile": 80.0}, "RC_BRAZIL": {"pctile": 95.0},
                                              "WY_JAPAN": {"date": "2026-10-31", "value": 2.2, "change": {"12m": 0.9}, "source_label": "made-up monthly", "pctile": 40.0, "start": "1989-01-31"}},
                                 "series": series}).encode()
    s[W.SOVEREIGN_KEY] = json.dumps({"generated_at": "2026-11-28T18:16:00+00:00", "countries": [
        {"country": "Japan", "yield_10y_pct": 2.3, "cds_bp": 26.0, "rating": "A+", "cb_rate_pct": 1.0, "spread_vs_bund_bp": -100.0},
        {"country": "Czech Republic", "yield_10y_pct": 5.2, "cds_bp": None, "rating": "AA-", "cb_rate_pct": 4.0, "spread_vs_bund_bp": 190.0}]}).encode()
    meas = {"value": 0.18, "date": "2026-11-25", "pctile": 77.0, "pctile_5y": 74.0, "change": {"1w": 0.01, "1m": 0.03, "3m": 0.05, "12m": 0.1}, "high": [0.79, "2012-01-18"],
            "label": "France SovCISS", "spark": [0.1, 0.18], "spark_from": "2025-11-27", "tops": []}
    s[W.CISS_KEY] = json.dumps({"generated_at": "2026-11-28T07:13:00+00:00", "measures": {"SOV_FR": meas, "CISS_FR": dict(meas, label="France CISS", value=0.05),
                                                                                         "CISS_US": dict(meas, label="United States CISS", value=0.01),
                                                                                         "SOVM_GB": dict(meas, label="United Kingdom SovCISS", date="2025-04-30")}}).encode()
    s[W.CDS_KEY] = json.dumps({"as_of": "2026-11-27", "groups": {"sovereign": {
        "rows": [{"iso3": "ECU", "name": "Ecuador", "region": "LatAm", "tier": "Frontier", "spread_bp": 579.0, "last_date": "2026-11-25", "chg_1w_bp": 59.0, "chg_1m_bp": 49.0, "status": "liquid"},
                 {"iso3": "JPN", "name": "Japan", "region": "DM Asia-Pacific", "tier": "DM", "spread_bp": 24.0, "last_date": "2026-11-20", "chg_1w_bp": 1.0, "status": "liquid"}],
        "universe": [{"iso3": "ECU", "name": "Ecuador", "region": "LatAm", "tier": "Frontier"}, {"iso3": "JPN", "name": "Japan", "region": "DM Asia-Pacific", "tier": "DM"},
                     {"iso3": "NGA", "name": "Nigeria", "region": "Africa", "tier": "Frontier", "ref_bp": 410.0, "ref_date": "25 November 2026"},
                     {"iso3": "OMN", "name": "Oman", "region": "Middle East", "tier": "EM"}]}}}).encode()
    s[W.CALENDAR_ROOT + "2026-11.json.gz"] = gz([
        {"date": "2026-11-26 01:00:00", "country": "KR", "event": "Interest Rate Decision (Nov)", "previous": 3, "estimate": 3.25, "actual": 3.25, "impact": "High", "unit": "%"},
        {"date": "2026-11-25 07:00:00", "country": "DE", "event": "GfK Consumer Confidence (Dec)", "previous": -20, "estimate": -19, "actual": -23.5, "impact": "High", "unit": None},
        {"date": "2026-11-25 10:00:00", "country": "EU", "event": "ECB Financial Stability Review", "previous": None, "estimate": None, "actual": None, "impact": "Medium", "unit": None},
        {"date": "2026-11-24 10:00:00", "country": "EU", "event": "Inflation Rate YoY Flash (Nov)", "previous": 2.1, "estimate": 2.2, "actual": 2.4, "impact": "High", "unit": "%"},
        {"date": "2026-11-20 10:00:00", "country": "DE", "event": "Some low thing", "previous": 1, "estimate": 1, "actual": 2, "impact": "Low", "unit": None},
        {"date": "2026-12-03 10:00:00", "country": "DE", "event": "Unemployment Change (Nov)", "previous": 10, "estimate": 12, "actual": None, "impact": "High", "unit": "K"},
        {"date": "2026-11-10 09:00:00", "country": "UK", "event": "Unemployment Rate (Sep)", "previous": 4.9, "estimate": 5.0, "actual": 5.2, "impact": "High", "unit": "%"}])
    s[W.NEWS_ROOTS[0][1] + "2026-11-27.json.gz"] = gz([
        {"publishedDate": "2026-11-27 10:00:00", "publisher": "Made Up Wire", "title": "German stocks slide as DAX heavyweights fall", "url": "https://example.test/a", "text": "not published"},
        {"publishedDate": "2026-11-27 11:00:00", "publisher": "Made Up Wire", "title": "Indiana manufacturers add jobs", "url": "https://example.test/b"},
        {"publishedDate": "2026-11-27 12:00:00", "publisher": "Made Up Wire", "title": "India's Nifty hits a record", "url": "https://example.test/c"},
        {"publishedDate": "2026-11-27 12:00:00", "publisher": "Made Up Wire", "title": "India's Nifty hits a record", "url": "https://example.test/c2"},
        {"publishedDate": "2026-11-27 13:00:00", "publisher": "Made Up Wire", "title": "UKRAINE grain deal talks resume", "url": "https://example.test/d"}])
    s[W.NEWS_ROOTS[1][1] + "2026-11-26.json.gz"] = gz([
        {"publishedDate": "2026-11-26 08:00:00", "publisher": "Made Up FX", "symbol": "USDJPY", "title": "Dollar slips against Asian peers", "url": "https://example.test/e"},
        {"publishedDate": "2026-11-26 09:00:00", "publisher": "Made Up FX", "symbol": "EURUSD", "title": "Euro steadies", "url": "https://example.test/f"},
        {"publishedDate": "2026-11-26 09:30:00", "publisher": "Made Up FX", "symbol": "USDJPY", "title": "USD/JPY Price Forecast: Japanese yen tests resistance", "url": "https://example.test/g"},
        {"publishedDate": "2026-11-26 10:00:00", "publisher": "Made Up FX", "symbol": "USDJPY", "title": "Japanese yen firms after Tokyo inflation data", "url": "https://example.test/h"},
        {"publishedDate": "2026-11-26 11:00:00", "publisher": "Made Up FX", "symbol": "USDBRL", "title": "Commercial real estate activity falls as the home team won", "url": "https://example.test/i"}])
    return s


def fresh_store(**kw):
    FAKE.store, FAKE.puts = make_warehouse(**kw), []
    return W.Store(FAKE, "b")


# ----------------------------------------------------------------------------------------------------------- arithmetic
def test_windows_follow_the_calendar_not_the_bar_count():
    series = [("2025-11-27", 80.0), ("2025-12-31", 90.0), ("2026-05-27", 95.0), ("2026-08-27", 100.0), ("2026-10-27", 110.0), ("2026-11-19", 118.0), ("2026-11-20", 120.0),
              ("2026-11-26", 125.0), ("2026-11-27", 121.0)]
    ch, an = M.changes(series)
    assert round(ch["1D"], 4) == round((121 / 125 - 1) * 100, 4) and an["1D"][0] == "2026-11-26"
    assert an["1W"][0] == "2026-11-20" and round(ch["1W"], 4) == round((121 / 120 - 1) * 100, 4)
    assert an["1M"][0] == "2026-10-27" and an["3M"][0] == "2026-08-27" and an["6M"][0] == "2026-05-27" and an["1Y"][0] == "2025-11-27"
    assert an["YTD"][0] == "2025-12-31" and round(ch["YTD"], 3) == round((121 / 90 - 1) * 100, 3)
    # an anchor more than ten days before the day asked for is a hole: the window is left blank
    ch2, an2 = M.changes([("2026-01-05", 50.0), ("2026-11-26", 100.0), ("2026-11-27", 101.0)])
    assert set(ch2) == {"1D"}, ch2
    assert M.months_back(date(2026, 3, 31), 1) == date(2026, 2, 28) and M.months_back(date(2026, 1, 15), 3) == date(2025, 10, 15)
    # a difference, for a yield or a spread; a negative yield is kept
    ch3, _ = M.changes([("2026-11-20", -0.10), ("2026-11-26", 0.02), ("2026-11-27", 0.05)], "diff")
    assert round(ch3["1W"], 4) == 0.15 and round(ch3["1D"], 4) == 0.03
    assert M.clean([("2026-01-02", 5), ("2026-01-02", 6), ("bad", 1), ("2026-01-01", -1), ("2026-01-03", float("nan")), ("2026-01-01", 2)]) == [("2026-01-01", 2.0), ("2026-01-02", 6.0)]


def test_a_boom_and_a_dump_need_every_condition():
    up = [((date(2025, 11, 27) + timedelta(days=i)).isoformat(), 100.0 * (1.002 ** i)) for i in range(366)]
    m = M.measure(up)
    state, why = M.state_of(m["ch"], m["last"], m["ma50"], m["ma200"], m["under_high"])
    assert state == "BOOMING" and "within 5% of its 52-week high" in why, (state, why)
    down = [(d, 100.0 * (0.998 ** i)) for i, (d, _) in enumerate(up)]
    m = M.measure(down)
    assert M.state_of(m["ch"], m["last"], m["ma50"], m["ma200"], m["under_high"])[0] == "DUMPING"
    # up over three months and above the 200-day, but flat over the month: rising, and the missing conditions are named
    flat = up[:-30] + [(d, up[-31][1] * (0.9995 ** k)) for k, (d, _) in enumerate(up[-30:])]
    m = M.measure(flat)
    state, why = M.state_of(m["ch"], m["last"], m["ma50"], m["ma200"], m["under_high"])
    assert state == "RISING" and "not up over a month" in why, (state, why)
    assert M.state_of({"1M": 1.0}, 1, 1, 1, 1)[0] is None
    # a one-day move beyond 35% is a break in the history, and the market is not rated
    broken = up[:300] + [(d, v * 0.5) for d, v in up[300:]]
    assert M.measure(broken)["breaks"] == [up[300][0]] and D.rate(M.measure(broken))[0] is None


def test_dollars_use_the_currency_of_each_day_and_beta_is_weekly():
    loc = [("2026-11-25", 100.0), ("2026-11-26", 100.0), ("2026-11-27", 100.0)]
    fx = [("2026-11-25", 0.010), ("2026-11-27", 0.011)]
    assert [(d, round(v, 9)) for d, v in M.to_dollars(loc, fx)] == [("2026-11-25", 1.0), ("2026-11-26", 1.0), ("2026-11-27", 1.1)]
    assert M.to_dollars(loc, [("2026-10-01", 0.01)]) == []                # a currency price more than a week old is not used
    world = walk("world", n=400)
    twice = [(d, world[0][1] * (v / world[0][1]) ** 2) for d, v in world]
    b = M.beta(twice, world)
    assert b is not None and 1.8 < b < 2.2, b
    assert M.beta(world[:60], world) is None
    # the quote with more significant digits stands for the currency
    got = D.pick_fx({"IDRUSD": [("2026-11-27", 0.0001)], "USDIDR": [("2026-11-27", 16000.0)]}, "IDR")
    assert got["pair"] == "USDIDR" and got["turned"] and abs(got["series"][0][1] - 1 / 16000.0) < 1e-12
    assert D.pick_fx({"EURUSD": [("2026-11-27", 1.1)], "USDEUR": [("2026-11-27", 0.9)]}, "EUR")["pair"] == "EURUSD"
    assert D.pick_fx({}, "XXX") is None


# ------------------------------------------------------------------------------------------------------------- readers
def test_fund_reader_carries_a_split_and_refuses_a_wild_forming_bar():
    raw = [("2026-11-24", 100.0), ("2026-11-25", 100.0), ("2026-11-26", 25.0), ("2026-11-27", 26.0)]
    got, applied = W.rebase(list(raw), [{"date": "2026-11-26", "split_from": 1, "split_to": 4}])
    assert got == [("2026-11-24", 25.0), ("2026-11-25", 25.0), ("2026-11-26", 25.0), ("2026-11-27", 26.0)] and applied == ["2026-11-26: 4 for 1"]
    # the bank had already carried it: nothing is done twice
    same, applied = W.rebase([("2026-11-25", 25.0), ("2026-11-26", 25.2)], [{"date": "2026-11-26", "split_from": 1, "split_to": 4}])
    assert same[0][1] == 25.0 and applied == []
    s = [("2026-11-26", 50.0)]
    assert W.with_forming(s, {"session": "2026-11-27", "rows": {"EWJ": [50, 51, 49, 50.5, 10]}}, "EWJ") == (s + [("2026-11-27", 50.5)], "forming")
    assert W.with_forming(s, {"session": "2026-11-27", "rows": {"EWJ": [50, 51, 49, 12.0, 10]}}, "EWJ")[1].endswith("not used")
    assert W.with_forming(s, {"session": "2026-11-26", "rows": {"EWJ": [50, 51, 49, 50.5, 10]}}, "EWJ") == (s, None)
    doc = json.loads(gzip.decompress(fund_doc([("2026-11-26", 10.0), ("2026-11-27", 11.0)])))
    assert W.fund_series(doc) == [("2026-11-26", 10.0), ("2026-11-27", 11.0)]
    assert W.yield_series({"observations": [{"date": "2026-11-27", "value": -0.2}, {"date": "x", "value": 1}]}) == [("2026-11-27", -0.2)]
    assert W.day_at_or_before(["2026-11-14", "2026-11-20"], "2026-11-21") == "2026-11-20" and W.day_at_or_before(["2026-11-14"], "2026-11-21") is None


def test_companies_are_home_listings_one_line_each():
    rows = [company("AAA.L", "Alpha Plc", 1000, 5e10, 1.0, "GBp", "LSE", "GB", vol=10),
            company("AAB.L", "Alpha Plc", 990, 5e10, 1.1, "GBp", "LSE", "GB", vol=5000),          # the more traded class stands for the company
            company("TYT.L", "Toyota Motor Corp.", 3000, 4e13, 0.2, "JPY", "LSE", "JP"),            # a foreign company's second listing
            company("USD.L", "Dollar Line Plc", 10, 9e10, 0.0, "USD", "LSE", "GB"),                 # not quoted in the market's own unit
            company("ADR.L", "Receipt Plc", 10, 9e10, 0.0, "GBp", "LSE", "GB", adr="true"),
            company("ETF.L", "Some Fund", 10, 9e10, 0.0, "GBp", "LSE", "GB", etf="true"),
            company("BBB.L", "Beta Plc", 200, 2e10, -2.0, "GBp", "LSE", "GB", sec="Energy"),
            company("BBB-PA.L", "Beta Plc PFD 1/1000 C", 25, 3e10, 0.0, "GBp", "LSE", "GB"),      # a preferred share is not a company
            company("HUGE.L", "Misprint Plc", 10, 9e15, 0.0, "GBp", "LSE", "GB"),                  # a market value nobody has
            company("ZZZ.T", "Elsewhere", 5, 1e9, 0.0, "JPY", "JPX", "JP")]
    got = W.parse_profiles(io.TextIOWrapper(gzip.GzipFile(fileobj=io.BytesIO(profile_csv(rows))), encoding="utf-8", newline=""), {"LSE"}, {})
    assert "ETF.L" not in got and "ZZZ.T" not in got and got["AAA.L"]["px"] == 1000.0
    refused = []
    mem, listed = L.members(got, U.BY_ISO2["GB"], usd_per_unit=1.25, refused=refused)
    assert [x["s"] for x in mem] == ["AAB.L", "BBB.L"] and listed == 2 and refused == ["HUGE.L"]
    earlier = {"1W": {"AAB.L": {"px": 900.0, "cap": 4.5e10}, "BBB.L": {"px": 400.0, "cap": 2.02e10}}}
    out = L.market(got, earlier, U.BY_ISO2["GB"], usd_per_unit=1.25)
    a, b = out["rows"]
    assert out["refused"] == ["HUGE.L"]
    assert round(a["w"] + b["w"], 2) == 100.0 and a["cap_usd"] == 6.25e10
    assert round(a["r"]["1W"], 2) == 10.0 and "adj" not in a
    # the price halved while the value hardly moved: a split, so the value's move is used and the row is marked
    assert round(b["r"]["1W"], 2) == round((2e10 / 2.02e10 - 1) * 100, 2) and b["adj"] == ["1W"]
    assert abs(sum(x["c"]["1W"] for x in out["rows"]) - out["basket"]["1W"]) < 1e-3
    assert out["lead"]["1W"]["up"] == ["AAB.L"] and out["lead"]["1W"]["down"] == ["BBB.L"] and out["sectors"][0]["sec"] == "Technology"
    assert L.move({"px": 10, "cap": 100}, {"px": 1, "cap": 10})[0] is None            # tenfold in a week, value and price together: not believed
    assert L.in_range({"px": 15, "range": "10-20"}) == 50.0 and L.in_range({"px": 15, "range": "n/a"}) is None
    share, top, basket = L.concentration(out, "1W")
    assert top[0]["s"] == "AAB.L" and share == 1.0 and basket > 0


# ----------------------------------------------------------------------------------------------------------- catalysts
def test_events_and_headlines_are_dated_and_matched_on_whole_words():
    store = fresh_store()
    cal = W.load_calendar(store, "2026-11-28")
    de = C.events_for(cal, U.BY_ISO2["DE"], "2026-11-21", "2026-12-08")
    assert [e["ev"] for e in de] == ["Unemployment Change (Nov)", "ECB Financial Stability Review", "GfK Consumer Confidence (Dec)", "Inflation Rate YoY Flash (Nov)"]
    assert de[2]["s"] == -4.5 and de[3]["ea"] is True and de[1]["ea"] is True and "s" not in de[0] and "ea" not in de[2]
    assert [e["country"] if "country" in e else e["ev"] for e in C.events_for(cal, U.BY_ISO2["GB"], "2026-11-01", "2026-11-28")] == ["Unemployment Rate (Sep)"]
    kr = C.events_for(cal, U.BY_ISO2["KR"], "2026-11-21", "2026-11-28")
    assert kr[0]["rate"] is True and kr[0]["a"] == 3.25
    news = W.load_news(store, "2026-11-28")
    titles = lambda iso2: [h["t"] for h in C.headlines_for(news, U.BY_ISO2[iso2], "2026-11-01", "2026-11-28")]      # noqa: E731
    assert titles("DE") == ["German stocks slide as DAX heavyweights fall"]
    assert titles("IN") == ["India's Nifty hits a record"]                       # once, and Indiana is not India
    assert titles("GB") == []                                                    # UKRAINE is not the UK
    assert titles("JP") == ["Japanese yen firms after Tokyo inflation data"]     # a currency-feed headline that names the country; chart talk is left out
    assert titles("FR") == [] and titles("BR") == [] and titles("KR") == []      # "real estate" is not Brazil, "won" is not Korea
    assert all("text" not in h for h in C.headlines_for(news, U.BY_ISO2["DE"], "2026-11-01", "2026-11-28"))


def test_the_strongest_evidence_is_named_first():
    cfg = U.BY_ISO2["KR"]
    leaders = {"basket": {"1W": -6.0}, "rows": [{"s": "A", "n": "Chip One", "r": {"1W": -12.0}, "c": {"1W": -3.6}}, {"s": "B", "n": "Chip Two", "r": {"1W": -9.0}, "c": {"1W": -1.5}},
                                                {"s": "C", "n": "Bank", "r": {"1W": -1.0}, "c": {"1W": -0.9}}],
               "sectors": [{"sec": "Technology", "w": 55.0, "r": {"1W": -10.0}, "c": {"1W": -5.1}}, {"sec": "Financial Services", "w": 45.0, "r": {"1W": -2.0}, "c": {"1W": -0.9}}]}
    got = C.read("1W", {"r": -8.0, "r_loc": -5.0, "basis": "index", "fx": -3.2, "beta": 1.2, "world": -1.0, "dy": 20.0, "dcds": 12.0, "leaders": leaders, "events": [], "headlines": []}, cfg)
    kinds = [d["k"] for d in got["drivers"]]
    assert kinds[0] == "companies" and got["lead"] == "companies" and "Chip One (-12.0%)" in got["first"], got["first"]
    by = {d["k"]: d for d in got["drivers"]}
    assert by["world"]["part"] == -1.2 and by["world"]["own"] == -6.8 and by["currency"]["fx"] == -3.2 and "lost 3.2% against the dollar" in by["currency"]["text"]
    assert "bonds were sold with stocks" in by["rates"]["text"] and "widened 12 basis points" in by["credit"]["text"] and by["sector"]["sec"] == "Technology"
    # a rate decision that was not the estimate leads everything
    ev = [{"d": "2026-11-26", "ev": "Interest Rate Decision", "rate": True, "a": 3.25, "e": 3.0, "p": 3.0, "imp": "High"}]
    got = C.read("1W", {"r": -8.0, "basis": "index", "fx": -1.0, "beta": 1.0, "world": -1.0, "leaders": None, "events": ev, "headlines": []}, cfg)
    assert got["lead"] == "policy" and got["first"] == "Its central bank raised its rate from 3 to 3.25 on 2026-11-26 (the estimate was 3)."
    # a small move, and a move with nothing strong beside it
    assert C.read("1W", {"r": 0.4, "basis": "fund"}, cfg)["quiet"] is True
    lone = C.read("1M", {"r": 6.0, "basis": "fund", "beta": 1.0, "world": -2.0}, cfg)
    assert lone["lead"] is None and lone["first"].startswith("No single cause stands out")
    assert C.read("1D", {"r": None}, cfg) is None
    # yields rising while stocks rise is listed, but weakly: it did not go with the move
    odd = C.read("1W", {"r": 5.0, "basis": "fund", "dy": 30.0}, cfg)
    assert odd["drivers"][0]["k"] == "rates" and odd["drivers"][0]["s"] < C.STAND_OUT and "the other way" in odd["drivers"][0]["text"]


# ----------------------------------------------------------------------------------------------------------- whole runs
def test_a_whole_run_builds_every_layer_from_the_bucket():
    store = fresh_store()
    built = D.build(store, NOW, log=lambda *_: None)
    desk = built["desk"]
    by = {x["iso3"]: x for x in desk["countries"]}
    cov = desk["coverage"]
    assert desk["schema"] == "global-markets-desk.v1" and desk["as_of"]["stocks"] == "2026-11-27" and desk["as_of"]["companies"] == "2026-11-28"
    n_index = sum(1 for c in U.COUNTRIES if c["index"])
    assert cov["by_index"] == n_index and cov["by_fund"] == sum(1 for c in U.COUNTRIES if not c["index"] and c["fund"]), cov
    assert cov["by_companies"] == sum(1 for c in U.COUNTRIES if not c["index"] and not c["fund"] and c["exch"]) and cov["with_stocks"] == len(U.COUNTRIES)
    jp = by["JPN"]
    assert jp["stock"]["basis"] == "index" and jp["stock"]["sym"] == "^N225" and set(jp["stock"]["usd"]) == set(M.WINDOWS) and set(jp["stock"]["loc"]) == set(M.WINDOWS)
    assert jp["stock"]["fund"]["sym"] == "EWJ" and jp["fx"]["pair"] == "USDJPY" and jp["fx"]["turned"] is True and jp["stock"]["beta"] is not None
    # dollars = the index in its own currency carried by the currency: (1 + local)(1 + currency) - 1
    for w in ("1D", "1W", "1M", "1Y"):
        want = ((1 + jp["stock"]["loc"][w] / 100) * (1 + jp["fx"]["chg"][w] / 100) - 1) * 100
        assert abs(want - jp["stock"]["usd"][w]) < 0.03, (w, want, jp["stock"]["usd"][w])
    assert jp["bond"]["y10"] == 2.3 and jp["bond"]["chg"]["1W"] == 3.5 and jp["bond"]["rating"] == "A+" and jp["bond"]["cb_rate"] == 1.0 and jp["bond"]["long"]["chg_12m_bp"] == 90.0
    assert jp["cds"]["src"] == "reported" and jp["cds"]["bp"] == 26.0 and jp["cds"]["chg"]["1W"] == 0.7 and jp["cds"]["measured"]["bp"] == 24.0
    de = by["DEU"]
    assert de["bond"]["src"].startswith("Made-up Bundesbank") and de["bond"]["y10"] == 3.6 and de["bond"]["chg"]["1D"] == 1.0
    assert by["USA"]["bond"]["src"].startswith("10-year Treasury yield index") and "fx" not in by["USA"] and by["USA"]["stock"]["loc"] is None
    assert by["FRA"]["ciss"]["sov"]["v"] == 0.18 and by["FRA"]["ciss"]["sys"]["v"] == 0.05 and by["USA"]["ciss"]["sov"] is None and by["USA"]["ciss"]["sys"]["v"] == 0.01
    assert by["GBR"]["ciss"]["sov"]["ended"] is True
    # a country with no index and no fund is priced from its companies, in its own currency and in dollars, and is not rated
    pt = by["PRT"]
    assert pt["stock"]["basis"] == "basket" and pt["stock"]["state"] is None and set(pt["stock"]["loc"]) == {"1D", "1W", "1M"} and set(pt["stock"]["usd"]) == {"1D", "1W", "1M"}
    assert by["CZE"]["bond"]["y10"] == 5.2 and by["CZE"]["bond"]["chg"] == {}
    # the spread to the Bund is this desk's own arithmetic on the two yields; the sovereign table's field of that name is not read
    # (the made-up table says -100 for Japan and +190 for the Czech Republic: neither is carried)
    assert "vs_bund_bp" not in de["bond"] and jp["bond"]["vs_bund_bp"] == -130.0 and by["CZE"]["bond"]["vs_bund_bp"] == 160.0, (jp["bond"].get("vs_bund_bp"), by["CZE"]["bond"].get("vs_bund_bp"))
    assert all(abs(x["bond"]["vs_bund_bp"] - (x["bond"]["y10"] - 3.6) * 100) < 0.06 for x in desk["countries"] if (x.get("bond") or {}).get("vs_bund_bp") is not None)
    assert "Germany's" in desk["rules"]["bund"]
    # sovereigns the stock list does not cover come from the CDS desk; one with nothing to show is not listed
    assert by["ECU"]["sovereign_only"] and by["ECU"]["cds"]["src"] == "measured" and by["ECU"]["cds"]["chg"]["1M"] == 49.0 and by["ECU"]["region"] == "latam" and by["ECU"]["tier"] == "FM"
    assert by["NGA"]["cds"]["bp"] == 410.0 and by["NGA"]["cds"]["src"] == "reported" and "OMN" not in by
    # companies and what was behind the move
    assert jp["leaders"]["n"] == 10 and len(jp["leaders"]["lead"]["1W"]["up"]) >= 1 and jp["leaders"]["lead"]["1D"]["down"][0]["r"] < 0
    assert set(jp["why"]) == {"1D", "1W", "1M"} and jp["why"]["1W"]["drivers"] and all("text" in d and "label" in d for d in jp["why"]["1W"]["drivers"])
    assert de["why"]["1W"]["events"][0]["ev"] == "GfK Consumer Confidence (Dec)" and de["why"]["1W"]["n_headlines"] == 1
    assert by["KOR"]["why"]["1W"]["drivers"][0]["k"] == "policy" or any(d["k"] == "policy" for d in by["KOR"]["why"]["1W"]["drivers"])
    docs = built["countries"]
    assert docs["JPN"]["schema"] == "global-markets-country.v1" and len(docs["JPN"]["stock"]["d"]) == len(docs["JPN"]["stock"]["usd"]) == len(docs["JPN"]["stock"]["loc"])
    assert len(docs["JPN"]["leaders"]["rows"]) == 10 and docs["DEU"]["events"]["ahead"][0]["ev"] == "Unemployment Change (Nov)" and docs["DEU"]["headlines"][0]["u"].startswith("https://")
    assert "generated_at" not in docs["JPN"] and docs["FRA"]["ciss"]["sov"]["id"] == "SOV_FR" and docs["GBR"]["ciss"]["sov"]["id"] == "SOVM_GB"
    assert [b["sym"] for b in desk["benchmarks"]][0] == "ACWI" and desk["world"]["sym"] == "ACWI" and len(desk["regions"]) == 5
    assert sum(r["n"] for r in desk["regions"]) == cov["with_stocks"] and FAKE.puts == []
    # nothing published carries a security identifier or an article's text
    blob = json.dumps(built["desk"]) + json.dumps(docs)
    for word in ('"isin', '"cusip', '"figi', "not published"):
        assert word not in blob.lower(), word


def test_a_stale_series_is_left_out_and_named():
    store = fresh_store()
    old = walk("^MERV", start=1000, last=date(2026, 10, 16))
    FAKE.store[W.price_key("^MERV")] = fmp_doc(old)
    desk = D.build(store, NOW, log=lambda *_: None)["desk"]
    ar = next(x for x in desk["countries"] if x["iso3"] == "ARG")
    assert ar["stock"]["basis"] == "fund" and ar["stock"]["sym"] == "ARGT"
    assert any(x["what"] == "^MERV" and "2026-10-16" in x["why"] for x in desk["left_out"])


def test_the_handler_writes_only_what_changed_and_keeps_the_first_document():
    fresh_store()
    sent = []
    H.send_telegram = lambda text: sent.append(text) or True
    out = json.loads(H.lambda_handler({"dry_run": True})["body"])
    assert out["dry_run"] and FAKE.puts == [] and sent == [] and out["with_stocks"] == len(U.COUNTRIES)
    out = json.loads(H.lambda_handler({"quiet": True})["body"])
    n_docs = sum(1 for k in FAKE.puts if k.startswith(H.COUNTRY_ROOT) and k != H.STATE_KEY)
    assert FAKE.puts[-1] == H.OUTPUT_KEY and FAKE.puts[-2] == H.STATE_KEY and FAKE.puts[-3:-2] == [H.PHONE_KEY] and FAKE.puts[-4] == H.DESK_KEY and n_docs == out["country_documents_written"] == len(U.COUNTRIES)
    assert sent == []
    legacy = json.loads(FAKE.store[H.OUTPUT_KEY])
    first = ["generated_at", "generated_at_unix", "version", "source", "elapsed_seconds", "n_etfs", "n_with_data", "n_with_err", "by_sym", "composite", "composite_regime",
             "composite_signal", "regime_changed_from_prior", "history_60d"]
    assert list(legacy)[:14] == first and legacy["n_with_data"] == 15 and legacy["desk"]["published"] is True
    spy = legacy["by_sym"]["SPY"]
    series = W.fund_series(json.loads(gzip.decompress(FAKE.store[W.fund_key("SPY")])))
    closes = [c for _, c in series]
    assert spy["ret_5d"] == round((closes[-1] / closes[-6] - 1) * 100, 2) and spy["ret_60d"] == round((closes[-1] / closes[-61] - 1) * 100, 2) and spy["n_history_days"] == 185
    assert spy["current"] == round(closes[-1], 2) and spy["last_date"] == "2026-11-27" and "rs_vs_spy_20d" in legacy["by_sym"]["EWJ"]
    assert set(spy) >= {"sym", "name", "kind", "region", "current", "change_1d_pct", "ret_5d", "ret_20d", "ret_60d", "ret_ytd", "vol_60d_ann_pct", "n_history_days", "last_date"}
    assert len(legacy["history_60d"]["SPY"]["closes"]) == 60 and legacy["composite"]["n_total"] == 15
    # a second run on the same warehouse rewrites no country document
    FAKE.puts = []
    out = json.loads(H.lambda_handler({"quiet": True})["body"])
    assert out["country_documents_written"] == 0 and FAKE.puts == [H.DESK_KEY, H.PHONE_KEY, H.STATE_KEY, H.OUTPUT_KEY]


def test_guards_a_thin_desk_is_not_published_and_an_empty_bank_writes_nothing():
    fresh_store(drop_indexes=True)                       # only the first engine's fifteen funds are held
    H.send_telegram = lambda text: True
    out = json.loads(H.lambda_handler({"quiet": True})["body"])
    assert out["with_stocks"] < H.MIN_MARKETS and FAKE.puts == [H.OUTPUT_KEY]
    assert json.loads(FAKE.store[H.OUTPUT_KEY])["desk"]["published"] is False
    FAKE.store, FAKE.puts = {}, []
    try:
        H.lambda_handler({})
        raise AssertionError("an empty warehouse must fail the run")
    except RuntimeError as exc:
        assert "fifteen funds" in str(exc) and FAKE.puts == []


def test_the_alert_is_the_first_engines_and_a_quiet_run_sends_none():
    fresh_store()
    FAKE.store[H.OUTPUT_KEY] = json.dumps({"composite_regime": "SOMETHING_ELSE"}).encode()
    sent = []
    H.send_telegram = lambda text: sent.append(text) or True
    H.lambda_handler({"quiet": True})
    assert sent == []
    FAKE.store[H.OUTPUT_KEY] = json.dumps({"composite_regime": "SOMETHING_ELSE"}).encode()
    out = json.loads(H.lambda_handler({})["body"])
    assert out["alert_sent"] is True and len(sent) == 1 and sent[0].startswith("🌍 *Global Markets · ") and "_(was SOMETHING_ELSE)_" in sent[0] and "🥇 Top 3 (20d): " in sent[0]


def test_the_first_engines_arithmetic_is_carried_unchanged():
    text = open(os.path.join(SRC, "gm_legacy.py"), encoding="utf-8").read()
    start = text.index("def composite_analysis(results):")
    block = text[start:text.index("\n\n\ndef analyze(", start)]
    assert hashlib.sha256((block.rstrip() + "\n").encode()).hexdigest().startswith("09dfdf8e3ba03f29"), "composite_analysis is the first engine's, line for line"
    row = G.analyze(U.LEGACY[0], [("2026-01-0%d" % i, 10.0) for i in range(1, 9)], NOW)
    assert row["err"] == "insufficient history (8)"


def test_nothing_but_the_bucket_is_read():
    for name in sorted(os.listdir(SRC)):
        if not name.endswith(".py"):
            continue
        text = open(os.path.join(SRC, name), encoding="utf-8").read()
        for word in ("financialmodelingprep", "polygon.io", "apikey", "api_key", "managed_secret", "fmp_bankfirst", "requests", "stlouisfed", "worldgovernmentbonds.com"):
            assert word not in text, (name, word)
        if name != "lambda_function.py":
            assert "urllib" not in text and "http://" not in text and "https://" not in text, name
    text = open(os.path.join(SRC, "lambda_function.py"), encoding="utf-8").read()
    assert text.count("urlopen") == 1 and text.count("https://") == 1 and "api.telegram.org" in text          # the one request it makes: its own alert
    assert len({c["iso3"] for c in U.COUNTRIES}) == len(U.COUNTRIES) == len({c["iso2"] for c in U.COUNTRIES}) >= 50
    assert all(c["region"] in U.REGION_NAME and c["tier"] in ("DM", "EM", "FM") for c in U.COUNTRIES)
    assert [x["sym"] for x in U.LEGACY] == ["ACWI", "SPY", "QQQ", "IWM", "EFA", "VEU", "EEM", "EWJ", "EWG", "EWU", "MCHI", "INDA", "EWZ", "EWY", "EWA"]
    assert U.iso3_of("Czech Republic") == "CZE" and U.iso3_of("South Korea") == "KOR" and U.iso3_of("Ecuador", {"ecuador": "ECU"}) == "ECU" and U.iso3_of("Nowhere") is None


TESTS = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]

if __name__ == "__main__":
    failed = 0
    for fn in TESTS:
        try:
            fn()
            print("ok   " + fn.__name__)
        except Exception as exc:                      # noqa: BLE001
            failed += 1
            import traceback
            traceback.print_exc()
            print("FAIL " + fn.__name__ + ": " + type(exc).__name__ + " " + str(exc)[:300])
    print("%d tests passed" % (len(TESTS) - failed) if not failed else "%d of %d FAILED" % (failed, len(TESTS)))
    sys.exit(1 if failed else 0)
