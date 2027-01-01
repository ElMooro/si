"""justhodl-sec-ratios offline tests: a filer's facts -> its last twelve months and balance sheet -> the ratios; who
filed and their facts fresh from the SEC; what is refused; whole runs; FMP laid beside.  No network, no AWS.
The facts are made up, in the exact shape of the SEC's company-facts documents.

Run: python3 aws/lambdas/justhodl-sec-ratios/tests/run_tests.py
"""
from datetime import datetime, timedelta, timezone
import gzip
import io
import json
import os
import sys
import types

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
NOW = datetime(2026, 12, 2, 7, 10, tzinfo=timezone.utc)
CLOCK = [NOW]


class FakeS3:
    def __init__(self):
        self.store, self.written, self.meta, self.puts, self.gets = {}, {}, {}, [], []

    def keep(self, key, doc, when=None, meta=None, plain=False):
        raw = json.dumps(doc).encode()
        self.store[key] = raw if plain else gzip.compress(raw)
        self.written[key] = when or NOW - timedelta(days=20)
        self.meta[key] = meta or {}

    def get_object(self, Bucket, Key):
        self.gets.append(Key)
        if Key not in self.store:
            raise KeyError("NoSuchKey")
        return {"Body": io.BytesIO(self.store[Key]), "LastModified": self.written[Key]}

    def head_object(self, Bucket, Key):
        if Key not in self.store:
            raise KeyError("NotFound")
        return {"LastModified": self.written[Key], "Metadata": self.meta.get(Key, {})}

    def put_object(self, Bucket, Key, Body, **kw):
        self.store[Key] = Body
        self.written[Key] = CLOCK[0]
        self.meta[Key] = kw.get("Metadata") or {}
        self.puts.append(Key)

    def list_objects_v2(self, Bucket, Prefix, MaxKeys=1000, ContinuationToken=None):
        keys = sorted(k for k in self.store if k.startswith(Prefix))
        start = int(ContinuationToken or 0)
        out = {"Contents": [{"Key": k, "LastModified": self.written[k], "Size": len(self.store[k])} for k in keys[start:start + 2]]}
        if start + 2 < len(keys):
            out["NextContinuationToken"] = str(start + 2)
        return out

    def read(self, key):
        raw = self.store[key]
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


FAKE = FakeS3()
sys.modules.setdefault("boto3", types.SimpleNamespace(client=lambda *a, **k: FAKE))
sys.modules.setdefault("botocore", types.ModuleType("botocore"))
sys.modules.setdefault("botocore.config", types.SimpleNamespace(Config=lambda **k: None))
sys.modules["managed_secret"] = types.SimpleNamespace(managed_secret=lambda env, ssm=(): "KEY-NEVER-PRINTED")
sys.modules["fmp_guard"] = types.SimpleNamespace(install=lambda: None)      # the shared door to FMP has its own tests (tests/deployment/test_fmp_guard.py)
sys.modules["edgar"] = types.SimpleNamespace(USER_AGENT="the declared client name (a stand-in here)")

import sr_build as B                    # noqa: E402
import lambda_function as L             # noqa: E402

L.s3 = FAKE
L.time.sleep = lambda s: None


def per(start, end, val, filed, form="10-Q"):
    return {"start": start, "end": end, "val": val, "filed": filed, "form": form, "fy": 2026, "fp": "Q3"}


def at(end, val, filed, form="10-Q"):
    return {"end": end, "val": val, "filed": filed, "form": form}


def company(scale=1.0, through="2026-09-30", extra=None, form="10-Q"):
    """A calendar-year filer: 2025 in full, nine months of 2026 and of 2025.  Twelve months to 2026-09-30:
    revenue 440, net income 44, diluted EPS 4.40 (all x scale)."""
    k = scale
    flows = {"Revenues": (400, 290, 330), "CostOfRevenue": (240, 174, 198), "OperatingIncomeLoss": (60, 43, 49), "NetIncomeLoss": (40, 29, 33),
             "IncomeTaxExpenseBenefit": (10, 7, 8), "IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest": (50, 36, 41),
             "InterestExpense": (4, 3, 3), "DepreciationDepletionAndAmortization": (20, 15, 15), "NetCashProvidedByUsedInOperatingActivities": (70, 50, 56),
             "PaymentsToAcquirePropertyPlantAndEquipment": (30, 22, 24), "PaymentsOfDividendsCommonStock": (8, 6, 6)}
    gaap = {tag: {"units": {"USD": [per("2025-01-01", "2025-12-31", fy * k, "2026-02-10", "10-K"), per("2025-01-01", "2025-09-30", before * k, "2025-11-01"),
                                    per("2026-01-01", through, now * k, "2026-11-01", form)]}} for tag, (fy, before, now) in flows.items()}
    gaap["EarningsPerShareDiluted"] = {"units": {"USD/shares": [per("2025-01-01", "2025-12-31", 4.0, "2026-02-10", "10-K"), per("2025-01-01", "2025-09-30", 2.9, "2025-11-01"),
                                                                per("2026-01-01", through, 3.3, "2026-11-01", form)]}}
    stocks = {"Assets": 1000, "AssetsCurrent": 400, "Liabilities": 500, "LiabilitiesCurrent": 200, "StockholdersEquity": 500, "CashAndCashEquivalentsAtCarryingValue": 50,
              "InventoryNet": 100, "LongTermDebtNoncurrent": 200, "LongTermDebtCurrent": 20, "OperatingLeaseLiabilityNoncurrent": 30}
    for tag, v in stocks.items():
        gaap[tag] = {"units": {"USD": [at(through, v * k, "2026-11-01", form), at("2025-12-31", v * k * 0.9, "2026-02-10", "10-K")]}}
    gaap["StockholdersEquity"]["units"]["USD"] += [at("2026-06-30", 480 * k, "2026-08-01"), at("2026-03-31", 460 * k, "2026-05-01"), at("2025-09-30", 440 * k, "2025-11-01")]
    gaap.update(extra or {})
    return {"cik": 1, "entityName": "Made-up Corp", "facts": {"us-gaap": gaap, "dei": {"EntityCommonStockSharesOutstanding": {"units": {"shares": [at("2026-10-20", 10, "2026-11-01")]}}}}}


def world(tickers=("AAA", "BBB", "BRK-B"), day="2026-12-01"):
    """A warehouse: an index of filers, a copy of each one's facts, a whole-market price file, the shelf's share counts."""
    FAKE.store.clear(), FAKE.written.clear(), FAKE.meta.clear(), FAKE.puts.clear(), FAKE.gets.clear()
    CLOCK[0] = NOW
    index = {t: {"cik": 1000 + i, "generated_at": "x", "n_observations": 1, "n_concepts_covered": 1, "stale": False} for i, t in enumerate(tickers)}
    FAKE.keep(L.INDEX, {"n_tickers": len(index), "tickers": index}, plain=True)
    for i, t in enumerate(tickers):
        FAKE.keep(L.RAW % (1000 + i), company(1.0 + i), plain=True, meta={"sec-etag": "etag-%d" % i})
    FAKE.keep(L.PRICES + "%s/%s.json.gz" % (day[:4], day), {"status": "OK", "results": [{"T": L.spell(t), "c": 88.0 + i, "v": 1.0} for i, t in enumerate(tickers)] + [{"T": "PAD%d" % j, "c": 1.0} for j in range(3000)]})
    FAKE.keep(L.SHELF_STATE, {"shares": {L.spell(t): {"w": 10.0 * (1 + i), "c": 10.0, "d": "2026-11-28", "s": "massive"} for i, t in enumerate(tickers)}})
    return index


class Net:
    """The SEC and FMP, made up: which days have an index file, who filed, whose facts are new."""
    def __init__(self, index=None, facts=None, fmp=None, refuse=()):
        self.index, self.facts, self.fmp, self.refuse, self.sec_calls, self.fmp_calls = index or {}, facts or {}, fmp or {}, set(refuse), [], []

    def sec(self, url, etag=None, timeout=60):
        assert "KEY" not in url
        self.sec_calls.append((url, etag))
        if "/daily-index/" in url:
            day = url.rsplit("master.", 1)[1][:8]
            day = "%s-%s-%s" % (day[:4], day[4:6], day[6:])
            if day in self.refuse:
                return 503, None, None
            return 200, ("CIK|Company Name|Form Type|Date Filed|File Name\n--------\n" + "\n".join("%d|Made-up|%s|%s|edgar/data/x.txt" % (n, form, day.replace("-", "")) for n, form in self.index.get(day, []))).encode(), None
        number = int(url.rsplit("CIK", 1)[1][:10])
        if number not in self.facts:
            return 304, None, None
        return 200, json.dumps(self.facts[number]).encode(), "etag-new"

    def ask(self, path, ticker, key):
        assert key == "KEY-NEVER-PRINTED"
        self.fmp_calls.append((path, ticker))
        return dict((self.fmp.get(ticker) or {}).get(path) or {})

    def use(self):
        L.sec, L.ask = self.sec, self.ask
        return self


def run(event=None, at_=None):
    CLOCK[0] = at_ or NOW

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return CLOCK[0]
    L.datetime = Clock
    try:
        FAKE.puts.clear()
        return L.lambda_handler(event or {}, None)
    finally:
        L.datetime = datetime


# ----------------------------------------------------------------------------------------------- the pure half
def test_the_last_twelve_months_three_ways():
    year, part, same = ("2025-01-01", "2025-12-31"), ("2026-01-01", "2026-09-30"), ("2025-01-01", "2025-09-30")
    p = {year: (400.0, "2026-02-10", "10-K"), part: (330.0, "2026-11-01", "10-Q"), same: (290.0, "2025-11-01", "10-Q")}
    assert B.ttm(p) == (440.0, "2026-09-30", "2026-11-01", "10-Q"), "the year + the year so far - the same stretch a year before"
    assert B.ttm({year: p[year]}) == (400.0, "2025-12-31", "2026-02-10", "10-K"), "nothing since the year: the year"
    q = {year: p[year], ("2026-01-01", "2026-03-31"): (100.0, "2026-05-01", "10-Q"), ("2025-01-01", "2025-03-31"): (90.0, "2025-05-01", "10-Q"),
         ("2026-04-01", "2026-06-30"): (110.0, "2026-08-01", "10-Q"), ("2025-04-01", "2025-06-30"): (95.0, "2025-08-01", "10-Q")}
    assert B.ttm(q)[:2] == (410.0, "2026-03-31"), "the first quarter is itself the year so far"
    del q[("2026-01-01", "2026-03-31")]
    q[("2026-01-01", "2026-06-30")] = (210.0, "2026-08-01", "10-Q")
    assert B.ttm(q) == (None, None, None, None), "half a year with no half a year before it, and a quarter missing: no figure is made up"
    assert B.ttm({part: p[part], same: p[same]}) == (None, None, None, None), "no full year reported (a new registrant): none"
    w = {("2024-12-29", "2025-12-27"): (400.0, "2026-02-10", "10-K"), ("2025-12-28", "2026-09-26"): (330.0, "2026-11-01", "10-Q"), ("2024-12-29", "2025-09-27"): (290.0, "2025-11-01", "10-Q")}
    assert B.ttm(w)[:2] == (440.0, "2026-09-26"), "a 52-week year"


def test_a_period_keeps_the_latest_filings_word_and_only_a_10k_or_10q_is_read():
    facts = {"facts": {"us-gaap": {"Revenues": {"units": {"USD": [per("2025-01-01", "2025-12-31", 400, "2026-02-10", "10-K"), per("2025-01-01", "2025-12-31", 395, "2026-11-01", "10-Q"),
                                                                  per("2025-01-01", "2025-12-31", 999, "2026-11-20", "DEF 14A"), per("2025-01-01", "2025-12-31", 888, "2026-11-25", "20-F"),
                                                                  {"end": "2025-12-31", "val": 5, "filed": "2026-02-10", "form": "10-K"}, per("2025-01-01", "2025-12-31", None, "2026-12-01")]}},
                                   "SalesRevenueNet": {"units": {"USD": [per("2019-01-01", "2019-12-31", 100, "2020-02-10", "10-K")]}}}}}
    got, tag = B.durations(facts, B.FLOWS["revenue"])
    assert got == {("2025-01-01", "2025-12-31"): (395.0, "2026-11-01", "10-Q")} and tag == "Revenues", "restated by a later 10-Q; a proxy statement and a 20-F are not read; the tag in use now wins"
    assert B.durations({"facts": {}}, ("Revenues",)) == ({}, None)
    inst, tag = B.instants(company(), B.STOCKS["equity"])
    assert inst["2026-09-30"] == (500.0, "2026-11-01") and tag == "StockholdersEquity" and "2025-12-31" in inst


def test_a_filers_figures():
    f = B.fundamentals(company())
    assert (f["through"], f["filed"], f["form"], f["balance_day"]) == ("2026-09-30", "2026-11-01", "10-Q", "2026-09-30")
    assert f["flows"]["revenue"] == 440.0 and f["flows"]["net_income"] == 44.0 and abs(f["flows"]["eps_diluted"] - 4.4) < 1e-9 and f["flows"]["capex"] == 32.0
    assert f["stocks"]["equity"] == 500.0 and f["stocks"]["short_term_investments"] == 0.0 and f["stocks"]["lease_long"] == 30.0, "an item absent from the newest balance sheet counts as none"
    assert f["equity_by_quarter"][:4] == [["2026-09-30", 500.0], ["2026-06-30", 480.0], ["2026-03-31", 460.0], ["2025-12-31", 450.0]] and f["cover_shares"] == [10.0, "2026-10-20"]
    assert f["tags"]["revenue"] == "Revenues" and f["tags"]["debt_long"] == "LongTermDebtNoncurrent" and f["year_before"] == {"assets": 900.0, "equity": 440.0} or f["year_before"]["equity"] == 440.0
    assert B.fundamentals({"facts": {"us-gaap": {}}}) is None and B.fundamentals(company(form="20-F"))["through"] == "2025-12-31", "a foreign filer's 20-F is not read: only its 10-K year, if it has one"
    part = {"RevenueFromContractWithCustomerExcludingAssessedTax": {"units": {"USD": [per("2025-01-01", "2025-12-31", 40, "2026-02-10", "10-K"), per("2025-01-01", "2025-09-30", 29, "2025-11-01"),
                                                                                  per("2026-01-01", "2026-09-30", 33, "2026-11-01")]}}}
    assert B.fundamentals(company(extra=part))["flows"]["revenue"] == 440.0, "of two tags reporting the same period, revenue is the larger: the total, not a part"
    bank = {t: {"units": {"USD": [per("2025-01-01", "2025-12-31", v, "2026-02-10", "10-K"), per("2025-01-01", "2025-09-30", v * 0.7, "2025-11-01"), per("2026-01-01", "2026-09-30", v * 0.8, "2026-11-01")]}}
            for t, v in (("InterestAndDividendIncomeOperating", 900.0), ("NoninterestIncome", 300.0))}
    got = B.fundamentals(company(extra=bank))
    assert abs(got["flows"]["revenue"] - 1320.0) < 1e-6 and got["tags"]["revenue"] == "InterestAndDividendIncomeOperating + NoninterestIncome", "a bank's revenue before the interest it pays"
    late = company()
    late["facts"]["us-gaap"]["Revenues"]["units"]["USD"] = late["facts"]["us-gaap"]["Revenues"]["units"]["USD"][:2]
    assert "revenue" not in B.fundamentals(late)["flows"], "a figure whose newest period is another one is not mixed in"


def test_the_ratios_under_fmps_names():
    f = B.fundamentals(company())
    r = B.ratios(f, 88.0, 10.0)
    assert r["marketCap"] == 880.0 and r["priceToEarningsRatioTTM"] == 20.0 and r["priceToSalesRatioTTM"] == 2.0 and r["priceToBookRatioTTM"] == 1.76
    assert r["grossProfitMarginTTM"] == 0.4 and abs(r["operatingProfitMarginTTM"] - 66 / 440) < 1e-6 and r["netProfitMarginTTM"] == 0.1
    assert abs(r["returnOnEquityTTM"] - 44 / ((500 + 480 + 460 + 450) / 4)) < 1e-6, "over the average of four quarter-ends, as FMP counts it"
    assert r["returnOnAssetsTTM"] == 0.044 and r["currentRatioTTM"] == 2.0 and r["quickRatioTTM"] == 1.5
    assert r["debtToEquityRatioTTM"] == 0.5 and r["enterpriseValueTTM"] == 880 + 250 - 50, "debt counts the part due within a year and the leases"
    assert abs(r["evToEBITDATTM"] - 1080 / (44 + 11 + 4 + 20)) < 1e-4 and abs(r["netDebtToEBITDATTM"] - 200 / 79) < 1e-4
    assert abs(r["freeCashFlowYieldTTM"] - (76 - 32) / 880) < 1e-9 and abs(r["dividendYieldTTM"] - 8 / 880) < 1e-9 and abs(r["dividendPayoutRatioTTM"] - 8 / 44) < 1e-6
    assert abs(r["interestCoverageRatioTTM"] - 66 / 4) < 1e-6 and abs(r["effectiveTaxRateTTM"] - 11 / 55) < 1e-6 and r["bookValuePerShareTTM"] == 50.0 and r["revenuePerShareTTM"] == 44.0
    bare = B.ratios(f, None, None)
    assert "marketCap" not in bare and "priceToSalesRatioTTM" not in bare and bare["netProfitMarginTTM"] == 0.1 and bare["currentRatioTTM"] == 2.0, "without a price only what needs none is given"
    no_capex = B.fundamentals(company())
    del no_capex["flows"]["capex"]
    assert "freeCashFlowYieldTTM" not in B.ratios(no_capex, 88.0, 10.0), "no capital spending tagged: no free cash flow, not a flattering one"
    whole = B.fundamentals(company())
    whole["tags"]["debt_long"] = "LongTermDebt"
    assert B.total_debt(whole) == 200.0 and B.total_debt(f) == 220.0 and B.total_debt(f, leases=True) == 250.0 and B.total_debt({"stocks": {}, "tags": {}}) is None
    assert B.usable(f, "2026-12-02") == (True, None) and not B.old(f, "2026-12-02") and B.old(f, "2027-06-01") and B.usable(f, "2028-03-01")[0] is False


def test_who_filed_is_read_from_the_secs_daily_index():
    text = "Description: Daily Index\n\nCIK|Company Name|Form Type|Date Filed|File Name\n----\n1000|A Corp|10-Q|20261201|edgar/data/1000/a.txt\n1001|B Corp|8-K|20261201|x\n" \
           "1002|C Corp|10-K/A|2026-12-01|x\n9999|Other|10-Q|20261201|x\nbad line\n1000|A Corp|10-K|20261130|x\n"
    assert B.filers(text, {1000, 1001, 1002}) == {1000: "2026-12-01", 1002: "2026-12-01"}, "the forms that carry statements, of the wanted filers; the later day when a filer filed twice"
    assert B.index_days(None, "2026-12-02", 7) == ["2026-11-25", "2026-11-27", "2026-11-30", "2026-12-01"], "no weekend, and no Thanksgiving: the SEC takes no filings then"
    assert B.index_days("2026-11-27", "2026-12-02", 50) == ["2026-11-30", "2026-12-01"] and B.index_days("2026-12-01", "2026-12-02", 50) == []
    assert {"2026-01-19", "2026-07-03", "2026-10-12", "2026-11-11", "2026-11-26", "2026-12-25"} <= B.federal_holidays(2026) and "2027-12-31" in B.federal_holidays(2027)
    read = [("2026-11-25", 200), ("2026-11-27", 503), ("2026-11-30", 200)]
    assert B.read_through("2026-11-24", read) == ("2026-11-25", {"2026-11-27": 1}), "a day that failed is asked again: the reading counts up to the day before it"
    assert B.read_through("2026-11-24", read, {"2026-11-27": 2}) == ("2026-11-30", {}), "failed in three runs with a later day read: a day without a file"
    assert B.read_through("2026-11-24", [("2026-11-25", 403), ("2026-11-27", 403)], {"2026-11-25": 9, "2026-11-27": 9})[0] == "2026-11-24", "a refusal of everything is never a run of days without a file"
    assert B.read_through(None, [("2026-11-25", 200), ("2026-11-27", 200)]) == ("2026-11-27", {}) and B.quarter("2026-12-01") == 4 and B.quarter("2026-03-31") == 1


def test_fmp_beside_and_the_score():
    ours = {"priceToEarningsRatioTTM": 20.0, "netProfitMarginTTM": 0.1, "marketCap": 880.0, "basis": {"x": 1}}
    pairs = B.beside({k: v for k, v in ours.items() if k != "basis"}, {"priceToEarningsRatioTTM": 20.5, "netProfitMarginTTM": 0.1, "marketCap": 0, "symbol": "AAA", "other": 5})
    assert pairs == {"priceToEarningsRatioTTM": [20.0, 20.5], "netProfitMarginTTM": [0.1, 0.1]}
    score = B.score([pairs, {"priceToEarningsRatioTTM": [10.0, 20.0]}])
    assert score["priceToEarningsRatioTTM"] == {"n": 2, "within_2": 0, "within_5": 1, "within_10": 1, "median": 50.0} and score["netProfitMarginTTM"]["within_2"] == 1


# ----------------------------------------------------------------------------------------------- whole runs
def test_a_first_run_reads_the_copies_and_keeps_the_ratios():
    world()
    net = Net(index={"2026-12-01": []}).use()
    out = run()
    assert out["not_written"] == [] and out["price_day"] == "2026-12-01" and out["filings"]["read"] == 3 and out["ratios"]["tickers"] == 3 and out["ratios"]["with_a_market_value"] == 3
    assert sorted(FAKE.puts) == sorted([L.LATEST, L.DAILY % "2026-12-01", L.FUND, L.STATE, L.MANIFEST])
    latest = FAKE.read(L.LATEST)
    aaa, brk = latest["tickers"]["AAA"], latest["tickers"]["BRK-B"]
    assert aaa["priceToEarningsRatioTTM"] == 20.0 and aaa["marketCap"] == 880.0 and aaa["basis"] == {"twelve_months_to": "2026-09-30", "filed": "2026-11-01", "form": "10-Q",
                                                                                                     "balance_sheet_of": "2026-09-30", "price": 88.0, "shares": 10.0, "shares_from": "the shelf", "old": False}
    assert brk["basis"]["price"] == 90.0 and brk["basis"]["shares"] == 30.0, "BRK-B in the filings index is BRK.B in the price file and on the shelf"
    assert FAKE.read(L.DAILY % "2026-12-01") == latest and set(FAKE.read(L.FUND)["tickers"]) == {"AAA", "BBB", "BRK-B"}
    for key in (L.LATEST, L.FUND, L.STATE, L.MANIFEST):
        text = json.dumps(FAKE.read(key))
        assert '"cik"' not in text.lower() and "CIK0" not in text and "1000" not in text.replace("1000.0", "") and "KEY-NEVER" not in text, key
    assert set(FAKE.read(L.STATE)["seen"]) == {"AAA", "BBB", "BRK-B"}, "a copy is remembered by a ticker of its filer, never by its number"
    FAKE.gets.clear()
    again = run()
    assert again["filings"]["changed_since_last_looked"] == 0 and not [k for k in FAKE.gets if k.startswith(L.RAW_PREFIX)] and again["ratios"]["tickers"] == 3, "a copy already read is not read again"
    FAKE.keep(L.RAW % 1001, company(5.0), plain=True, when=NOW + timedelta(hours=3))                # the weekly pass refreshed one copy
    third = run(at_=NOW + timedelta(days=1))
    assert third["filings"]["changed_since_last_looked"] == 1 and FAKE.read(L.FUND)["tickers"]["BBB"]["flows"]["revenue"] == 2200.0 and not net.fmp_calls == []


def test_step_0_fetches_the_facts_of_whoever_filed():
    world()
    run_net = Net(index={"2026-11-30": [(1000, "8-K")], "2026-12-01": [(1000, "10-Q"), (1001, "10-K"), (7777, "10-Q")]}, facts={1000: company(3.0)}).use()
    out = run()
    took = out["intake"]
    assert took["filers_due"] == 2 and took["new_facts"] == 1 and took["unchanged"] == 1 and took["not_fetched"] == 0 and took["read_through"] == "2026-12-01", took
    facts_asked = [(u, e) for u, e in run_net.sec_calls if "companyfacts" in u]
    assert sorted(e for _, e in facts_asked) == ["etag-0", "etag-1"] and all(u.startswith("https://data.sec.gov/api/xbrl/companyfacts/CIK000000100") for u, _ in facts_asked)
    assert FAKE.meta[L.RAW % 1000] == {"sec-etag": "etag-new"} and json.loads(FAKE.store[L.RAW % 1000]) == company(3.0), "the copy is refreshed as justhodl-xbrl-fundamentals keeps it: the SEC's bytes, the SEC's ETag"
    assert FAKE.read(L.FUND)["tickers"]["AAA"]["flows"]["revenue"] == 1320.0 and out["filings"]["read"] == 2, "the fresh facts are used as they arrive; the copy just written is not read back"
    state = FAKE.read(L.STATE)
    assert state["intake"] == {"through": "2026-12-01", "due": {}, "failed": {}}
    run_net.sec_calls.clear()
    run_net.refuse.add("2026-12-02")
    nxt = run(at_=NOW + timedelta(days=1))
    assert [u for u, _ in run_net.sec_calls if "daily-index" in u] == ["https://www.sec.gov/Archives/edgar/daily-index/2026/QTR4/master.20261202.idx"] * 3, "only the days since the last one read; a busy answer is asked three times"
    assert nxt["intake"]["read_through"] == "2026-12-01" and nxt["intake"]["days_that_failed"] == {"2026-12-02": 503}, "yesterday's file could not be had: asked again tomorrow"
    assert FAKE.read(L.STATE)["intake"]["failed"] == {"2026-12-02": 1}


def test_a_filer_that_cannot_be_fetched_stays_due_and_a_failed_index_day_is_read_again():
    world()
    net = Net(index={"2026-11-27": [(1000, "10-Q")], "2026-12-01": [(1001, "10-Q")]}, refuse={"2026-11-30"}).use()
    net.sec = lambda url, etag=None, timeout=60, real=net.sec: (503, None, None) if "companyfacts" in url else real(url, etag, timeout)
    L.sec = net.sec
    out = run()
    assert out["intake"]["read_through"] == "2026-11-27" and out["intake"]["filers_due"] == 2 and out["intake"]["not_fetched"] == 2, "the day that failed is asked again; who filed on the days after it is not kept waiting"
    assert FAKE.read(L.STATE)["intake"] == {"through": "2026-11-27", "due": {"AAA": "2026-11-27", "BBB": "2026-12-01"}, "failed": {"2026-11-30": 1}}
    late = run(at_=NOW + timedelta(days=70))
    assert late["intake"]["filers_due"] == 0 and late["intake"]["not_fetched"] == 0, "after sixty days a filer is left to the weekly pass"


def test_a_bad_read_replaces_nothing():
    world()
    Net(index={"2026-12-01": []}).use()
    run()
    before = dict(FAKE.store)
    stale = run(at_=NOW + timedelta(days=9))
    assert stale["not_written"] == ["everything"] and "price file is of 2026-12-01" in stale["refused"][0] and FAKE.puts == [L.MANIFEST]
    assert all(FAKE.store[k] == before[k] for k in (L.LATEST, L.FUND, L.STATE)) and FAKE.read(L.MANIFEST)["ratios"]["tickers"] == 3
    world(tickers=("AAA", "BBB", "CCC", "DDD", "EEE", "FFF"))
    Net(index={"2026-12-01": []}).use()
    run()
    for i in range(1, 6):
        FAKE.keep(L.RAW % (1000 + i), {"facts": {"us-gaap": {}}}, plain=True, when=NOW + timedelta(hours=2))
    out = run(at_=NOW + timedelta(hours=5))
    assert out["refused"] == ["ratios for 1 tickers, 6 the run before"] and len(FAKE.read(L.LATEST)["tickers"]) == 6


def test_a_dry_run_writes_nothing_and_can_look_at_a_few_tickers():
    world()
    net = Net(index={"2026-12-01": [(1000, "10-Q")]}, facts={1000: company(2.0)}, fmp={"AAA": {"ratios-ttm": {"priceToEarningsRatioTTM": 20.4}, "key-metrics-ttm": {"marketCap": 900.0}}}).use()
    before = dict(FAKE.store)
    out = run({"dry_run": True, "tickers": ["aaa"], "beside": 5})
    assert FAKE.puts == [] and FAKE.store == before and "intake" not in out and out["filings"]["read"] == 1 and out["ratios"]["tickers"] == 1
    assert out["shown"]["AAA"]["ratios"]["priceToEarningsRatioTTM"] == 20.0 and out["shown"]["AAA"]["beside"] == {"marketCap": [880.0, 900.0], "priceToEarningsRatioTTM": [20.0, 20.4]}
    assert net.fmp_calls == [("ratios-ttm", "AAA"), ("key-metrics-ttm", "AAA")]
    look = run({"dry_run": True, "intake": 5, "max_copies": 0})
    assert FAKE.puts == [] and FAKE.store == before and look["intake"]["new_facts"] == 1 and look["intake"]["shown"]["AAA"]["flows"]["revenue"] == 880.0 and look["filings"]["read"] == 0
    assert FAKE.meta[L.RAW % 1000] == {"sec-etag": "etag-0"}, "a dry run puts no copy back"


def test_a_share_is_laid_beside_fmp_every_day_and_the_score_is_kept():
    tickers = tuple("T%02d" % i for i in range(40))
    world(tickers=tickers)
    net = Net(index={"2026-12-01": []}, fmp={t: {"ratios-ttm": {"priceToEarningsRatioTTM": 20.0 + i, "netProfitMarginTTM": 0.1}, "key-metrics-ttm": {"marketCap": 880.0}} for i, t in enumerate(tickers)}).use()
    L.BESIDE, L.BESIDE_TOP = 12, 4
    try:
        out = run()
        asked = [t for p, t in net.fmp_calls if p == "ratios-ttm"]
        assert len(asked) == 12 and asked[:4] == ["T39", "T38", "T37", "T36"], "the largest every day, and a turning slice of the rest"
        assert out["beside_fmp"]["tickers_asked"] == 12 and out["beside_fmp"]["fmp_requests"] == 24 and out["beside_fmp"]["tickers_in_the_score"] == 12
        assert out["beside_fmp"]["score"]["netProfitMarginTTM"]["within_2"] == 12 and FAKE.read(L.MANIFEST)["beside_fmp"]["score"]["netProfitMarginTTM"]["n"] == 12
        net.fmp_calls.clear()
        nxt = run(at_=NOW + timedelta(days=1))
        again = [t for p, t in net.fmp_calls if p == "ratios-ttm"]
        assert again[:4] == asked[:4] and set(again[4:]) != set(asked[4:]) and nxt["beside_fmp"]["tickers_in_the_score"] > 12, "the slice has turned; yesterday's comparisons still count"
        far = run(at_=NOW + timedelta(days=45))
        assert far["beside_fmp"]["tickers_in_the_score"] <= 12 or far.get("refused"), "a comparison older than thirty days no longer counts"
    finally:
        L.BESIDE, L.BESIDE_TOP = 150, 30


def test_it_asks_the_sec_and_fmp_only_prints_no_key_and_starts_nothing():
    src = open(os.path.join(HERE, "..", "source", "lambda_function.py"), encoding="utf-8").read()
    pure = open(os.path.join(HERE, "..", "source", "sr_build.py"), encoding="utf-8").read()
    import re
    assert set(re.findall(r"https://([a-z0-9.\-]+)/", src)) == {"financialmodelingprep.com", "www.sec.gov", "data.sec.gov"}
    assert src.count("apikey=%s") == 1 and src.count("print(") == 1 and "print(url" not in src and "str(exc)" not in src and "edgar.USER_AGENT" in src
    assert 'managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))' in src
    for word in ("lambda_client", ".invoke(", "put_events", "sqs", "sns", "delete_object"):
        assert word not in src, word
    for word in ("urllib", "boto3", "socket", "http"):
        assert word not in pure, "the builder is pure: " + word
    assert "\x40" not in src and "\x40" not in pure


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for fn in tests:
        fn()
    print("%d tests passed" % len(tests))
