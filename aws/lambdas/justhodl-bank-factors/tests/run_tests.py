"""justhodl-bank-factors offline tests: an in-memory S3 seeded with small bank fixtures (FMP bulk CSVs, walker JSON,
Polygon short interest, the grouped tape).  No network, no AWS, no key.

Run: python3 aws/lambdas/justhodl-bank-factors/tests/run_tests.py
"""
import csv
import gzip
import io
import json
import os
import sys
from datetime import date, datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.join(HERE, "..", "source")
SHARED = os.path.join(HERE, "..", "..", "..", "shared")
sys.path[:0] = [SRC, SHARED]
os.environ["FACTOR_BOOK_BUDGET_S"] = "120"
os.environ["FACTOR_BOOK_WORKERS"] = "4"
os.environ["FACTOR_BOOK_RETURNS_SESSIONS"] = "30"
os.environ["AWS_LAMBDA_FUNCTION_MEMORY_SIZE"] = "3008"
os.environ["FACTOR_BOOK_DB"] = os.path.join(os.environ.get("TMPDIR", "/tmp"), "factor-book-test.sqlite")


class S3Stub:
    def __init__(self):
        self.store, self.meta, self.puts = {}, {}, 0

    def get_object(self, Bucket, Key):
        if Key not in self.store:
            raise KeyError("NoSuchKey: " + Key)
        return {"Body": io.BytesIO(self.store[Key]), "Metadata": self.meta.get(Key) or {}}

    def head_object(self, Bucket, Key):
        if Key not in self.store:
            raise KeyError("NoSuchKey: " + Key)
        return {"ContentLength": len(self.store[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.store[Key] = Body if isinstance(Body, bytes) else Body.encode()
        self.meta[Key] = kw.get("Metadata") or {}
        self.puts += 1

    def list_objects_v2(self, Bucket, Prefix, MaxKeys=1000, ContinuationToken=None):
        return {"Contents": [{"Key": k} for k in sorted(k for k in self.store if k.startswith(Prefix))]}


def csv_gz(rows):
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=list(rows[0].keys()))
    w.writeheader()
    for r in rows:
        w.writerow(r)
    return gzip.compress(buf.getvalue().encode())


def jgz(obj):
    return gzip.compress(json.dumps(obj).encode())


def ms(d):
    return int(datetime(d.year, d.month, d.day, 4, tzinfo=timezone.utc).timestamp() * 1000)


def boot():
    import boto3
    s3 = S3Stub()
    boto3.client = lambda *a, **k: s3
    import fmp_bank
    fmp_bank._S3 = s3
    fmp_bank._cache.clear()
    fmp_bank._TABLES.clear()
    fmp_bank._MISSING.clear()
    for m in list(sys.modules):
        if m in ("lambda_function", "bank_enrich"):
            del sys.modules[m]
    import lambda_function as lf
    lf.s3 = s3
    lf._tls.c = s3

    class _Clock(datetime):          # the fixtures are dated around 2026-10-26; the engine's "today" must be too (the calendar join compares to now)
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 10, 26, 12, 0, tzinfo=tz or timezone.utc)
    lf.datetime = _Clock
    return lf, s3


SYMS = ["AAPL", "MSFT", "XOM", "JPM", "TINY", "BRK-B", "SPY", "OTCX", "SAP", "ABR-PD", "UZD"]      # SAP: Frankfurt -> out; SPY: ETF; OTCX: OTC; ABR-PD: a preferred; UZD: a plain-ticker senior note (issuer name, Polygon type BOND)


def seed(lf, s3, today):
    R = lf.FMP_ROOT
    prof = []
    for i, s in enumerate(SYMS):
        prof.append({"symbol": s, "price": 100 + 10 * i, "beta": 1.0 + i / 10, "volAvg": 1000000 * (i + 1), "mktCap": [3e12, 2.5e12, 4e11, 5e11, 1.5e8, 9e11, 5e11, 2e7, 2e11, 5e8, 4e8][i],
                     "lastDiv": 1.0, "range": "1-2", "changes": 0.5, "companyName": {"ABR-PD": "Arbor Realty Trust 6.25% Series D Preferred", "UZD": "United States Cellular Corporation"}.get(s, s + " Inc"), "currency": "USD", "cik": "0000%d" % (320193 + i), "isin": "US%d" % i, "cusip": str(i) * 9,
                     "exchange": "Nasdaq", "exchangeShortName": ["NASDAQ", "NASDAQ", "NYSE", "NYSE", "NASDAQ", "NYSE", "AMEX", "PNK", "XETRA", "NYSE", "NYSE"][i],
                     "industry": ["Consumer Electronics", "Software", "Oil & Gas", "Banks", "Software", "Insurance", "", "Software", "Software", "REIT - Mortgage", "Telecom Services"][i],
                     "website": "https://x", "description": "long text " * 50, "ceo": "x", "sector": ["Technology", "Technology", "Energy", "Financial Services", "Technology", "Financial Services", "", "Technology", "Technology", "Real Estate", "Communication Services"][i],
                     "country": "US", "fullTimeEmployees": 1000, "phone": "1", "address": "a", "city": "c", "state": "s", "zip": "z", "dcfDiff": 1, "dcf": 1, "image": "i",
                     "ipoDate": "1980-12-12", "defaultImage": "false", "isEtf": "true" if s == "SPY" else "false", "isActivelyTrading": "true", "isAdr": "false", "isFund": "false"})
    s3.store[R + "profile-bulk/part-0/latest.csv.gz"] = csv_gz(prof)
    stocks = [s for s in SYMS if s not in ("SPY", "SAP")]
    s3.store[R + "scores-bulk/latest.csv.gz"] = csv_gz([{"symbol": s, "reportedCurrency": "USD", "altmanZScore": 1.0 + i, "piotroskiScore": 3 + (i % 6), "workingCapital": 1, "totalAssets": 2, "retainedEarnings": 3, "ebit": 4, "marketCap": 5, "totalLiabilities": 6, "revenue": 7} for i, s in enumerate(stocks)])
    s3.store[R + "rating-bulk/latest.csv.gz"] = csv_gz([{"symbol": s, "rating": "B+", "overallScore": 3 + (i % 3), "discountedCashFlowScore": 3, "returnOnEquityScore": 4, "returnOnAssetsScore": 3, "debtToEquityScore": 2, "priceToEarningsScore": 1, "priceToBookScore": 2} for i, s in enumerate(stocks)])
    s3.store[R + "dcf-bulk/latest.csv.gz"] = csv_gz([{"symbol": s, "date": "2026-10-24", "dcf": (100 + 10 * i) * (1.2 if s == "XOM" else 0.9), "Stock Price": 100 + 10 * i} for i, s in enumerate(stocks)])
    s3.store[R + "price-target-summary-bulk/latest.csv.gz"] = csv_gz([{"symbol": s, "lastMonthCount": 5, "lastMonthAvgPriceTarget": (100 + 10 * i) * 1.1, "lastQuarterCount": 10, "lastQuarterAvgPriceTarget": 1, "lastYearCount": 1, "lastYearAvgPriceTarget": 1, "allTimeCount": 1, "allTimeAvgPriceTarget": 1, "publishers": "x"} for i, s in enumerate(stocks)])
    s3.store[R + "upgrades-downgrades-consensus-bulk/latest.csv.gz"] = csv_gz([{"symbol": s, "strongBuy": 2, "buy": 4, "hold": 2, "sell": 1 if s != "XOM" else 4, "strongSell": 1, "consensus": "Buy"} for s in stocks])
    s3.store[R + "key-metrics-ttm-bulk/latest.csv.gz"] = csv_gz([{"symbol": s, "marketCap": 1, "enterpriseValueTTM": 2, "evToEBITDATTM": 8 + 3 * i, "evToSalesTTM": 2, "freeCashFlowYieldTTM": 0.02 + 0.01 * i, "earningsYieldTTM": 0.03, "returnOnInvestedCapitalTTM": 0.05 * (i + 1), "returnOnEquityTTM": 0.2, "returnOnAssetsTTM": 0.1, "netDebtToEBITDATTM": 1.0 + i, "grahamNumberTTM": 50, "daysOfSalesOutstandingTTM": 40} for i, s in enumerate(stocks)])
    s3.store[R + "ratios-ttm-bulk/latest.csv.gz"] = csv_gz([{"symbol": s, "priceToEarningsRatioTTM": [30, 35, 12, 11, -5, 15, 9, 8, 7][i], "priceToBookRatioTTM": 5, "priceToSalesRatioTTM": 3, "priceToFreeCashFlowRatioTTM": 25, "grossProfitMarginTTM": 0.4 + 0.02 * i, "netProfitMarginTTM": 0.2, "operatingProfitMarginTTM": 0.3, "dividendYieldTTM": 0.01, "dividendPayoutRatioTTM": 0.2, "currentRatioTTM": 1.1, "debtToEquityRatioTTM": 1.5, "interestCoverageRatioTTM": 20} for i, s in enumerate(stocks)])
    s3.store[R + "peers-bulk/latest.csv.gz"] = csv_gz([{"symbol": s, "peersList": "A,B,C"} for s in stocks])
    s3.store[R + "etf-holder-bulk/part-0/latest.csv.gz"] = csv_gz([{"symbol": "SPY", "asset": "AAPL", "name": "Apple", "isin": "x", "cusip": "y", "sharesNumber": 100, "weightPercentage": 6.5, "marketValue": 1e9, "updatedAt": "2026-10-24", "updated": "x"},
                                                                       {"symbol": "QQQ", "asset": "AAPL", "name": "Apple", "isin": "x", "cusip": "y", "sharesNumber": 50, "weightPercentage": 8.0, "marketValue": 5e8, "updatedAt": "2026-10-24", "updated": "x"},
                                                                       {"symbol": "SPY", "asset": "MSFT", "name": "Msft", "isin": "x", "cusip": "y", "sharesNumber": 90, "weightPercentage": 6.0, "marketValue": 9e8, "updatedAt": "2026-10-24", "updated": "x"}])
    s3.store[R + "income-statement-growth-bulk/2025/annual.csv.gz"] = csv_gz([{"symbol": s, "date": "2025-09-30", "fiscalYear": "2025", "period": "FY", "reportedCurrency": "USD", "growthRevenue": 0.05 + 0.02 * i, "growthEPS": 0.1, "growthNetIncome": 0.08, "growthEBITDA": 0.07, "growthOperatingIncome": 0.06, "growthGrossProfit": 0.05, "growthWeightedAverageShsOutDil": -0.01} for i, s in enumerate(stocks)])
    s3.store[R + "income-statement-growth-bulk/2024/annual.csv.gz"] = csv_gz([{"symbol": s, "date": "2024-09-30", "fiscalYear": "2024", "period": "FY", "reportedCurrency": "USD", "growthRevenue": 0.01, "growthEPS": 0.02, "growthNetIncome": 0.0, "growthEBITDA": 0.0, "growthOperatingIncome": 0.0, "growthGrossProfit": 0.0, "growthWeightedAverageShsOutDil": 0.0} for s in stocks])
    s3.store[R + "earnings-surprises-bulk/2026/year.csv.gz"] = csv_gz([{"symbol": s, "date": d, "actualEarningResult": a, "estimatedEarning": e, "lastUpdated": "2026-10-24"} for s in stocks for d, a, e in (("2026-07-31", 1.1, 1.0), ("2026-04-30", 0.9, 1.0), ("2026-01-31", 1.2, 1.0))])
    s3.store[R + "earnings-surprises-bulk/2025/year.csv.gz"] = csv_gz([{"symbol": s, "date": "2025-10-31", "actualEarningResult": 1.0, "estimatedEarning": 0.8, "lastUpdated": "2025-11-01"} for s in stocks])
    s3.store[R + "manifest.json"] = json.dumps({"updated_at": "2026-10-25T23:25:00+00:00", "dated_keys": ["income-statement-growth-bulk/2025/annual", "income-statement-growth-bulk/2024/annual", "earnings-surprises-bulk/2026/year", "earnings-surprises-bulk/2025/year"]}).encode()
    W = lf.WALKER_ROOT
    s3.store[W + "manifest.json"] = json.dumps({"updated_at": "2026-10-25T23:40:00+00:00"}).encode()
    s3.store[W + "shares-float-all/2026-10-24/p000.json.gz"] = jgz([{"symbol": s, "date": "2026-10-24", "freeFloat": 99.0, "floatShares": 1e9 if s != "TINY" else 5e6, "outstandingShares": 1.1e9} for s in stocks])
    s3.store[W + "shares-float-all/2026-10-25/p000.json.gz"] = jgz([{"symbol": s, "date": "2026-10-25", "freeFloat": 98.0, "floatShares": 1e9 if s != "TINY" else 4e6, "outstandingShares": 1.1e9} for s in stocks])
    m = today.strftime("%Y-%m")
    s3.store[W + "earnings-calendar/%s.json.gz" % m] = jgz([{"symbol": "AAPL", "date": (today + timedelta(days=3)).isoformat(), "epsEstimated": 1.5}, {"symbol": "AAPL", "date": (today - timedelta(days=80)).isoformat(), "epsEstimated": 1.4}])
    s3.store[W + "dividends-calendar/%s.json.gz" % m] = jgz([{"symbol": "XOM", "date": (today + timedelta(days=9)).isoformat(), "dividend": 0.99}])
    P = lf.POLY_ROOT
    s3.store[P + "manifest.json"] = json.dumps({"updated_at": "2026-10-25T22:55:00+00:00"}).encode()
    s3.store[P + "tickers-stocks-active/latest.json.gz"] = jgz({"status": "OK", "results": [{"ticker": t, "type": ty, "market": "stocks", "active": True} for t, ty in
                                                                 (("AAPL", "CS"), ("MSFT", "CS"), ("XOM", "CS"), ("JPM", "CS"), ("TINY", "CS"), ("BRK.B", "CS"), ("SPY", "ETF"), ("ABRpD", "PFD"), ("UZD", "BOND"))]})
    s3.store[P + "short-interest/TINY.json.gz"] = jgz({"results": [{"settlement_date": "2026-09-30", "short_interest": 400000, "avg_daily_volume": 100000, "days_to_cover": 4.0, "ticker": "TINY"},
                                                                     {"settlement_date": "2026-10-15", "short_interest": 1000000, "avg_daily_volume": 125000, "days_to_cover": 8.0, "ticker": "TINY"}]})
    s3.store[P + "short-interest/AAPL.json.gz"] = jgz({"results": [{"settlement_date": "2026-10-15", "short_interest": 10000000, "avg_daily_volume": 50000000, "days_to_cover": 0.2, "ticker": "AAPL"}]})
    s3.store[P + "short-volume/TINY.json.gz"] = jgz({"results": [{"date": "2026-10-%02d" % d, "short_volume": 60, "total_volume": 100, "ticker": "TINY"} for d in range(17, 25)]})
    # v1.0.6: FINRA's own short interest via justhodl-short-interest's consumer layer (strings as the layer reports them)
    s3.store["data/short-interest-tickers.json"] = json.dumps({"contract": "short-interest-tickers.v1", "schema_version": "1", "generated_at": "2026-10-25T01:00:00+00:00",
        "settlement_date": "2026-10-15", "source": "FINRA", "by_ticker": {
            "AAPL": {"ticker": "AAPL", "short_interest": "11000000", "prev_short_interest": "10000000", "change_pct": "10.0", "avg_daily_volume": "50000000", "days_to_cover": "0.22", "dtc_effective": "0.22", "dtc_status": "reported", "settlement_date": "2026-10-15", "latest": True},
            "JPM": {"ticker": "JPM", "short_interest": "20000000", "prev_short_interest": "25000000", "change_pct": "-20.0", "avg_daily_volume": "10000000", "days_to_cover": None, "dtc_effective": "2.0", "dtc_status": "reconstructed", "settlement_date": "2026-10-15", "latest": True},
            "TINY": {"ticker": "TINY", "short_interest": "1000000", "prev_short_interest": "400000", "change_pct": "150.0", "avg_daily_volume": "100000", "days_to_cover": "10", "dtc_effective": "10", "dtc_status": "reported", "settlement_date": "2026-10-15", "latest": True}}}).encode()
    G = lf.GROUPED_ROOT
    d, n = today, 0
    sessions = []
    while n < 30:
        d -= timedelta(days=1)
        if d.weekday() < 5:
            sessions.append(d)
            n += 1
    sessions.reverse()
    for i, sd in enumerate(sessions):
        rows = []
        for s in ("AAPL", "MSFT", "XOM", "JPM", "TINY", "BRK.B"):
            base = {"AAPL": 100.0, "MSFT": 200.0, "XOM": 50.0, "JPM": 150.0, "TINY": 2.0, "BRK.B": 400.0}[s]
            px = base * (1 + 0.01 * i) if s != "XOM" else base * (1 - 0.005 * i)
            rows.append({"T": s, "o": px, "h": px * 1.01, "l": px * 0.99, "c": px, "v": 1000000, "vw": px, "t": ms(sd), "n": 10})
        s3.store[G + "%d/%s.json.gz" % (sd.year, sd.isoformat())] = jgz({"resultsCount": len(rows), "results": rows})
    return stocks, sessions


def test_join_writes_one_doc_per_us_symbol_with_derived_fields_ranks_and_a_matrix():
    lf, s3 = boot()
    today = date(2026, 10, 26)
    stocks, sessions = seed(lf, s3, today)
    out = lf.lambda_handler({}, None)
    assert out["ok"], out
    assert out["symbols"] == 10 and out["written"] == 10 and out["failed"] == 0, out      # 11 profiles - SAP (Frankfurt) = 10 US-listed; SPY, OTCX, ABR-PD, UZD kept with flags
    man = json.loads(s3.store[lf.MANIFEST_KEY])
    assert man["universe"] == 10 and man["etfs"] == 1 and man["otc"] == 1 and man["preferreds"] == 1 and man["common_stocks"] == 6, man
    assert man["debt_or_structured"] == 1 and man["typed_by_polygon"] == 9 and man["sources"]["polygon_types"] == {"reference_tickers": 9, "typed": 9}, man
    uzd = json.loads(gzip.decompress(s3.store[lf.ROOT + "symbols/UZD.json.gz"]))["identity"]
    assert uzd["security_type"] == "BOND" and uzd["is_debt_or_structured"] is True and uzd["is_common"] is False and uzd["is_preferred"] is False, uzd
    abr = json.loads(gzip.decompress(s3.store[lf.ROOT + "symbols/ABR-PD.json.gz"]))["identity"]
    assert abr["security_type"] == "PFD" and abr["is_preferred"] is True and abr["is_common"] is False, abr          # FMP ABR-PD <-> Polygon ABRpD
    assert json.loads(gzip.decompress(s3.store[lf.ROOT + "symbols/AAPL.json.gz"]))["identity"]["is_common"] is True
    assert json.loads(gzip.decompress(s3.store[lf.ROOT + "symbols/OTCX.json.gz"]))["identity"]["security_type"] is None     # not in the reference list: heuristics stand
    assert man["coverage"]["scores"] == 9 and man["coverage"]["short"] == 2 and man["coverage"]["float"] == 9 and man["coverage"]["returns"] == 6, man["coverage"]
    assert man["schema_found"]["altman_z"] == "scores.altmanZScore" and man["schema_found"]["pe"] == "ratios_ttm.priceToEarningsRatioTTM", man["schema_found"]
    assert man["as_of"]["fmp-bank"].startswith("2026-10-25") and man["as_of"]["float"] == "2026-10-25" and man["as_of"]["polygon-tape"] == sessions[-1].isoformat()
    aapl = json.loads(gzip.decompress(s3.store[lf.ROOT + "symbols/AAPL.json.gz"]))
    assert aapl["identity"]["sector"] == "Technology" and "description" not in aapl["profile"] and aapl["profile"]["price"] == 100
    assert aapl["scores"]["altmanZScore"] == 1.0 and aapl["scores"]["piotroskiScore"] == 3
    d = aapl["derived"]
    assert abs(d["dcf_upside_pct"] - (-10.0)) < 1e-6 and abs(d["pt_upside_pct"] - 10.0) < 1e-6, d
    assert d["consensus_n"] == 10 and abs(d["consensus_score"] - 0.5) < 1e-9, d           # (2*2 + 4 - 1 - 2*1) / 10
    assert d["beat_rate_4q"] == 0.75 and d["last_surprise_pct"] == 10.0 and d["last_surprise_date"] == "2026-07-31", d   # 3 of 4 beat, newest first
    assert abs(d["short_pct_float"] - 1.0) < 1e-9 and d["si_settlement_date"] == "2026-10-15" and d["short_source"] == "polygon", d
    # v1.0.6 FINRA beside Polygon: AAPL has both (Polygon 10.0M vs FINRA 11.0M -> -9.09 %), JPM only FINRA (stands in for short_pct_float)
    assert d["finra_short_interest"] == 11000000 and d["finra_days_to_cover"] == 0.22 and d["finra_si_change_pct"] == 10.0 and d["finra_settlement_date"] == "2026-10-15", d
    assert abs(d["finra_vs_polygon_si_pct"] - (-9.0909)) < 1e-3, d
    assert aapl["finra_short"]["dtc_status"] == "reported"
    jpm0 = json.loads(gzip.decompress(s3.store[lf.ROOT + "symbols/JPM.json.gz"]))["derived"]
    assert jpm0["short_source"] == "finra" and abs(jpm0["short_pct_float"] - 2.0) < 1e-9 and jpm0["finra_days_to_cover"] == 2.0 and jpm0["finra_si_change_pct"] == -20.0, jpm0
    assert "finra_vs_polygon_si_pct" not in jpm0 and jpm0["si_settlement_date"] == "2026-10-15"
    assert man["coverage"]["finra_short"] == 3 and man["as_of"]["finra-short-interest"] == "2026-10-15", man["coverage"]
    assert man["sources"]["finra_short"] == {"source": "short-interest-tickers", "tickers": 3, "settlement_date": "2026-10-15", "generated_at": "2026-10-25T01:00:00+00:00"}, man["sources"]
    assert "finra_short_interest" in man["fields"] and "finra_vs_polygon_si_pct" in man["fields"]
    assert d["etf_holder_count"] == 2 and abs(d["etf_weight_sum"] - 14.5) < 1e-9 and aapl["etf_holders"]["top"][0]["etf"] == "QQQ"
    assert d["n_peers"] == 3 and d["next_earnings_date"] == "2026-10-29", d
    assert aapl["growth"]["growthRevenue"] == 0.05 and aapl["growth"]["fiscalYear"] == "2025"             # newest fiscal year wins
    assert aapl["float"]["floatShares"] == 1e9 and aapl["float"]["date"] == "2026-10-25"                   # newest day's pages
    r = aapl["returns"]
    assert r["close"] > 100 and r["ret_1d"] is not None and r["ret_21d"] is not None and "ret_63d" not in r and "high_52w" not in r   # 30 sessions seeded
    assert r["dollar_vol_20d"] > 0 and r["volatility_20d"] is not None
    tiny = json.loads(gzip.decompress(s3.store[lf.ROOT + "symbols/TINY.json.gz"]))
    assert tiny["short"]["settlement_date"] == "2026-10-15" and tiny["short"]["short_interest"] == 1000000 and tiny["short"]["prev_short_interest"] == 400000
    assert abs(tiny["derived"]["short_pct_float"] - 25.0) < 1e-9 and tiny["derived"]["short_volume_ratio"] == 0.6, tiny["derived"]
    # v1.0.10 newest-source short read: TINY polygon 1.0M vs 0.4M before; JPM FINRA only 20M vs 25M; ties keep Polygon
    td = tiny["derived"]
    assert td["si_shares"] == 1000000 and td["si_prev_shares"] == 400000 and abs(td["si_change_pct"] - 150.0) < 1e-9 and td["si_settle_ymd"] == 20261015, td
    jd = json.loads(gzip.decompress(s3.store[lf.ROOT + "symbols/JPM.json.gz"]))["derived"]
    assert jd["si_shares"] == 20000000 and jd["si_prev_shares"] == 25000000 and abs(jd["si_change_pct"] - (-20.0)) < 1e-9 and jd["short_source"] == "finra", jd
    assert d["si_shares"] == 10000000 and d["si_prev_shares"] is None and d["si_change_pct"] is None and d["short_source"] == "polygon", d
    assert all(f in man["fields"] for f in ("si_shares", "si_prev_shares", "si_change_pct", "si_settle_ymd")), man["fields"]
    # ranks: XOM is the cheapest positive-PE name among the 6 common stocks (12 vs 30/35/11?) -> JPM 11 is cheapest; TINY's -5 is excluded as not cheap
    jpm = json.loads(gzip.decompress(s3.store[lf.ROOT + "symbols/JPM.json.gz"]))
    assert jpm["ranks"]["pct_pe"] == 100.0, jpm["ranks"]
    assert tiny["ranks"].get("pct_pe") is None and tiny["ranks"]["pct_float_shares"] == 100.0        # the smallest float ranks highest; too few short rows here for the squeeze composite
    assert all(0 <= v <= 100 for v in aapl["ranks"].values()), aapl["ranks"]
    assert "pct_roic" in aapl["ranks"] and not any(k.startswith("spct_") for k in aapl["ranks"]), aapl["ranks"]   # sector ranks need >= 5 names in the sector (3 here)
    assert set(aapl["composites"]) == {"value", "quality", "growth", "momentum", "squeeze", "street"} and aapl["composites"]["value"] is not None
    spy = json.loads(gzip.decompress(s3.store[lf.ROOT + "symbols/SPY.json.gz"]))
    assert spy["identity"]["is_etf"] is True and not spy["ranks"], spy["ranks"]                # ETFs are documented but never ranked
    otc = json.loads(gzip.decompress(s3.store[lf.ROOT + "symbols/OTCX.json.gz"]))
    assert otc["identity"]["is_otc"] is True and not otc["ranks"]
    pref = json.loads(gzip.decompress(s3.store[lf.ROOT + "symbols/ABR-PD.json.gz"]))
    assert pref["identity"]["is_preferred"] is True and not pref["ranks"] and pref["scores"]            # documented, never ranked
    # the matrix: columnar, every symbol, curated fields + ranks + composites
    m = json.loads(gzip.decompress(s3.store[lf.ROOT + "matrix/core.json.gz"]))
    assert m["n"] == 10 and len(m["symbols"]) == 10 and "altman_z" in m["cols"] and "pct_pe" in m["cols"] and "composite_value" in m["cols"] and "is_preferred" in m["cols"]
    i = m["symbols"].index("AAPL")
    assert m["cols"]["altman_z"][i] == 1.0 and m["cols"]["dcf_upside_pct"][i] == -10.0 and m["cols"]["short_pct_float"][i] == 1.0 and m["cols"]["sector"][i] == "Technology"
    assert "BRK-B" in m["symbols"] and m["cols"]["close"][m["symbols"].index("BRK-B")] > 400                  # dash <-> dot joined to the tape
    uni = json.loads(gzip.decompress(s3.store[lf.ROOT + "universe.json.gz"]))
    assert set(uni["symbols"]) == {"AAPL", "MSFT", "XOM", "JPM", "TINY", "BRK-B", "SPY", "OTCX", "ABR-PD", "UZD"}
    # second run: nothing changed -> no symbol doc re-put (write-if-changed); matrix/universe/manifest/state refreshed
    puts = s3.puts
    out2 = lf.lambda_handler({}, None)
    assert out2["written"] == 0 and out2["unchanged"] == 10, out2
    ncols = len(json.loads(gzip.decompress(s3.store[lf.ROOT + "matrix/index.json.gz"]))["columns"])
    assert s3.puts - puts == 5 + ncols + 1, (s3.puts - puts, ncols)                                        # lease, matrix, universe, state, manifest + the column files + the index
    # a changed bank value re-writes only that symbol
    s3.store[lf.FMP_ROOT + "scores-bulk/latest.csv.gz"] = csv_gz([{"symbol": s, "reportedCurrency": "USD", "altmanZScore": (9.9 if s == "MSFT" else 1.0 + i), "piotroskiScore": 3 + (i % 6), "workingCapital": 1, "totalAssets": 2, "retainedEarnings": 3, "ebit": 4, "marketCap": 5, "totalLiabilities": 6, "revenue": 7} for i, s in enumerate(stocks)])
    import fmp_bank
    fmp_bank._TABLES.clear()
    fmp_bank._cache.clear()
    out3 = lf.lambda_handler({}, None)
    assert out3["written"] >= 1 and out3["written"] <= 8, out3          # MSFT changed; ranks of its sector peers may move too
    msft = json.loads(gzip.decompress(s3.store[lf.ROOT + "symbols/MSFT.json.gz"]))
    assert msft["scores"]["altmanZScore"] == 9.9 and msft["ranks"]["pct_altman_z"] == 100.0


def finra_shard_fixture():
    """A real FINRA research head + one record shard built with the short-interest modules' own field contract."""
    import short_interest_research_model as si_model
    import short_interest_research_store as si_store
    import short_interest_measurements as si_meas
    def point(**values):
        base = {name: None for name in si_meas.POINT_FIELDS}
        base.update(values)
        return [base[name] for name in si_meas.POINT_FIELDS]
    def record(sym, name, si, prev, adv, dtc, pct, settlement="2026-10-15"):
        ident = {"symbolCode": sym, "issueName": name, "issuerServicesGroupExchangeCode": "R", "marketClassCode": "NNM"}
        return {"identity": ident, "latest_settlement_present": True, "observations": [point(
            settlementDate=settlement, currentShortPositionQuantity=si, previousShortPositionQuantity=prev, averageDailyVolumeQuantity=adv,
            daysToCoverQuantity=dtc, changePercent=pct, computed_change_shares=str(int(si) - int(prev)), computed_change_pct=pct,
            days_to_cover_status="matches_reconstructed_rounded_ratio", change_pct_reconciliation="matches_rounded_formula",
            reconstructed_position_to_reported_adv_days=dtc, matches_reported_previous_quantity=True, revisionFlag=None, stockSplitFlag=None, **ident)]}
    records = {}
    for args in (("AAPL", "Apple Inc. Common Stock", "11000000", "10000000", "50000000", "0.22", "10.0"),
                 ("JPM", "JPMorgan Chase", "20000000", "25000000", "10000000", "2.0", "-20.0"),
                 ("TINY", "Tiny Corp", "1000000", "400000", "100000", "10", "150.0")):
        rec = record(*args)
        rid = si_model.record_id(tuple(rec["identity"][k] for k in si_meas.GRAIN))
        records[rid] = rec
    shard = {"contract": "short-interest-record-shard.v1", "records": records}
    body = si_model.encoded(shard)
    ref = si_store.identity(body, "records")
    head = {"contract": si_model.CONTRACT, "engine": "justhodl-short-interest", "generated_at": "2026-10-26T21:01:07+00:00", "settlement_date": "2026-10-15",
            "record_shards": {"00": ref}, "counts": {"issues": 3}, "calls_eligible": False, "sizing_eligible": False, "execution_eligible": False, "forecast_qualified": False}
    return si_model.CURRENT, si_model.encoded(head), ref["key"], body


def test_finra_join_reads_the_research_head_shards_when_the_consumer_artifact_is_absent():
    lf, s3 = boot()
    today = date(2026, 10, 26)
    seed(lf, s3, today)
    del s3.store["data/short-interest-tickers.json"]                       # the layer has never published (16 MB bound vs a 19 MB artifact)
    head_key, head, shard_key, shard = finra_shard_fixture()
    s3.store[head_key] = head
    s3.store[shard_key] = shard
    out = lf.lambda_handler({}, None)
    assert out["ok"], out
    man = json.loads(s3.store[lf.MANIFEST_KEY])
    assert man["coverage"]["finra_short"] == 3 and man["as_of"]["finra-short-interest"] == "2026-10-15", man["coverage"]
    src = man["sources"]["finra_short"]
    assert src["source"] == "research-head-shards" and src["tickers"] == 3 and src["shards"] == 1 and src["ambiguous_symbols"] == 0, src
    d = json.loads(gzip.decompress(s3.store[lf.ROOT + "symbols/AAPL.json.gz"]))["derived"]
    assert d["finra_short_interest"] == 11000000 and d["finra_days_to_cover"] == 0.22 and d["finra_si_change_pct"] == 10.0 and d["short_source"] == "polygon", d
    jpm = json.loads(gzip.decompress(s3.store[lf.ROOT + "symbols/JPM.json.gz"]))["derived"]
    assert jpm["short_source"] == "finra" and abs(jpm["short_pct_float"] - 2.0) < 1e-9, jpm
    # a shard whose bytes differ from the head's identity is refused whole (nothing partial)
    s3.store[shard_key] = shard + b" "
    lf.lambda_handler({"force": True}, None)
    man = json.loads(s3.store[lf.MANIFEST_KEY])
    assert man["coverage"]["finra_short"] == 0 and "shards failed verification" in man["sources"]["finra_short"]["reason"], man["sources"]["finra_short"]


def test_lease_missing_bank_and_no_returns_flag():
    lf, s3 = boot()
    out = lf.lambda_handler({}, None)
    assert out["ok"] is False and "profile-bulk" in out["error"], out                                      # nothing banked: says so, writes nothing
    today = date(2026, 10, 26)
    seed(lf, s3, today)
    import fmp_bank
    fmp_bank._MISSING.clear()                       # the reader remembers a miss for 15 min; a fresh day is a fresh container
    fmp_bank._cache.clear()
    s3.store[lf.STATE_KEY] = json.dumps({"lease_until": 9e12}).encode()
    assert lf.lambda_handler({}, None).get("skipped") == "lease_held"
    out = lf.lambda_handler({"force": True, "no_returns": True}, None)
    assert out["ok"] and out["returns"].get("skipped") and out["coverage"]["returns"] == 0, out
    aapl = json.loads(gzip.decompress(s3.store[lf.ROOT + "symbols/AAPL.json.gz"]))
    assert aapl["returns"] is None and aapl["derived"]["price_used"] == 100                                 # profile price when the tape is absent


def test_bank_enrich_sdk_reads_the_book_and_attaches_with_provenance():
    lf, s3 = boot()
    today = date(2026, 10, 26)
    seed(lf, s3, today)
    assert lf.lambda_handler({}, None)["ok"]
    import boto3
    boto3.client = lambda *a, **k: s3
    import bank_enrich as be
    be._tls.c = s3
    be._DOCS.clear()
    be._MATRIX.update(at=0, doc=None)
    be._MANIFEST.update(at=0, doc=None)
    assert be.available() and be.as_of()["fmp-bank"].startswith("2026-10-25")
    f = be.factor("aapl")
    assert f and f["scores"]["altmanZScore"] == 1.0 and f["derived"]["pt_upside_pct"] == 10.0
    assert be.factor("BRK.B")["identity"]["symbol"] == "BRK-B" and be.factor("NOPE") is None
    fs = be.factors(["AAPL", "XOM", "NOPE"])
    assert set(fs) == {"AAPL", "XOM"}
    m = be.matrix()
    assert m["n"] == 10 and be.lookup("JPM", ["pe", "pct_pe"]) == {"pe": 11.0, "pct_pe": 100.0}
    idx = be.index()
    assert idx and idx["n"] == 10 and "altman_z" in idx["columns"] and set(idx["identity"]) >= {"sector", "is_etf", "is_preferred", "is_common", "security_type"}
    assert be.column("altman_z")[idx["symbols"].index("MSFT")] == 2.0 and be.column("nope") is None
    assert set(be._COLS) == {"pe", "pct_pe", "altman_z"}                                                   # projection: only the asked columns were read
    cheap = be.screen(lambda r: r["pe"] is not None and 0 < r["pe"] < 20, fields=["pe", "mcap"])
    assert {r["symbol"] for r in cheap} == {"XOM", "JPM", "BRK-B"}, cheap                                 # TINY (-5), SPY/OTCX, ABR-PD (pe 9, a preferred) and UZD (pe 7, a senior note typed BOND by Polygon) excluded
    out = {"generated": "x", "picks": [{"ticker": "AAPL", "score": 1}, {"ticker": "NOPE", "score": 0}], "nested": {"rows": [{"symbol": "TINY"}]}}
    out = be.attach(out)
    b = out["bank_enrichment"]
    assert b["source"] == "justhodl-bank-factors" and b["as_of"]["fmp-bank"] and b["n"] == 2 and b["missing"] == ["NOPE"], b
    assert b["rows"]["AAPL"]["altman_z"] == 1.0 and b["rows"]["AAPL"]["pt_upside_pct"] == 10.0 and b["rows"]["TINY"]["short_pct_float"] == 25.0
    assert set(b["fields"]) == set(be.DEFAULT_FIELDS) and out["picks"][0]["score"] == 1                     # additive: the engine's own keys untouched
    # quote(): the column projection answers it (no per-symbol document read); labelled as the bank close with identity
    n_docs = len(be._DOCS)
    qt = be.quote("aapl")
    assert qt and qt["source"].startswith("factor-book (bank close") and qt["price"] is not None and qt["marketCap"] is not None, qt
    assert qt["sector"] is not None and qt["exchange"] is not None and qt["symbol"] == "AAPL" and qt["as_of"]["fmp-bank"] and qt["name"] == "AAPL Inc", qt
    ctx = be.context("tiny")
    assert ctx and ctx["short_pct_float"] == 25.0 and ctx["altman_z"] is not None and ctx["source"] == "factor-book (bank close)" and ctx["as_of"]["fmp-bank"], ctx
    assert be.context("NOPE") is None and set(be.CONTEXT_FIELDS) <= set(ctx)
    assert len(be._DOCS) == n_docs and be.quote("NOPE") is None, "quote() must come from the projection, not the symbol documents"
    # squeeze(): the standard block from the projection, labelled; absent name -> None
    sq = be.squeeze("tiny")
    assert sq and sq["symbol"] == "TINY" and sq["short_pct_float"] == 25.0 and sq["source"].startswith("factor-book") and sq["as_of"]["fmp-bank"], sq
    assert set(be.SQUEEZE_FIELDS) <= set(sq) and be.squeeze("NOPE") is None and set(be.squeezes(["TINY", "NOPE", "aapl"])) == {"TINY", "AAPL"}
    # many symbols -> the matrix path; the same field names
    out2 = be.attach({"rows": [{"symbol": s} for s in ("AAPL MSFT XOM JPM TINY BRK-B SPY OTCX ABR-PD UZD".split() * 3)]}, fields=["altman_z", "composite_value"])
    assert out2["bank_enrichment"]["n"] == 10 and out2["bank_enrichment"]["rows"]["MSFT"]["altman_z"] == 2.0
    # a dead bucket never raises
    be._tls.c = S3Stub()
    be._DOCS.clear()
    be._MATRIX.update(at=0, doc=None)
    be._MANIFEST.update(at=0, doc=None)
    assert be.factor("AAPL") is None and be.matrix() is None and be.screen(lambda r: True) == [] and not be.available()
    assert be.attach({"a": 1}, symbols=["AAPL"])["bank_enrichment"]["missing"] == ["AAPL"]


def test_a_polygon_common_type_outweighs_symbol_and_name_heuristics_unless_the_name_names_the_instrument():
    """v1.0.7 (ops 6694/6695): GWW / NWSA / FLWS (warrant regex), ARM and every 'American Depositary Shares' ADR
    ('depositary share'), Preferred Bank (' preferred') and AST SpaceMobile / Extra Space Storage (' spac') were
    is_common False and missing from every common-only screen and rank."""
    lf, _ = boot()
    cases = {  # symbol: (name, industry, polygon type, expected is_common)
        "GWW": ("W.W. Grainger, Inc.", "Industrial - Distribution", "CS", True),
        "NWSA": ("News Corporation", "Publishing", "CS", True),
        "FLWS": ("1-800-FLOWERS.COM, Inc.", "Specialty Retail", "CS", True),
        "ARM": ("Arm Holdings plc American Depositary Shares", "Semiconductors", "ADRC", True),
        "PFBC": ("Preferred Bank", "Banks - Regional", "CS", True),
        "ASTS": ("AST SpaceMobile, Inc.", "Telecommunications Services", "CS", True),
        "EXR": ("Extra Space Storage Inc.", "REIT - Industrial", "CS", True),
        "TMUSL": ("T-Mobile US, Inc. 6.25 % Notes -01.09.69", "Telecommunications Services", "CS", False),
        "FCNCN": ("First Citizens BancShares, Inc. Depositary Shares, each representing a 1/40th interest in a share of 5.625% Preferred",
                  "Banks - Regional", "CS", False),
        "ACMEW": ("Acme Corp Warrants", "Industrials", None, False),          # untyped: the heuristics stand
        "SPACX": ("Example SPAC Acquisition Corp", "Shell Companies", "CS", False),
    }
    types = {k: v[2] for k, v in cases.items() if v[2]}
    for sym, (name, industry, _, expected) in cases.items():
        ident = {"symbol": sym, "name": name, "is_etf": False, "is_fund": False, "is_otc": False, "is_preferred": lf.is_preferred(sym, name),
                 "is_warrant_unit": lf.is_warrant_unit(sym, name), "is_shell": lf.is_shell(name, industry)}
        got = lf.apply_security_type(ident, types)
        assert got["is_common"] is expected, (sym, got)
    assert lf.is_shell("AST SpaceMobile, Inc.", "Telecommunications Services") is False and lf.is_shell("Some SPAC Holdings", "") is True


def test_a_thin_grouped_file_is_not_a_session():
    """v1.0.8 (ops 6764): the tape folded grouped/2026-11-07.json.gz (a Saturday) with 271 symbols; the returns pass took it
    as session 0 and every other symbol lost close / returns / dollar_vol_20d (leaders refused on 2026-11-08)."""
    lf, s3 = boot()
    today = date(2026, 10, 26)
    stocks, sessions = seed(lf, s3, today)
    sat = sessions[-1] + timedelta(days=1)                       # 2026-10-24 is a Saturday
    assert sat.weekday() == 5
    s3.store[lf.GROUPED_ROOT + "%d/%s.json.gz" % (sat.year, sat.isoformat())] = jgz({"resultsCount": 1, "results": [
        {"T": "STRAGGLER", "o": 1, "h": 1, "l": 1, "c": 1, "v": 10, "vw": 1, "t": ms(sat), "n": 1}]})
    assert lf.thin_floor([11000, 10900, 271, 11050, 10980]) == 10980 * 0.25 and lf.thin_floor([]) is None and lf.thin_floor([6, 6, 6, 6, 1]) == 1.5
    out = lf.lambda_handler({}, None)
    assert out["ok"], out
    man = json.loads(s3.store[lf.MANIFEST_KEY])
    assert man["as_of"]["polygon-tape"] == sessions[-1].isoformat(), man["as_of"]                  # the Friday, not the Saturday file
    assert man["coverage"]["returns"] == 6, man["coverage"]                                          # every seeded symbol, the straggler alone is out
    r = json.loads(gzip.decompress(s3.store[lf.ROOT + "symbols/AAPL.json.gz"]))["returns"]
    assert r["as_of"] == sessions[-1].isoformat() and r["ret_1d"] is not None and r["dollar_vol_20d"] > 0, r
    assert out["returns"]["thin_skipped"] == [{"day": sat.isoformat(), "rows": 1}] and out["returns"]["sessions"] == 30, out["returns"]


def test_a_recorded_split_is_not_a_fall():
    """v1.0.11: a session is filed once, so the sessions before a split stay on the old share count (SNDK's 21-day return
    read -88.6% after 8 for 1 on 2026-11-20). A split already inside the files is not applied twice."""
    lf, s3 = boot()
    stocks, sessions = seed(lf, s3, date(2026, 10, 26))
    cut = sessions[-10]
    key = lambda d: lf.GROUPED_ROOT + "%d/%s.json.gz" % (d.year, d.isoformat())
    before, _ = lf.returns_from_tape(None, 9e18)
    s3.store["data/warm/katlin/splits.json"] = json.dumps({"since": "2026-08-29", "banked_at": "2026-10-26", "splits": [
        {"ticker": t, "execution_date": cut.isoformat(), "split_from": 1.0, "split_to": 4.0} for t in ("AAPL", "MSFT")]}).encode()
    for d in sessions:
        doc = json.loads(gzip.decompress(s3.store[key(d)]))
        for r in doc["results"]:
            if r["T"] == "AAPL" and d < cut:
                for k in ("o", "h", "l", "c", "vw"):
                    r[k] *= 4
                r["v"] /= 4
        s3.store[key(d)] = jgz(doc)
    after, info = lf.returns_from_tape(None, 9e18)
    assert info["splits_adjusted"] == ["AAPL"], info
    for k, v in before["AAPL"].items():
        assert after["AAPL"][k] == v or abs(after["AAPL"][k] - v) <= 1e-3 * max(1, abs(v)), (k, v, after["AAPL"][k])
    assert after["MSFT"] == before["MSFT"]


def test_the_same_words_with_a_new_stamp_are_not_a_new_document():
    import lambda_function as lf
    d = {"symbol": "A", "price": 1.0, "ranks": {"pct_x": 5}, "as_of": {"fmp-bank": "2026-12-25"}, "version": "1"}
    assert lf.content_hash(d) == lf.content_hash(dict(d, as_of={"fmp-bank": "2026-12-26"}, version="2"))
    assert lf.content_hash(d) != lf.content_hash(dict(d, ranks={"pct_x": 6}))


def test_a_second_issue_of_an_issuer_is_not_its_common_stock():
    """v1.0.9 (ops 6852 / 6859): names, types and dollar volumes as the live book and Polygon's reference list carry
    them on 2026-11-20. Polygon types every one of these "CS"."""
    import other_issues as oi
    rows = {  # symbol: (book name, exchange, polygon type, $ volume 20d, is_adr, polygon name) -> expected (flag, evidence) or None
        "ATLCL": ("Atlanticus Holdings Corporation 6.125% Senior Notes due 2026", "NASDAQ", "CS", 327726, False, None, ("is_debt_or_structured", "book name")),
        "EMP": ("Entergy Mississippi, Inc. 1M BD 66", "NYSE", "CS", 329076, False, None, ("is_debt_or_structured", "book name")),
        "JSM": ("Navient Corporation SR NT 6% 121543", "NASDAQ", "CS", 484819, False, None, ("is_debt_or_structured", "book name")),
        "BPYPM": ("Brookfield Property Preferred L.P.", "NASDAQ", "CS", 281164, False, None, ("is_preferred", "book name")),
        "AGNCL": ("AGNC Investment Corp.", "NASDAQ", "CS", 429718, False,
                  "AGNC Investment Corp. Depositary Shares Each Representing a 1/1,000th Interest in a Share of 6.125% Series F Fixed-to-Floating Rate Cumulative Redeemable Preferred Stock", ("is_preferred", "reference name")),
        "BHFAL": ("Brighthouse Financial, Inc.", "NASDAQ", "CS", 546817, False, "Brighthouse Financial, Inc. 6.25% Junior Subordinated Debentures due 2058", ("is_debt_or_structured", "reference name")),
        "WAFDP": ("WaFd, Inc.", "NASDAQ", "CS", 786179, False, "WaFd, Inc. Depositary Shares", ("is_preferred", "reference name")),
        "FRMEP": ("First Merchants Corporation", "NASDAQ", "CS", None, False, "First Merchants Corporation Depository Shares", ("is_preferred", "reference name")),
        "HWCPZ": ("Hancock Whitney Corporation - 6", "NASDAQ", "CS", 232389, False, "Hancock Whitney Corporation 6.25% Subordinated Notes due 2060", ("is_debt_or_structured", "reference name")),
        "AUROW": ("Aurora Innovation, Inc.", "NASDAQ", None, None, False, None, ("is_warrant_unit", "structure")),
        # the companies themselves, share classes and ADRs stay common stock
        "AUR": ("Aurora Innovation, Inc.", "NASDAQ", "CS", 150e6, False, "Aurora Innovation, Inc. Class A Common Stock", None),
        "AGNC": ("AGNC Investment Corp.", "NASDAQ", "CS", 300e6, False, "AGNC Investment Corp. Common Stock", None),
        "WAFD": ("WaFd, Inc.", "NASDAQ", "CS", 40e6, False, "WaFd, Inc. Common Stock", None),
        "GOOG": ("Alphabet Inc.", "NASDAQ", "CS", 4e9, False, "Alphabet Inc. Class C Capital Stock", None),
        "GOOGL": ("Alphabet Inc.", "NASDAQ", "CS", 5e9, False, "Alphabet Inc. Class A Common Stock", None),
        "FOX": ("Fox Corporation", "NASDAQ", "CS", 60e6, False, "Fox Corporation Class B Common Stock", None),
        "FOXA": ("Fox Corporation", "NASDAQ", "CS", 180e6, False, "Fox Corporation Class A Common Stock", None),
        "PFBC": ("Preferred Bank", "NASDAQ", "CS", 12e6, False, "Preferred Bank Common Stock", None),
        "BBD": ("Banco Bradesco S.A.", "NYSE", "ADRC", 169817940, True, "Banco Bradesco S.A. American Depositary Shares (Each representing one Preferred Share)", None),
        "ARM": ("Arm Holdings plc American Depositary Shares", "NASDAQ", "ADRC", 900e6, True, "Arm Holdings plc American Depositary Shares", None),
        "XPREF": ("Example Holdings Preferred Shares ADR", "NYSE", "ADRC", 1e6, True, None, None),          # an ADR is never moved, whatever its name
    }
    uni = {s: {"symbol": s, "name": v[0], "exchange": v[1], "security_type": v[2], "is_adr": v[4], "is_common": True, "is_preferred": False, "is_debt_or_structured": False, "is_warrant_unit": False} for s, v in rows.items()}
    dv = {s: v[3] for s, v in rows.items()}
    ref = {s: v[5] for s, v in rows.items() if v[5]}
    hits = oi.find(list(uni.values()), dv, ref)
    for s, v in rows.items():
        want = v[6]
        got = (hits[s]["flag"], hits[s]["evidence"]) if s in hits else None
        assert got == want, (s, got, want)
    assert hits["AUROW"]["base"] == "AUR" and "fifth letter W" in hits["AUROW"]["why"] and hits["AGNCL"]["why"] == "a preferred share by the reference list's name for it"
    # without the reference names the shortened book names say nothing; AGNCL falls to structure (letter L: a note) - the names are the better evidence
    bare = oi.find(list(uni.values()), dv, None)
    assert bare["AGNCL"]["evidence"] == "structure" and bare["AGNCL"]["flag"] == "is_debt_or_structured" and "HWCPZ" not in bare and bare["ATLCL"]["evidence"] == "book name"
    # without dollar volumes the structure test does not run: no row is moved on its ticker alone
    blind = oi.find(list(uni.values()), None, ref)
    assert "AUROW" not in blind and blind["AGNCL"]["evidence"] == "reference name"
    # a share class that out-trades its sibling stays whatever its fifth letter
    assert "GOOGL" not in hits and "FOXA" not in hits
    # apply(): the flag is set, is_common cleared, nothing else touched
    moved = oi.apply(uni, dv, ref)
    assert set(moved) == set(hits)
    assert uni["AGNCL"]["is_common"] is False and uni["AGNCL"]["is_preferred"] is True and uni["BHFAL"]["is_debt_or_structured"] is True and uni["AUROW"]["is_warrant_unit"] is True
    assert all(uni[s]["is_common"] is True and not uni[s]["is_preferred"] and not uni[s]["is_debt_or_structured"] for s, v in rows.items() if v[6] is None)
    assert oi.find(list(uni.values()), dv, ref) == {}                                  # a second pass finds nothing left
    lf, _ = boot()
    assert lf.VERSION == "1.0.12" and callable(lf.load_polygon_names) and lf.other_issues is not None



def test_finra_newer_than_polygon_wins_the_short_read():
    """v1.0.10: Polygon's short-interest bank stopped at an older settlement; FINRA's newer one is read instead."""
    lf, s3 = boot()
    seed(lf, s3, date(2026, 10, 26))
    doc = json.loads(s3.store["data/short-interest-tickers.json"])
    for row in doc["by_ticker"].values():
        row["settlement_date"] = "2026-10-31"
    doc["settlement_date"] = "2026-10-31"
    s3.store["data/short-interest-tickers.json"] = json.dumps(doc).encode()
    assert lf.lambda_handler({}, None)["ok"]
    d = json.loads(gzip.decompress(s3.store[lf.ROOT + "symbols/AAPL.json.gz"]))["derived"]
    assert d["short_source"] == "finra" and d["si_shares"] == 11000000 and d["si_prev_shares"] == 10000000 and abs(d["si_change_pct"] - 10.0) < 1e-9, d
    assert d["si_settlement_date"] == "2026-10-31" and d["si_settle_ymd"] == 20261031 and abs(d["short_pct_float"] - 1.1) < 1e-9, d


if __name__ == "__main__":
    n = 0
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
            n += 1
            print("ok", name)
    print("%d tests passed" % n)
