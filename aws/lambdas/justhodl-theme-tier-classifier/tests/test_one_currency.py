"""Market value to sales in one currency, and tickers that now belong to a fund.  No network, no AWS, no key."""
import importlib.util
import json
import os
import sys
import types

HERE = os.path.dirname(os.path.abspath(__file__))


def boot():
    import boto3
    store = {}

    class S3:
        def get_object(self, Bucket, Key):
            body = json.dumps({"themes": [{"etf": "T", "name": "Theme", "category": "c", "phase": "EXTENDED", "phase_score": 80,
                                           "top_holdings": ["HMC", "TSM", "UPS", "NOPS", "ANSS"]}]}).encode()
            return {"Body": types.SimpleNamespace(read=lambda: body)}

        def put_object(self, **k):
            store[k["Key"]] = json.loads(k["Body"])
    real, saved = boto3.client, {k: sys.modules.get(k) for k in ("managed_secret", "fmp_bankfirst")}
    boto3.client = lambda *a, **k: S3()
    sys.modules["managed_secret"] = types.SimpleNamespace(managed_secret=lambda *a, **k: "test-key-not-real")
    sys.modules["fmp_bankfirst"] = types.SimpleNamespace(install=lambda: None)
    try:
        spec = importlib.util.spec_from_file_location("theme_tier_lf", os.path.join(HERE, "..", "source", "lambda_function.py"))
        lf = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(lf)
    finally:
        boto3.client = real
        for k, v in saved.items():
            sys.modules.pop(k, None)
            if v is not None:
                sys.modules[k] = v
    return lf, store


def test_the_two_measures_must_agree():
    lf, _ = boot()
    f = lf.one_currency_sales
    mcr, sales, note = f(45e9, 21.7e12, 0.324, "JP")                   # yen sales under a dollar market value
    assert mcr == 0.324 and sales is None and note
    assert f(300e9, 280e9, 1.0, "DE")[0] == 1.0                        # euro: 7% off is a currency, not a price move
    assert f(300e9, 100e9, 2.97, "IE") == (3.0, 100e9, None)           # files in dollars
    assert f(100e9, 90e9, 0.98, "US") == (1.111, 90e9, None)           # a US company's price moved
    assert f(12.9e6, 42.5e6, 0.005, "US")[1] is None                   # figures that belong to two companies
    assert f(45e9, 21.7e12, None, "JP")[:2] == (None, None)            # nothing to check it against
    assert f(None, 1.0, 1.0, "US")[0] is None


def test_the_document():
    lf, store = boot()
    prof = {"HMC": ("JP", 45e9, 30.0), "TSM": ("TW", 1.5e12, 300.0), "UPS": ("US", 90e9, 100.0), "NOPS": ("US", 9e9, 90.0), "ANSS": ("US", 1.3e7, 8.86)}
    sales_ps = {"HMC": 30.0 * 480, "TSM": 300.0 * 2.9, "UPS": 95.0, "NOPS": 45.0, "ANSS": 29.0}
    ps = {"HMC": 0.324, "TSM": 11.2, "UPS": 0.98, "NOPS": 2.0, "ANSS": 0.005}

    def fmp_get(path, params=None, retries=3):
        t = params["symbol"]
        if path == "/profile":
            c, m, p = prof[t]
            return [{"companyName": t, "country": c, "marketCap": m, "price": p, "isEtf": t == "ANSS", "isFund": False}]
        if path == "/ratios-ttm":
            return [{"revenuePerShareTTM": sales_ps[t], "priceToSalesRatioTTM": ps[t], "priceToEarningsRatioTTM": 20.0}]
        return [{"freeCashFlowYieldTTM": 0.03}]
    lf.fmp_get = fmp_get
    lf.lambda_handler()
    doc = store["data/theme-tiers.json"]
    rows = doc["themes"]["T"]["tickers"]
    assert set(rows) == {"HMC", "TSM", "UPS", "NOPS"} and "fund" in doc["excluded_tickers"]["ANSS"]
    assert rows["HMC"]["fundamentals"]["mcap_to_rev"] == 0.324 and rows["HMC"]["fundamentals"]["revenue_ttm"] is None
    assert rows["TSM"]["fundamentals"]["mcap_to_rev"] == 11.2 and rows["TSM"]["asymmetry_components"]["mcap_to_rev_score"] == 28.2   # was a full 100
    assert rows["UPS"]["fundamentals"]["mcap_to_rev"] == 1.053 and rows["UPS"]["fundamentals"]["sales_note"] is None
