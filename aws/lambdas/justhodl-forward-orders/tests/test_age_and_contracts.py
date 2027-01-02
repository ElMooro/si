"""Order books that are too old are shown and not scored; an unknown contract count is left out.  No network, no AWS, no key."""
import importlib.util
import json
import os
import sys
import types
from datetime import datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))


def ago(n):
    return (datetime.now(timezone.utc).date() - timedelta(days=n)).isoformat()


def load(engine, extra=None):
    import boto3
    store = {}
    s3 = types.SimpleNamespace(put_object=lambda **k: store.__setitem__(k["Key"], json.loads(k["Body"])))
    fakes = {"managed_secret": types.SimpleNamespace(managed_secret=lambda *a, **k: "test-key-not-real"),
             "fmp_bankfirst": types.SimpleNamespace(install=lambda: None),
             "_sentry_lite": types.SimpleNamespace(track_errors=lambda f: f),
             "system_events": types.SimpleNamespace(publish_many=lambda e: None)}
    real, saved = boto3.client, {k: sys.modules.get(k) for k in fakes}
    boto3.client = lambda *a, **k: s3
    sys.modules.update(fakes)
    try:
        path = os.path.join(HERE, "..", "..", engine, "source", "lambda_function.py")
        spec = importlib.util.spec_from_file_location(engine.replace("-", "_") + "_lf", path)
        lf = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(lf)
    finally:
        boto3.client = real
        for k, v in saved.items():
            sys.modules.pop(k, None)
            if v is not None:
                sys.modules[k] = v
    return lf, store


def facts(first):
    rpo = [{"end": ago(first + 91 * i), "val": v} for i, v in enumerate((60e9, 55e9, 52e9, 50e9, 40e9))]
    rev = [{"end": ago(100 + 365 * i), "val": v, "fp": "FY", "form": "10-K", "fy": 2026 - i} for i, v in enumerate((50e9, 45e9))]
    return {"facts": {"us-gaap": {"RevenueRemainingPerformanceObligation": {"units": {"USD": rpo}}, "Revenues": {"units": {"USD": rev}}}}}


def boot(news):
    lf, store = load("justhodl-forward-orders")
    asked = []

    def get(url, headers=None, timeout=15):
        if "newsapi" in url:
            asked.append(url)
            return news
        if "company_tickers" in url:
            return {"0": {"ticker": "NEWB", "cik_str": 1}, "1": {"ticker": "OLDB", "cik_str": 2}}
        if "companyfacts" in url:
            return facts(60 if url.endswith("CIK0000000001.json") else 900)
        if "company-screener" in url:
            return [{"symbol": s, "companyName": s, "marketCap": 100e9, "sector": "Industrials", "industry": "x"} for s in ("OLDB", "NEWB")]
        return {"_err": "unexpected"}
    lf._get_json = get
    lf.time.sleep = lambda s: None
    return lf, store, asked


def test_an_old_order_book_is_shown_and_not_scored():
    lf, store, asked = boot({"_err": "HTTP Error 426: Upgrade Required"})
    lf.handler({}, None)
    doc = store["data/forward-orders.json"]
    assert [r["ticker"] for r in doc["top_25_by_score"]] == ["NEWB"] and [r["ticker"] for r in doc["all_results"]] == ["NEWB", "OLDB"]
    old = doc["all_results"][1]
    assert old["composite"] is None and set(old["subscores"].values()) == {None} and ago(900) in old["not_scored_reason"]
    assert old["data"]["rpo_latest_usd"] == 60e9 and old["data"]["rpo_as_of"] == ago(900) and old["data"]["rpo_growth_yoy_pct"] is None
    assert (doc["n_with_rpo"], doc["n_scored"], doc["n_not_scored"]) == (2, 1, 1) and len(asked) == 1
    assert lf.order_book_age_days([{"end": ago(200)}]) == 200 == lf.RPO_MAX_AGE_DAYS and lf.order_book_age_days([]) is None


def test_a_refused_contract_search_is_left_out_and_a_real_zero_counts():
    lf, store, _ = boot({"_err": "HTTP Error 426 test-key-not-real"})
    lf.handler({}, None)
    doc = store["data/forward-orders.json"]
    r = doc["top_25_by_score"][0]
    s = r["subscores"]
    assert s["contracts"] is None and r["contracts"]["n"] is None and "test-key" not in r["contracts"]["err"] and "426" in r["contracts"]["err"]
    want = (s["rpo_yield"] * .30 + s["rpo_growth"] * .25 + s["rpo_acceleration"] * .15 + s["book_to_bill"] * .10 + s["peer_percentile"] * .05) / .85
    assert abs(r["composite"] - want) < 0.11 and doc["contracts_left_out"]["n_companies"] == 1
    lf, store, _ = boot({"status": "ok", "articles": []})
    lf.handler({}, None)
    q = store["data/forward-orders.json"]["top_25_by_score"][0]
    assert q["subscores"]["contracts"] == 0 and q["contracts"]["n"] == 0 and q["composite"] < r["composite"]


def test_the_reader_that_adds_scores_takes_an_unscored_row_as_absent():
    fi, _ = load("justhodl-future-intelligence")
    doc = {"all_results": [{"ticker": "OLDB", "composite": None, "data": {"rpo_yield_pct": None}}, {"ticker": "NEWB", "composite": 70.0, "data": {}}]}
    assert fi.score_forward(doc, "OLDB") == (0, None) and fi.score_forward(doc, "NEWB")[0] == 70.0


def test_revenue_is_a_full_year_of_the_tag_still_in_use():
    lf, _ = load("justhodl-forward-orders")
    a, b = lf.REVENUE_TAGS[0], lf.REVENUE_TAGS[1]
    u = lambda s, e, v, **k: dict({"start": s, "end": e, "val": v, "form": "10-K", "fp": "FY", "fy": 2025, "filed": "2026-02-01"}, **k)
    doc = {"facts": {"us-gaap": {a: {"units": {"USD": [u("2024-01-01", "2024-12-31", 80.0)]}},
                                 b: {"units": {"USD": [u("2025-10-01", "2025-12-31", 24.0), u("2025-01-01", "2025-12-31", 88.0), u("2024-01-01", "2024-12-31", 80.0)]}}}}}
    got = lf.extract_revenue_series(doc)
    assert [(r["value"], r["start"], r["end"]) for r in got] == [(88.0, "2025-01-01", "2025-12-31"), (80.0, "2024-01-01", "2024-12-31")]
    assert lf.extract_revenue_series({}) == []
