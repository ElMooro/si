"""justhodl-gf-value offline tests (v1.1.0: each company's cash flows discounted at its industry's cost of capital).
No network, no AWS: the module is loaded with a stand-in for boto3. The figures are made up.

Run: python3 aws/lambdas/justhodl-gf-value/tests/run_tests.py
"""
import importlib.util
import os
import sys
import types

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.join(HERE, "..", "source")


def boot():
    sys.path.insert(0, SRC)
    had = sys.modules.get("boto3")
    sys.modules["boto3"] = types.SimpleNamespace(client=lambda *a, **k: types.SimpleNamespace())
    os.environ.setdefault("FMP_KEY", "x")
    spec = importlib.util.spec_from_file_location("gf_value_under_test", os.path.join(SRC, "lambda_function.py"))
    mod = importlib.util.module_from_spec(spec)
    try:
        spec.loader.exec_module(mod)
    finally:
        if had is None:
            sys.modules.pop("boto3", None)
        else:
            sys.modules["boto3"] = had
    return mod


BENCH = {"as_of": "2026-01-05", "benchmarks": {"US": {"cols": [{"key": "industry"}, {"key": "firms"}, {"key": "beta"}, {"key": "cost_of_capital"}, {"key": "cost_of_equity"}],
         "rows": [["Software (System & Application)", 309, 1.28, 0.0934, 0.0975], ["Utility (General)", 14, 0.41, 0.0512, 0.0502], ["Broken", 3, 1.0, 0.004, 0.9],
                  ["Financial Svcs. (Non-bank & Insurance)", 148, 0.97, 0.05, 0.0827], ["Diversified", 9, 0.88, 0.073, 0.0788], ["Total Market", 5994, 0.9121, 0.0696, 0.0802]]}}}
COMPANIES = {"map": {"MSFT": "Software (System & Application)", "DUK": "Utility (General)", "BRK-A": "Utility (General)", "BRKN": "Broken",
                     "V": "Financial Svcs. (Non-bank & Insurance)", "HLD-A": "Diversified", "CGLX": "Diversified", "FBRK": "Broken"},
             "financial": ["FBRK", "HLD-A", "V"]}
CASH = [{"freeCashFlow": 100.0}] * 6
BAL = [{"totalDebt": 300.0, "cashAndShortTermInvestments": 100.0}]
QUOTE = [{"sharesOutstanding": 10.0, "price": 50.0}]


def test_the_rate_is_the_industrys_then_the_markets_then_the_fixed_one():
    G = boot()
    assert G.discount_rate("MSFT") == (0.09, "fixed", None), "no table loaded: the flat rate, and it is said"
    G._INDUSTRIES["obj"] = G._ind.Industries(BENCH, COMPANIES)
    assert G.discount_rate("MSFT") == (0.0934, "industry", "Software (System & Application)")
    assert G.discount_rate("DUK") == (0.0512, "industry", "Utility (General)") and G.discount_rate("BRK-B") == (0.0512, "industry", "Utility (General)")
    assert G.discount_rate("HONA") == (0.0696, "market", None), "a company he does not list: the whole market's cost of capital"
    assert G.discount_rate("BRKN") == (0.0696, "market", "Broken"), "an industry figure that is not a cost of capital (0.4%) is not used"
    # a company his list places in the Financials sector: its industry's cost of equity (v1.2.0)
    assert G.discount_rate("V") == (0.0827, "industry equity", "Financial Svcs. (Non-bank & Insurance)"), "not the 5.00% an industry of lenders averages to"
    assert G.discount_rate("HLD-B") == (0.0788, "industry equity", "Diversified"), "the other share class of a financial holding company"
    assert G.discount_rate("CGLX") == (0.073, "industry", "Diversified"), "the same industry, not a financial company: its cost of capital"
    assert G.discount_rate("FBRK") == (0.0696, "market", "Broken"), "a financial company whose industry carries no usable figure: the whole market's"
    assert G._ind.Industries(BENCH, {"map": COMPANIES["map"]}).is_financial("V") is False, "a map from before the list of financial companies: every company at its cost of capital, as before"
    G._INDUSTRIES["obj"] = G._ind.Industries({"benchmarks": {"US": {"cols": [{"key": "industry"}, {"key": "cost_of_capital"}], "rows": [["Total Market", 0.9]]}}}, COMPANIES)
    assert G.discount_rate("MSFT") == (0.09, "fixed", None), "nothing usable in the table: the flat rate"


def test_the_dcf_is_discounted_at_the_rate_it_is_given():
    G = boot()
    flat = sum(1.0 / 1.09 ** y for y in range(1, 11)) * 100.0 + 100.0 * 15.0 / 1.09 ** 10
    assert abs(G.dcf_enterprise_value(100.0, 0.0, 0.09) - flat) < 1e-9
    grown = sum(100.0 * 1.05 ** y / 1.07 ** y for y in range(1, 11)) + 100.0 * 1.05 ** 10 * 15.0 / 1.07 ** 10
    assert abs(G.dcf_enterprise_value(100.0, 0.05, 0.07) - grown) < 1e-9
    v9, m9 = G.compute_dcf(None, CASH, BAL, QUOTE, None)
    assert m9["wacc"] == 0.09 and m9["discount_source"] == "fixed" and m9["industry"] is None, "called as before, it discounts as before"
    growth = m9["growth_used"] / 100.0
    assert v9 == round((G.dcf_enterprise_value(100.0, growth, 0.09) - 200.0) / 10.0, 2)
    v5, m5 = G.compute_dcf(None, CASH, BAL, QUOTE, None, 0.0512, "industry", "Utility (General)")
    assert m5 == dict(m9, wacc=0.0512, discount_source="industry", industry="Utility (General)") and v5 > v9, "a lower rate: a higher value, the same cash flows"
    assert v5 == round((G.dcf_enterprise_value(100.0, growth, 0.0512) - 200.0) / 10.0, 2)
    assert G.compute_dcf(None, [{"freeCashFlow": -5.0}], BAL, QUOTE, None, 0.07)[1] == "negative_fcf"


def test_the_run_says_which_rate_each_company_got():
    G = boot()
    G._INDUSTRIES["obj"] = G._ind.Industries(BENCH, COMPANIES)
    valid = [{"dcf_meta": {"wacc": 0.0934, "discount_source": "industry"}}, {"dcf_meta": {"wacc": 0.0512, "discount_source": "industry"}},
             {"dcf_meta": {"wacc": 0.0696, "discount_source": "market"}}, {"dcf_meta": None}, {}]
    d = G.discounting_summary(valid)
    assert d["n"] == 3 and d["counts"] == {"industry": 2, "market": 1} and (d["lowest"], d["median"], d["highest"]) == (0.0512, 0.0696, 0.0934)
    assert d["industry_table_as_of"] == "2026-01-05" and d["companies_he_places"] == 8 and d["fixed_until_v1_1"] == 0.09 and "industry in Damodaran's table" in d["rule"]
    assert d["financial_companies_he_lists"] == 3 and "Financials sector at its industry's cost of equity" in d["rule"]
    e = G.discounting_summary(valid + [{"dcf_meta": {"wacc": 0.0827, "discount_source": "industry equity"}}])
    assert e["counts"] == {"industry": 2, "market": 1, "industry equity": 1} and e["n"] == 4
    assert G.discounting_summary([])["median"] is None
    assert G.VERSION == "1.2.1"


def test_the_reader_takes_the_map_gzipped_from_the_key_the_bucket_does_not_serve():
    import gzip
    import io
    import json
    G = boot()
    assert G._ind.MAP_KEY == "damodaran/derived/company-industry-us.json.gz" and not G._ind.MAP_KEY.endswith((".json", ".html")) and not G._ind.MAP_KEY.startswith("data/")
    held = {G._ind.BENCH_KEY: json.dumps(BENCH).encode(), G._ind.MAP_KEY: gzip.compress(json.dumps(COMPANIES).encode())}
    asked = []

    def get_object(Bucket, Key):
        asked.append(Key)
        return {"Body": io.BytesIO(held[Key])}
    ind = G._ind.Industries.load(types.SimpleNamespace(get_object=get_object), "b")
    assert asked == [G._ind.BENCH_KEY, G._ind.MAP_KEY] and ind.ok and ind.companies == 8 and ind.industry_of("MSFT") == "Software (System & Application)" and ind.is_financial("V")
    held[G._ind.MAP_KEY] = json.dumps(COMPANIES).encode()                 # not gzipped: read all the same
    assert G._ind.Industries.load(types.SimpleNamespace(get_object=get_object), "b").companies == 8
    del held[G._ind.MAP_KEY]                                              # not there: the engine falls back, and says so
    gone = G._ind.Industries.load(types.SimpleNamespace(get_object=get_object), "b")
    assert not gone.ok and gone.industry_of("MSFT") is None and gone.rows


def test_a_run_asked_for_by_hand_sends_no_message_and_the_engines_own_run_does():
    G = boot()
    G.FMP_KEY = "x"
    puts, sent = [], []

    def no_object(**kw):
        raise KeyError(kw.get("Key"))
    G.s3 = types.SimpleNamespace(put_object=lambda **kw: puts.append(kw["Key"]), get_object=no_object)
    G.get_sp500 = lambda: ["T%d" % i for i in range(6)]
    G.analyze_ticker = lambda sym: {"ticker": sym, "price": 10.0, "gf_value": 40.0, "margin_of_safety_pct": 75.0, "rating": "DEEP_VALUE",
                                    "dcf_meta": {"wacc": 0.09, "discount_source": "fixed"}}
    G.telegram_alert = lambda text: sent.append(text) or True
    out = G.lambda_handler({"no_alert": True}, None)
    assert out["statusCode"] == 200 and puts == ["data/gf-value.json"] and sent == [], "a run made to prove a change messages no one"
    G.lambda_handler({}, None)
    assert len(sent) == 1 and "6 DEEP_VALUE picks" in sent[0]
    G.lambda_handler(None, None)
    assert len(sent) == 2, "the engine's own run of the day messages as it always did"


def test_a_bank_gets_no_cash_flow_value_and_one_method_is_not_a_verdict():
    G = boot()
    co = {"map": {"BNK": "Bank (Money Center)", "INS": "Insurance (Life)", "MKR": "Software (System & Application)", "V": "Financial Svcs. (Non-bank & Insurance)",
                  "SYF": "Financial Svcs. (Non-bank & Insurance)"}, "financial": ["BNK", "INS", "V", "SYF"]}
    G._INDUSTRIES["obj"] = G._ind.Industries(BENCH, co)
    income = [{"date": "%d-12-31" % (2025 - i), "operatingIncome": 150.0, "eps": 8.0} for i in range(5)]
    data = {"quote": QUOTE, "income": income, "cashflow": CASH, "metrics": [{"date": "%d-12-31" % (2025 - i), "enterpriseValue": 1500.0} for i in range(5)],
            "balance": [{"totalDebt": 300.0, "cashAndShortTermInvestments": 100.0, "totalStockholdersEquity": 900.0}], "price52": [{"price": 5.0}, {"price": 400.0}]}
    G.get_ticker_data = lambda s: data
    for t in ("BNK", "INS", "SYF"):
        r = G.analyze_ticker(t)
        assert r["dcf_fair_value"] is None and r["evebit_fair_value"] is None and r["graham_number"] > 0 and r["lenses_used"] == ["graham"], t
        assert r["margin_of_safety_pct"] is None and r["rating"] == "NO_VALUE" and "Graham" in r["not_rated_reason"] and r["gf_value"] == r["graham_number"]
    for t in ("MKR", "V"):
        r = G.analyze_ticker(t)
        assert r["n_lenses"] == 3 and r["margin_of_safety_pct"] is not None and r["not_rated_reason"] is None, t
    data = dict(data, income=[{"operatingIncome": -1.0, "eps": -1.0}])
    r = G.analyze_ticker("MKR")
    assert r["lenses_used"] == ["dcf"] and r["rating"] == "NO_VALUE" and r["not_rated_reason"] == "only one method gives a value"


def test_the_dearest_are_ordered_by_price_against_value_and_the_unrated_are_in_no_list():
    import json
    G = boot()
    G.FMP_KEY = "x"
    held = {}
    G.s3 = types.SimpleNamespace(put_object=lambda **kw: held.update(json.loads(kw["Body"])), get_object=lambda **kw: (_ for _ in ()).throw(KeyError("x")))
    rows = {"A": (-95.0, 3.0), "B": (-95.0, 9.0), "C": (-95.0, 5.0), "D": (60.0, 0.4), "E": (None, 0.1)}
    G.get_sp500 = lambda: list(rows)
    G.analyze_ticker = lambda t: {"ticker": t, "price": 10.0, "gf_value": 10.0, "margin_of_safety_pct": rows[t][0], "price_to_gf_value": rows[t][1], "rating": G.rating(rows[t][0]), "dcf_meta": None}
    G.lambda_handler({"no_alert": True}, None)
    assert [r["ticker"] for r in held["most_overvalued"]][:3] == ["B", "C", "A"]
    assert "E" not in [r["ticker"] for r in held["deepest_value"] + held["most_overvalued"]]
    assert [r["ticker"] for r in held["all_tickers"]] == ["D", "A", "C", "B", "E"] and held["n_not_rated"] == 1 and held["n_valid"] == 4 and held["n_deep_value"] == 1


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for t in tests:
        t()
        print("ok %s" % t.__name__)
    print("%d tests passed" % len(tests))
