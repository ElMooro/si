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


BENCH = {"as_of": "2026-01-05", "benchmarks": {"US": {"cols": [{"key": "industry"}, {"key": "firms"}, {"key": "beta"}, {"key": "cost_of_capital"}],
         "rows": [["Software (System & Application)", 309, 1.28, 0.0934], ["Utility (General)", 14, 0.41, 0.0512], ["Broken", 3, 1.0, 0.004], ["Total Market", 5994, 0.9121, 0.0696]]}}}
COMPANIES = {"map": {"MSFT": "Software (System & Application)", "DUK": "Utility (General)", "BRK-A": "Utility (General)", "BRKN": "Broken"}}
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
    assert d["industry_table_as_of"] == "2026-01-05" and d["companies_he_places"] == 4 and d["fixed_until_v1_1"] == 0.09 and "industry in Damodaran's table" in d["rule"]
    assert G.discounting_summary([])["median"] is None
    assert G.VERSION == "1.1.0"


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
    assert asked == [G._ind.BENCH_KEY, G._ind.MAP_KEY] and ind.ok and ind.companies == 4 and ind.industry_of("MSFT") == "Software (System & Application)"
    held[G._ind.MAP_KEY] = json.dumps(COMPANIES).encode()                 # not gzipped: read all the same
    assert G._ind.Industries.load(types.SimpleNamespace(get_object=get_object), "b").companies == 4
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


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for t in tests:
        t()
        print("ok %s" % t.__name__)
    print("%d tests passed" % len(tests))
