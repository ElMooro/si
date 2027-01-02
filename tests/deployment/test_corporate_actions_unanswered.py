"""justhodl-corporate-actions: a provider that does not answer is not a ticker without events.

Found 2026-12-02 while covering Massive's smaller pieces: the splits and dividends fetches return [] both for "no events"
and for "the provider refused", and the per-ticker pass then wrote that empty history over the artifact on file (factor
1.0 everywhere).  The day Massive closes the account that is 200 tickers a day.  The artifact on file now stays.
"""
import importlib.util
import os
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
SRC = os.path.join(ROOT, "aws", "lambdas", "justhodl-corporate-actions", "source", "lambda_function.py")


def load():
    shared = os.path.join(ROOT, "aws", "shared")
    if shared not in sys.path:
        sys.path.insert(0, shared)
    spec = importlib.util.spec_from_file_location("corporate_actions_under_test", SRC)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    try:                                   # the engine installs the doors on import; this test asks nothing through them
        import polygon_bankfirst
        polygon_bankfirst.uninstall()
    except Exception:                      # noqa: BLE001
        pass
    mod.PACE_S = 0
    return mod


class Bucket:
    def __init__(self):
        self.puts = []

    def put_object(self, **kw):
        self.puts.append(kw["Key"])
        return {}


def run(mod, answers, prior):
    asked = []

    def http(url, timeout=25):
        asked.append(url.split("?")[0].rsplit("/", 1)[1] if "polygon" in url else "yahoo")
        mod._LAST_HTTP_CODE = None
        for name, value in answers.items():
            if name in url:
                if value is None:
                    mod._LAST_HTTP_CODE = 403
                return value
        return None
    mod._http_get_json = http
    mod.load_prior_artifact = lambda s3, bucket, ticker: prior
    mod.fetch_yahoo_events = lambda ticker: None
    mod.resolve_dividend_factors = lambda events, prior_cached, ticker, api_key, now_iso=None: events
    s3 = Bucket()
    payload, res = mod.process_ticker(s3, "bucket", "KO", "key")
    return payload, res, s3.puts, asked


PRIOR = {"ticker": "KO", "n_events": 2, "events": [{"date": "2012-08-13", "type": "split"}], "factors": [["2012-08-10", 0.5]]}
SPLITS = {"results": [{"execution_date": "2012-08-13", "split_from": 1, "split_to": 2}]}
DIVS = {"results": [{"ex_dividend_date": "2026-06-12", "cash_amount": 0.53, "dividend_type": "CD", "currency": "USD", "pay_date": "2026-07-01"}]}


def test_a_refusal_leaves_the_artifact_on_file():
    mod = load()
    for answers in ({"splits": None, "dividends": None}, {"splits": SPLITS, "dividends": None}, {"splits": None, "dividends": DIVS}):
        payload, res, puts, asked = run(mod, answers, PRIOR)
        assert payload is None and res["ok"] is False and puts == [], "nothing is written over the history on file: %r" % (answers,)
        assert res["unanswered"] == [k for k, v in answers.items() if v is None]
        assert asked == ["splits", "dividends"], "the pass stops before the closes and the cross-check are asked for"
    payload, res, puts, asked = run(mod, {"splits": None, "dividends": None}, {})
    assert payload is None and puts == [], "no history on file and none answered: an empty one is not invented either"


def test_an_answer_is_written_as_before_and_no_events_is_still_an_answer():
    mod = load()
    payload, res, puts, _ = run(mod, {"splits": SPLITS, "dividends": DIVS}, PRIOR)
    assert res.get("ok") and payload["n_events"] == 2 and len(puts) == 1 and puts[0].endswith("KO.json")
    payload, res, puts, _ = run(mod, {"splits": {"results": []}, "dividends": {"results": []}}, PRIOR)
    assert res.get("ok") and payload["n_events"] == 0 and len(puts) == 1, "a provider that answers 'none' is believed"
    payload, res, puts, _ = run(mod, {"splits": None, "dividends": None}, PRIOR)
    assert payload is None and puts == []
    payload, res, puts, _ = run(mod, {"splits": SPLITS, "dividends": DIVS}, PRIOR)
    assert res.get("ok") and len(puts) == 1, "one unanswered ticker does not mark the next one"


def test_the_source_says_why():
    src = open(SRC, encoding="utf-8").read()
    assert "the artifact on file stays" in src and "del _UNANSWERED[:]" in src and src.count("_UNANSWERED.append(") == 2


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for fn in tests:
        fn()
    print("%d tests passed" % len(tests))
