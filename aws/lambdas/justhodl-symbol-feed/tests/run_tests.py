"""The price list is read twenty symbols a call and no dead ticker can hold the queue."""
import importlib.util
import json
import sys
import types
from pathlib import Path

boto = types.ModuleType("boto3")
boto.client = lambda *a, **k: None
sys.modules.setdefault("boto3", boto)
spec = importlib.util.spec_from_file_location("symbol_feed", Path(__file__).resolve().parents[1] / "source/lambda_function.py")
sf = importlib.util.module_from_spec(spec)
spec.loader.exec_module(sf)


class Body:
    def __init__(self, d): self.d = d
    def read(self): return json.dumps(self.d).encode()


def run(store, answers, refuse=False):
    docs = {"data/symbol-feed.json": {"prices": store},
            "data/tv-watchlists.json": {"lists": [{"symbols": ["NYSE:MMM", "NYSE:DEAD", "NASDAQ:AAPL", "OANDA:EURUSD"]}]}}
    out = {}

    class S3:
        def get_object(self, Bucket, Key):
            if Key not in docs: raise KeyError(Key)
            return {"Body": Body(docs[Key])}
        def put_object(self, **k): out.update(json.loads(k["Body"]))
    sf.S3 = S3()
    sf.time.sleep = lambda s: None
    calls = []

    def quotes(batch):
        calls.append(batch)
        if refuse: raise OSError("429")
        return {k: v for k, v in answers.items() if k in batch}
    sf.quotes = quotes
    sf.chart_price = lambda y: None
    sf.eodhd_price = lambda c: None
    sf.lambda_handler({}, None)
    return out, calls


def test_one_call_reads_the_list_and_keeps_the_market_day():
    out, calls = run({"NYSE:DEAD": {"value": 3, "ysym": "DEAD", "asof": "2026-07-31T11:30"}},
                     {"MMM": (150.0, "2026-12-21T21:00"), "AAPL": (240.0, "2026-12-21T21:00"), "EURUSD=X": (1.1, "2026-12-22T01:00")})
    p = out["prices"]
    assert len(calls) == 1 and p["MMM"]["value"] == 150.0 and p["AAPL"]["asof"] == "2026-12-21T21:00"
    assert p["NYSE:DEAD"]["asof"] == "2026-07-31T11:30" and p["NYSE:DEAD"]["tried"] > "2026-12"


def test_a_failed_symbol_goes_to_the_back():
    tg = {"a": 1, "b": 1, "c": 1}
    assert sf.order(tg, {"a": {"asof": "2026-07-31", "tried": "2026-12-21"}, "b": {"asof": "2026-08-01"}}) == ["c", "b", "a"]


def test_refused_batches_stop_early_and_lose_nothing():
    out, calls = run({"NYSE:MMM": {"value": 100, "ysym": "MMM", "asof": "2026-12-01T00:00"}}, {}, refuse=True)
    assert out["prices"]["NYSE:MMM"]["value"] == 100 and len(calls) <= 4


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests: t()
    print("%d tests passed" % len(tests))
