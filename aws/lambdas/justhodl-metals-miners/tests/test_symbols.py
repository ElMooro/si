"""The miners listed are the ones that trade: Barrick is B, and the names taken over are gone."""
import json, pathlib, sys, types

ROOT = pathlib.Path(__file__).resolve().parents[4]
SRC = pathlib.Path(__file__).resolve().parents[1] / "source" / "lambda_function.py"
sys.path[:0] = [str(ROOT / "aws/shared")]


def load(calendar=None):
    """The engine with no AWS and no network."""
    names = ("boto3", "managed_secret", "polygon_bankfirst", "fmp_bankfirst", "signals_emit")
    kept = {n: sys.modules.get(n) for n in names}
    body = json.dumps(calendar or {}).encode()
    client = types.SimpleNamespace(get_object=lambda **k: {"Body": types.SimpleNamespace(read=lambda: body)},
                                   put_object=lambda **k: None)
    boto3 = types.ModuleType("boto3")
    boto3.client = lambda *a, **k: client
    boto3.resource = lambda *a, **k: types.SimpleNamespace(Table=lambda n: None)
    ms = types.ModuleType("managed_secret")
    ms.managed_secret = lambda *a, **k: "test"
    shim = types.ModuleType("shim")
    shim.install = lambda: None
    shim.log_signal = lambda *a, **k: True
    sys.modules.update(boto3=boto3, managed_secret=ms, polygon_bankfirst=shim, fmp_bankfirst=shim, signals_emit=shim)
    try:
        ns = types.ModuleType("engine")
        ns.__file__ = str(SRC)
        exec(compile(SRC.read_text(encoding="utf-8"), str(SRC), "exec"), ns.__dict__)
        return ns
    finally:
        for n, m in kept.items():
            if m is None:
                sys.modules.pop(n, None)
            else:
                sys.modules[n] = m


def test_symbols():
    m = load()
    assert "B" in m.ALL_SYMBOLS and m.NAMES["B"] == "Barrick Mining"
    assert not {"GOLD", "SAND", "MAG", "GATO", "PLL", "NGD"} & (set(m.ALL_SYMBOLS) | set(m.NAMES))
    assert all(s in m.NAMES for s in m.ALL_SYMBOLS)
    gap = (ROOT / "aws/lambdas/justhodl-gap-metrics/source/lambda_function.py").read_text(encoding="utf-8")
    assert 'MINERS = ["NEM", "B",' in gap


def test_refused_names_are_asked_again_and_an_empty_answer_writes_nothing():
    import json
    m = load()
    m.RETRY_PAUSE = 0
    m.load_house_universe = lambda: {}
    m.fmp_profile = lambda s: (s, {"price": 10.0, "market_cap": 5e9, "beta": 1.0, "country": "US"})
    wrote, asked = [], {}
    m.s3 = types.SimpleNamespace(put_object=lambda **k: wrote.append(json.loads(k["Body"])))
    row = {"r1m": 1.0, "r3m": 5.0, "r6m": 9.0, "r1y": 20.0}

    def second_time(s):
        asked[s] = asked.get(s, 0) + 1
        return s, (row if asked[s] > 1 else None)
    m.fmp_price_change = second_time
    m.lambda_handler({}, None)
    assert wrote[0]["universe_count"] == len(m.ALL_SYMBOLS)
    m.fmp_price_change = lambda s: (s, None)
    out = json.loads(m.lambda_handler({}, None)["body"])
    assert out["ok"] is False and len(wrote) == 1
