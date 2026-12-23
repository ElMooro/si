"""Fund and stock closes are put on today's share count before any return is taken; old loadings are not reused."""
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


CAL = {"since": "2026-08-29", "banked_at": "2026-12-22",
       "splits": [{"ticker": "MTUM", "execution_date": "2026-11-05", "split_from": 1.0, "split_to": 4.0}]}


def bars(n=300, split=None, start=1764565200000):
    """n daily bars that rise slowly; before `split` (an index) the old share count, four times the price."""
    day = 86400000
    return [{"t": start + i * day, "c": (100 + i / 10) * (4 if split and i < split else 1),
             "v": 1000 / (4 if split and i < split else 1)} for i in range(n)]


def reply(m, rows):
    class R:
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def read(self): return json.dumps({"results": rows}).encode()
    m.urllib = types.SimpleNamespace(request=types.SimpleNamespace(Request=lambda u, headers=None: u, urlopen=lambda *a, **k: R()),
                                     error=types.SimpleNamespace(HTTPError=OSError))


def test_no_seventy_five_percent_day():
    m = load(CAL)
    reply(m, bars(split=250))
    got = m.poly_daily_closes("MTUM")
    rets = [r for _, r in m.returns_from_closes(got)]
    assert len(got) == 300 and max(abs(r) for r in rets) < 0.01 and len(m.SPLITS["found"]) == 1


def test_loadings_from_before_the_repair_are_dropped():
    m, saved = load(CAL), {}
    book = [{"symbol": "AAA", "weight": 1.0, "sector": "Tech", "name": "A"}]
    m.load_equity_book = lambda: (book, "2026-12-23")
    m.get_json = lambda k: {"loadings": {"AAA": {"betas": {f: 9 for f in m.FACTOR_NAMES}, "alpha": 0, "resid_var": 1, "n_obs": 200,
                                                  "asof": m.datetime.now(m.timezone.utc).date().isoformat(), "observed_through": "x"}}} if k == m.CACHE_KEY else None
    m.put_json = lambda k, o: saved.__setitem__(k, o)
    import random
    rnd = random.Random(1)
    def series(t, retries=1):
        p, out = 100.0, {}
        for i in range(200):
            p *= 1 + rnd.gauss(0, .01)
            out["d%03d" % i] = p
        return out
    m.poly_daily_closes = series
    m.time = types.SimpleNamespace(time=lambda: 0, sleep=lambda s: None)
    try:
        m.lambda_handler({}, None)
    except Exception:
        pass                                   # only the cache written before the report is looked at here
    e = saved[m.CACHE_KEY]["loadings"]["AAA"]
    assert e["price_basis"] == m.PRICE_BASIS and abs(e["betas"]["MKT"]) < 5
