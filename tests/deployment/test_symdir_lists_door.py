"""The symbol directory's entry module (aws/lambdas/justhodl-symdir/source/lists_door.py).

At every build the directory reads five of Massive's lists (stocks, otc, indices, crypto, fx).  Its own file is held by
other lanes' ledgers, so it gets the stand-in through its entry point, with two settings of its own: the OTC list
(which the fleet's stand-in does not answer) and no age limit on a list of names.  These tests run the directory's OWN
HTTP helper and its own paging loop against the stand-in, so a list that could not be read the way the engine reads it
would fail here and not on the day Massive ends.
"""
import ast
import gzip
import importlib.util
import io
import json
import os
import sys
import time
import types
import urllib.error
import urllib.request
from datetime import timedelta

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "aws", "shared"))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import massive_standin as ms          # noqa: E402
import options_bank_read as obr       # noqa: E402

ENGINE = os.path.join(ROOT, "aws", "lambdas", "justhodl-symdir")
DOOR = os.path.join(ENGINE, "source", "lists_door.py")
NOW = __import__("datetime").datetime(2026, 12, 7, 5, 40, tzinfo=__import__("datetime").timezone.utc)      # the hour of the directory's daily build
MARKETS = ("stocks", "otc", "indices", "crypto", "fx")
SIZES = {"stocks": 2350, "otc": 1840, "indices": 1349, "crypto": 625, "fx": 1207}


class S3:
    def __init__(self):
        self.store, self.written = {}, {}

    def get_object(self, Bucket, Key):
        if Key not in self.store:
            raise KeyError(Key)
        return {"Body": io.BytesIO(self.store[Key]), "LastModified": self.written[Key]}

    def keep(self, key, doc, days_old):
        self.store[key] = gzip.compress(json.dumps(doc).encode())
        self.written[key] = NOW - timedelta(days=days_old)


def rows(mkt, n):
    lead = {"stocks": "", "otc": "", "indices": "I:", "crypto": "X:", "fx": "C:"}[mkt]
    out = []
    for i in range(n):
        row = {"ticker": "%sT%05d" % (lead, i), "name": "%s name %d" % (mkt, i), "market": mkt, "active": True, "locale": "us"}
        if mkt in ("stocks", "otc"):
            row.update(type="CS", primary_exchange="XNAS" if mkt == "stocks" else "OTC", currency_name="usd")
        out.append(row)
    return out


def warehouse(crypto_days_old=41, otc=True):
    """The warehouse as it is: the shelf's stock list of this morning, Massive's own last lists in the Polygon bank."""
    s3 = S3()
    s3.keep(ms.SHELF_ROOT + "tickers-stocks-active/latest.json.gz", rows("stocks", SIZES["stocks"]), 0.06)
    s3.keep(ms.BANK_ROOT + "tickers-indices/latest.json.gz", rows("indices", SIZES["indices"]), 0.3)
    s3.keep(ms.BANK_ROOT + "tickers-crypto/latest.json.gz", rows("crypto", SIZES["crypto"]), crypto_days_old)
    s3.keep(ms.BANK_ROOT + "tickers-fx/latest.json.gz", rows("fx", SIZES["fx"]), 1.8)
    if otc:
        s3.keep(ms.BANK_ROOT + "tickers-otc/latest.json.gz", rows("otc", SIZES["otc"]), 1.6)
    return s3


def fresh(s3, mode=None):
    ms._S3 = obr._S3 = s3
    for cache in (ms._series_cache, ms._doc_cache, ms._object_cache, ms._news_cache, ms._market_cache, obr._cache):
        cache.clear()
    ms._switch.update(at=0.0, mode="auto")
    for k in ("refused", "first", "off"):
        ms._said[k] = False
    ms._left.clear()
    os.environ.pop("MASSIVE_STANDIN_MODE", None)
    if mode:
        os.environ["MASSIVE_STANDIN_MODE"] = mode


def engine_http():
    """The directory's own _http and _http_json, taken from its source as they are (nothing else of the engine is run)."""
    tree = ast.parse(open(os.path.join(ENGINE, "source", "lambda_function.py"), encoding="utf-8", errors="replace").read())
    wanted = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in ("_http", "_http_json")]
    assert sorted(n.name for n in wanted) == ["_http", "_http_json"]
    # the functions are the engine's own, word for word; only the name "urllib" they look up is given a urlopen that is
    # certainly urllib's own (in the whole suite another module's test may have left its own urllib.request.urlopen in place)
    own = types.SimpleNamespace(error=urllib.error, request=types.SimpleNamespace(
        Request=urllib.request.Request, urlopen=lambda req, timeout=None: urllib.request.build_opener().open(req, timeout=timeout)))
    ns = {"urllib": own, "json": json, "time": time, "UA": "JustHodl-test/1.0"}
    exec(compile(ast.Module(body=wanted, type_ignores=[]), "symdir", "exec"), ns)      # noqa: S102 - the engine's own two functions
    return ns["_http_json"]


def build_lists(http_json, markets=MARKETS):
    """The paging loop of the directory's st_instruments, as it is written there."""
    counts, errors, names = {}, {}, {}
    for mkt in markets:
        url = "https://api.polygon.io/v3/reference/tickers?market=%s&active=true&limit=1000&apiKey=%s" % (mkt, "KEYKEY")
        pages = 0
        while url and pages < 80:
            try:
                d = http_json(url, timeout=30)
            except Exception as e:      # noqa: BLE001
                errors["polygon-" + mkt] = str(e)[:120]
                break
            pages += 1
            for r in d.get("results") or []:
                counts[mkt] = counts.get(mkt, 0) + 1
                names.setdefault(mkt, []).append(r.get("ticker"))
            nxt = d.get("next_url")
            url = (nxt + "&apiKey=" + "KEYKEY") if nxt else None
    return counts, errors, names


class Net:
    """Massive itself: answers (its own bytes), or refuses."""
    def __init__(self, status=200):
        self.status, self.calls = status, []

    def open(self, opener, fullurl, data=None, timeout=None):
        url = fullurl.full_url if isinstance(fullurl, urllib.request.Request) else fullurl
        self.calls.append(url)
        if self.status != 200:
            raise urllib.error.HTTPError(url, self.status, "refused", {}, io.BytesIO(b'{"status":"NOT_AUTHORIZED"}'))
        return _Ctx(json.dumps({"status": "OK", "results": [{"ticker": "MASSIVES-OWN", "name": "as Massive answers"}]}).encode())


class _Ctx(io.BytesIO):
    status, headers = 200, {}

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def with_door(net, body):
    """Run body() with the door's two settings and the stand-in in place over a pretend Massive; everything is put back."""
    true_open = urllib.request.OpenerDirector.open
    kept_lists, kept_days = dict(ms.LISTS), ms.REFERENCE_STALE_DAYS
    kept = {k: sys.modules.get(k) for k in ("lambda_function", "massive_standin")}
    old = os.environ.get("AWS_LAMBDA_FUNCTION_NAME")
    try:
        ms.uninstall()
        urllib.request.OpenerDirector.open = lambda self, u, data=None, timeout=None: net.open(self, u, data, timeout)
        engine = types.ModuleType("lambda_function")
        engine.lambda_handler = lambda event, context: {"engine": "answered", "event": event}
        sys.modules["lambda_function"], sys.modules["massive_standin"] = engine, ms
        os.environ["AWS_LAMBDA_FUNCTION_NAME"] = "justhodl-symdir"
        spec = importlib.util.spec_from_file_location("lists_door_under_test", DOOR)
        door = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(door)
        return body(door)
    finally:
        ms.uninstall()
        urllib.request.OpenerDirector.open = true_open
        ms.LISTS.clear()
        ms.LISTS.update(kept_lists)
        ms.REFERENCE_STALE_DAYS = kept_days
        for k, v in kept.items():
            if v is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = v
        if old is None:
            os.environ.pop("AWS_LAMBDA_FUNCTION_NAME", None)
        else:
            os.environ["AWS_LAMBDA_FUNCTION_NAME"] = old
        os.environ.pop("MASSIVE_STANDIN_MODE", None)


def test_the_door_is_small_and_the_config_names_it():
    src = open(DOOR, encoding="utf-8").read()
    assert "\x40" not in src and len([x for x in src.splitlines() if x.strip() and not x.strip().startswith("#")]) < 40
    code = src.split('"""', 2)[2]
    assert 'massive_standin.LISTS.setdefault("otc", "tickers-otc")' in code and "massive_standin.REFERENCE_STALE_DAYS = max(" in code
    assert code.index("LISTS.setdefault") < code.index("massive_standin.install()") < code.index("import lambda_function"), "the settings, then the stand-in, then the engine"
    assert "except Exception" in code and "return lambda_function.lambda_handler(event, context)" in code
    for word in ("urlopen", "boto3", "apiKey", "os.environ", "MASSIVE_STANDIN_MODE"):
        assert word not in code, "%s: the door sets no mode and asks nobody - the fleet's switch decides" % word
    cfg = json.load(open(os.path.join(ENGINE, "config.json"), encoding="utf-8"))
    # door_guard (2026-12-23, the site's sign-in) asks who is calling, then hands on to this same door
    assert cfg["handler"] == "door_guard.lists_door" and cfg["update_handler"] is True
    assert (cfg["memory"], cfg["timeout"], cfg["ephemeral_storage"]) == (6144, 900, 2048), "nothing else of the function changes"
    own = open(os.path.join(ENGINE, "source", "lambda_function.py"), encoding="utf-8", errors="replace").read()
    assert "\ndef lambda_handler(" in own and "massive_standin" not in own and "polygon_bankfirst" not in own, "the door is the only way in"
    assert "justhodl-symdir" not in ms.NEVER_INSTALL_IN and not os.path.exists(os.path.join(ENGINE, "source", "massive_door.py"))


def test_with_massive_off_the_engines_own_loop_reads_all_five_lists_from_the_warehouse():
    s3 = warehouse()
    fresh(s3, "off")
    net = Net(200)

    def body(door):
        assert door.lambda_handler({"mode": "build"}, None) == {"engine": "answered", "event": {"mode": "build"}}
        return build_lists(engine_http())
    counts, errors, names = with_door(net, body)
    assert errors == {} and counts == SIZES, (counts, errors)
    assert net.calls == [], "Massive was not asked"
    assert names["otc"][0] == "T00000" and names["crypto"][-1] == "X:T00624" and len(set(names["stocks"])) == SIZES["stocks"], "every page once, in order"


def test_a_list_of_names_is_read_however_old_it_is_and_only_here():
    # the Polygon bank last wrote Massive's coin list on 26 October (41 days at the probe, ops 7275); after Massive ends every
    # list is its last copy for good.  The fleet's 45-day rule would drop them one by one; the directory reads them as kept.
    s3 = warehouse(crypto_days_old=400)
    fresh(s3, "off")
    counts, errors, _ = with_door(Net(200), lambda door: build_lists(engine_http()))
    assert counts == SIZES and errors == {}
    # outside this engine nothing changed: the same warehouse, the fleet's own settings
    fresh(s3)
    assert "otc" not in ms.LISTS and ms.REFERENCE_STALE_DAYS == 45
    ask = lambda mkt: ms.stand_in("https://api.polygon.io/v3/reference/tickers?market=%s&active=true&limit=1000&apiKey=K" % mkt, NOW)      # noqa: E731
    assert ask("otc") is None and ask("crypto") is None, "the fleet does not answer the OTC list, nor a list 400 days old"
    assert json.loads(ask("fx"))["stand_in"]["listed"] == SIZES["fx"]


def test_while_massive_answers_nothing_changes_and_when_it_refuses_the_warehouse_answers():
    s3 = warehouse()
    fresh(s3)                                                    # the switch leaves this engine in auto
    net = Net(200)
    counts, errors, names = with_door(net, lambda door: build_lists(engine_http(), ("otc",)))
    assert names == {"otc": ["MASSIVES-OWN"]} and len(net.calls) == 1 and "market=otc" in net.calls[0], "Massive's own answer, untouched"
    fresh(s3)
    net = Net(403)
    counts, errors, _ = with_door(net, lambda door: build_lists(engine_http()))
    assert counts == SIZES and errors == {}, (counts, errors)
    assert len(net.calls) == sum((n + 999) // 1000 for n in SIZES.values()), "Massive was asked for every page and refused each"
    assert all("KEYKEY" not in str(u) or u.startswith("https://api.polygon.io/") for u in net.calls)


def test_a_list_the_warehouse_does_not_keep_is_an_error_of_that_market_alone():
    s3 = warehouse(otc=False)
    fresh(s3, "off")
    counts, errors, _ = with_door(Net(200), lambda door: build_lists(engine_http()))
    assert sorted(errors) == ["polygon-otc"] and "403" in errors["polygon-otc"], errors
    assert counts == {k: v for k, v in SIZES.items() if k != "otc"}, "the other four are read; the engine goes on as it does today on a failed list"


def test_the_engine_starts_whatever_happens_to_the_stand_in():
    true_open = urllib.request.OpenerDirector.open
    kept = {k: sys.modules.get(k) for k in ("lambda_function", "massive_standin")}
    try:
        ms.uninstall()
        engine = types.ModuleType("lambda_function")
        engine.lambda_handler = lambda event, context: {"engine": "answered"}
        sys.modules["lambda_function"], sys.modules["massive_standin"] = engine, None      # the import fails
        spec = importlib.util.spec_from_file_location("lists_door_under_test", DOOR)
        door = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(door)
        assert urllib.request.OpenerDirector.open is true_open and door.lambda_handler({}, None) == {"engine": "answered"}
    finally:
        for k, v in kept.items():
            if v is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = v


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for fn in tests:
        fn()
    print("%d tests passed" % len(tests))
