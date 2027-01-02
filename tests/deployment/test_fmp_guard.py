"""fmp_guard + fmp_bankfirst: one refusal is enough for the whole fleet, nothing good is overwritten with nothing, packed answers read the same, and a
price history is never downloaded twice (deploy gate)."""
import gzip
import io
import json
import os
import subprocess
import sys
import urllib.error
import urllib.request
from http.client import HTTPMessage

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
SHARED = os.path.join(ROOT, "aws", "shared")
FMP = "https://financialmodelingprep.com/stable/"


class S3:
    def __init__(self):
        self.store, self.meta, self.n = {}, {}, 0

    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO(self.store[Key][0]), "ETag": self.store[Key][1], "Metadata": self.meta.get(Key, {})}

    def put_object(self, Bucket, Key, Body, IfMatch=None, **kw):
        if IfMatch and self.store.get(Key, (0, None))[1] != IfMatch:
            raise RuntimeError("412")
        self.n += 1
        self.store[Key] = (Body, '"%d"' % self.n)
        return {"ETag": '"%d"' % self.n}


class Resp(io.BytesIO):
    status, reason = 200, "OK"

    def __init__(self, body, **head):
        super().__init__(body)
        self.headers = HTTPMessage()
        for k, v in head.items():
            self.headers[k.replace("_", "-")] = v

    def geturl(self):
        return "u"


def scenario():
    sys.path.insert(0, SHARED)
    import fmp_bank
    import fmp_bankfirst
    import fmp_guard
    from datetime import datetime, timedelta, timezone
    assert fmp_guard._client() is None                          # outside an engine the real marker is never read
    s3, asked, mode = S3(), [], {"refuse": False, "rows": None}
    fmp_guard._st["s3"] = fmp_bank._S3 = s3

    def plain(self, req, data=None, *a, **k):
        url = req if isinstance(req, str) else req.full_url
        asked.append(url)
        if "financialmodelingprep" not in url:
            return Resp(b'"other"')
        if mode["refuse"]:
            raise urllib.error.HTTPError(url, 429, "Too Many", HTTPMessage(), io.BytesIO(b'{"Error Message": "Bandwidth Limit Reach . Please upgrade"}'))
        assert req.get_header("Accept-encoding") == "gzip"
        return Resp(gzip.compress(json.dumps(mode["rows"] or [{"a": 1}]).encode()), Content_Encoding="gzip", Content_Type="application/json")
    urllib.request.OpenerDirector.open = plain
    fmp_bankfirst.install()
    get = lambda p: urllib.request.urlopen(FMP + p + "&apikey=S", timeout=9)      # noqa: E731
    # packed on the wire, plain to the caller, counted by endpoint
    r = get("quote?symbol=A")
    assert json.loads(r.read()) == [{"a": 1}] and r.status == 200 and r.headers.get("Content-Encoding") is None and r.headers.get_content_type() == "application/json"
    assert fmp_guard._st["use"]["quote"][0] == 1 and fmp_guard._st["use"]["quote"][2] == 10
    assert json.loads(urllib.request.build_opener().open(FMP + "profile-bulk?part=0&apikey=S").read()) == [{"a": 1}]      # an engine's own opener too
    # a banked history gets only the days since, when every shared close agrees
    day = datetime.now(timezone.utc).date()
    hist = [{"symbol": "A", "date": (day - timedelta(days=10 + i)).isoformat(), "open": 1, "high": 3, "low": 1, "close": 2.0 + i / 100, "volume": 5} for i in range(300)]
    key = fmp_bank.WALKER_ROOT + "historical-price-eod-full/A.json.gz"
    s3.store[key] = (gzip.compress(json.dumps(hist).encode()), "x")
    new = [{"symbol": "A", "date": (day - timedelta(days=i)).isoformat(), "close": 9.0 if i < 10 else 2.0 + (i - 10) / 100} for i in range(1, 16)]
    mode["rows"] = new
    out = json.loads(get("historical-price-eod/full?symbol=A").read())
    assert "from=" + (day - timedelta(days=17)).isoformat() in asked[-1] and len(out) == 309 and [x["date"] for x in out] == sorted({x["date"] for x in out}, reverse=True), (asked[-1], len(out))
    assert fmp_bankfirst.STATS["tail"] == 1
    mode["rows"] = [dict(x, close=x["close"] / 2) for x in new]                       # a split: the whole history is asked for
    n = len(asked)
    assert json.loads(get("historical-price-eod/full?symbol=A").read()) == mode["rows"] and len(asked) == n + 2 and "from=" not in asked[-1]
    # the refusal: the engine that finds out is still served from the bank, the rest never ask
    mode["refuse"], n = True, len(asked)
    r = get("historical-price-eod/full?symbol=A")
    assert r.headers["X-JH-As-Of"] == hist[0]["date"] and len(json.loads(r.read())) == 300
    asks = len(asked) - n
    assert asks <= 2 and fmp_guard.held() and json.loads(s3.store[fmp_guard.HOLD_KEY][0])["since"]
    q = json.loads(get("batch-quote?symbols=A,ZZ").read())
    assert q[0]["price"] == 2.0 and q[0]["asOf"] == hist[0]["date"] and len(q) == 1
    s3.store[fmp_bank.WALKER_ROOT + "sector-pe-snapshot/2026/2026-12-31.json.gz"] = (gzip.compress(b'[{"sector": "Energy", "pe": 9}]'), "x")
    r = get("sector-pe-snapshot?date=2027-01-02")
    assert r.headers["X-JH-As-Of"] == "2026-12-31" and json.loads(r.read())[0]["pe"] == 9
    ch = json.loads(get("stock-price-change?symbol=A").read())[0]
    assert ch["1D"] == round(100 * (2.0 / 2.01 - 1), 5) and ch["3Y"] is None, ch
    try:
        get("quote?symbol=ZZ")
        raise AssertionError("not refused")
    except urllib.error.HTTPError as e:
        assert e.code == 429 and b"Bandwidth" in e.read()
    assert len(asked) == n + asks, "nobody retries a refusal"
    assert json.loads(urllib.request.urlopen("https://example.org/x").read()) == "other"
    # half an hour later one process tries; a second one that looks at the same marker does not
    fmp_guard._st["hold"]["until"] = 1
    s3.store[fmp_guard.HOLD_KEY] = (json.dumps({**fmp_guard._st["hold"]}).encode(), fmp_guard._st["etag"])
    etag = fmp_guard._st["etag"]
    assert fmp_guard._may_ask(__import__("time").time()) is True
    fmp_guard._st.update(hold={"until": 1, "since": "x"}, etag=etag)
    assert fmp_guard._may_ask(__import__("time").time()) is False
    fmp_guard._st.update(hold={"until": 1, "since": "x"}, etag=s3.store[fmp_guard.HOLD_KEY][1])
    mode.update(refuse=False, rows=None)
    assert json.loads(get("quote?symbol=ZZ").read()) == [{"a": 1}] and not fmp_guard.held() and json.loads(s3.store[fmp_guard.HOLD_KEY][0])["until"] == 0
    print("scenario ok")


def keeps():
    sys.path.insert(0, SHARED)
    import time
    import types
    wrote = []

    class BaseClient:
        def _make_api_call(self, op, p):
            if op == "HeadObject":
                if p["Key"] == "data/new.json":
                    raise RuntimeError("404")
                return {"ContentLength": 1000, "ETag": "old"}
            wrote.append(p["Key"])
            return {"ETag": "new"}
    sys.modules["botocore"] = types.ModuleType("botocore")
    sys.modules["botocore.client"] = types.SimpleNamespace(BaseClient=BaseClient)
    import fmp_guard
    fmp_guard._keep_good()
    c = BaseClient()
    put = lambda key, n, **k: c._make_api_call("PutObject", {"Bucket": "b", "Key": key, "Body": b"x" * n, **k})      # noqa: E731
    assert put("data/a.json", 10)["ETag"] == "new"                                   # never refused: never looked at
    fmp_guard._st["refused_at"] = time.time()
    got = put("data/a.json", 10)
    assert got["ETag"] == "old" and got["FmpGuardKept"] and wrote == ["data/a.json"] and fmp_guard.KEPT == ["data/a.json"]
    for key, n, k in (("data/a.json", 900, {}), ("data/new.json", 1, {}), ("data/x/_state.json", 1, {}), ("data/a.json", 10, {"ContentEncoding": "gzip"}), ("private/a.json", 1, {})):
        assert put(key, n, **k)["ETag"] == "new", key
    print("keeps ok")


def test_guard_scenario():
    for part in ("scenario", "keeps"):
        env = {k: v for k, v in os.environ.items() if k != "AWS_LAMBDA_FUNCTION_NAME"}
        r = subprocess.run([sys.executable, os.path.abspath(__file__), part], capture_output=True, text=True, env=env)
        assert r.returncode == 0 and part + " ok" in r.stdout, r.stdout + r.stderr


def test_every_engine_that_asks_fmp_goes_through_the_guard():
    import re
    own_rules = {"justhodl-fmp-bank",                           # the bulk bank: not edited here
                 "justhodl-symdir",                             # its own bank answers first; byte-locked layers
                 "justhodl-katlin", "justhodl-telegram-bot", "justhodl-microcap-float-squeeze", "justhodl-options-flow-scanner",      # byte-locked sources
                 "justhodl-squeeze-pretrigger", "justhodl-velocity-acceleration", "justhodl-signal-logger"}
    missing = []
    for name in sorted(os.listdir(os.path.join(ROOT, "aws", "lambdas"))):
        src = os.path.join(ROOT, "aws", "lambdas", name, "source")
        if name in own_rules or not os.path.isdir(src):
            continue
        text = "\n".join(open(os.path.join(src, f), encoding="utf-8", errors="replace").read() for f in os.listdir(src) if f.endswith(".py"))
        if re.search(r"https://financialmodelingprep\.com/(?:stable|api)", text) and not re.search(r"fmp_guard|fmp_bankfirst", text):
            missing.append(name)
    assert not missing, missing


if __name__ == "__main__":
    if len(sys.argv) > 1:
        {"scenario": scenario, "keeps": keeps}[sys.argv[1]]()
    else:
        test_guard_scenario()
        test_every_engine_that_asks_fmp_goes_through_the_guard()
        print("ok")
