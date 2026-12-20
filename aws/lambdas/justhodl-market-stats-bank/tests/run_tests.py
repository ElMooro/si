"""justhodl-market-stats-bank offline tests: fake Cboe and Bitfinex, in-memory S3."""
import gzip
import io
import json
import os
import sys
import urllib.error
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
os.environ["MS_BUDGET_S"] = "600"
os.environ["MS_BFX_PAUSE_S"] = "0"
os.environ["MS_BACK_PER_RUN"] = "60"
os.environ["MS_BFX_PER_RUN"] = "40"
import ms_core as M  # noqa: E402


class S3:
    def __init__(self):
        self.o = {}

    def get_object(self, Bucket, Key):
        if Key not in self.o:
            raise KeyError(Key)
        return {"Body": io.BytesIO(self.o[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.o[Key] = Body


class Resp(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def fake_urlopen(req, timeout=0):
    url = req.full_url
    if "cboe.com" in url:
        d = url.rsplit("/", 1)[1][:10]
        if datetime.fromisoformat(d).day == 25:                 # a holiday: no file
            raise urllib.error.HTTPError(url, 403, "Forbidden", {}, io.BytesIO(b""))
        k = int(d[8:10])
        body = {"ratios": [{"name": "TOTAL PUT/CALL RATIO", "value": "0.80"}, {"name": "EQUITY PUT/CALL RATIO", "value": "%.2f" % (0.5 + k / 100)},
                           {"name": "SPX + SPXW + SPXO PUT/CALL RATIO", "value": "1.25"}, {"name": "CBOE VOLATILITY INDEX (VIX) PUT/CALL RATIO", "value": "0.40"}]}
        return Resp(json.dumps(body).encode())
    if "bitfinex.com" in url:
        end = int(url.split("end=")[1])
        mts = end - 30000
        side = 1000.0 if ":long" in url else 500.0
        return Resp(json.dumps([[mts, side]]).encode())
    raise AssertionError(url)


def boot():
    import urllib.request as ur
    ur.urlopen = fake_urlopen
    if "lambda_function" in sys.modules:
        del sys.modules["lambda_function"]
    import lambda_function as lf
    s3 = S3()
    lf._s3[0] = s3
    return lf, s3


def test_core_rows_and_inversion():
    days = {"2026-12-17": {"EQUITY PUT/CALL RATIO": 0.5, "TOTAL PUT/CALL RATIO": 0.8, "SPX + SPXW PUT/CALL RATIO": 1.2},
            "2026-12-18": {"EQUITY PUT/CALL RATIO": 0.52, "TOTAL PUT/CALL RATIO": 0.74, "SPX + SPXW + SPXO PUT/CALL RATIO": 0.88}, "2026-12-19": None}
    assert M.cboe_rows(days, "INDEX:CPCS") == [("2026-12-17", 0.5), ("2026-12-18", 0.52)]
    assert M.cboe_rows(days, "INDEX:PCP") == [("2026-12-17", 1.25), ("2026-12-18", 1.3514)]
    assert M.cboe_rows(days, "INDEX:PCSX") == [("2026-12-17", 1.2), ("2026-12-18", 0.88)]      # older name without SPXO
    assert M.ratios({"ratios": [{"name": "Equity Put/Call Ratio", "value": "0.61"}, {"name": "X", "value": ""}]}) == {"EQUITY PUT/CALL RATIO": 0.61}


def test_handler_banks_and_writes_files():
    lf, s3 = boot()
    out = lf.lambda_handler({}, None)
    assert out["ids"] >= 6, out
    days = json.loads(gzip.decompress(s3.o[lf.ROOT + "cboe-days.json.gz"]))
    assert any(v is None for v in days.values())                   # holiday kept as asked
    doc = json.loads(s3.o[lf.OUT_ROOT + "INDEX__CPCS.json"])
    assert doc["unit"] == "ratio" and len(doc["ohlc"]) >= 20 and "Cboe" in doc["source"]
    inv = json.loads(s3.o[lf.OUT_ROOT + "INDEX__PCP.json"])
    assert inv["ohlc"][-1][4] == 1.25
    b = json.loads(s3.o[lf.OUT_ROOT + "BITFINEX__BTCUSDLONGS.json"])
    assert b["ohlc"][-1][4] == 1000.0 and len(b["ohlc"]) >= 20
    summ = json.loads(s3.o[lf.SUMMARY])
    assert "USI:PCCE" in summ["ids"] and "BITFINEX:BTCUSDSHORTS" in summ["ids"]
    # second run asks only the recent days again plus older days not yet asked
    n_before = len(days)
    lf.lambda_handler({}, None)
    days2 = json.loads(gzip.decompress(s3.o[lf.ROOT + "cboe-days.json.gz"]))
    assert len(days2) > n_before


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for t in tests:
        t()
        print("ok", t.__name__)
    print("%d tests passed" % len(tests))
