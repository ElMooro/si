"""The stored closes are put on the newest share count before anything is measured on them (2026-12-23)."""
import io
import json
import os
import pathlib
import sys
import types
from datetime import datetime, timedelta, timezone

HERE = pathlib.Path(__file__).resolve()
sys.path[:0] = [str(HERE.parents[1] / "source"), str(HERE.parents[4] / "aws/shared"), str(HERE.parents[4] / "aws/shared/tests")]
from test_split_heal import *  # noqa: E402,F401,F403 - the shared rule's own cases run with this engine


class S3Stub:
    def __init__(self, docs):
        self.docs = {k: json.dumps(v) for k, v in docs.items()}

    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO(self.docs[Key].encode())}

    def put_object(self, Bucket, Key, Body, **k):
        self.docs[Key] = Body.decode() if isinstance(Body, bytes) else Body


def boot(docs):
    os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
    import boto3
    boto3.client = lambda *a, **k: S3Stub(docs)
    boto3.resource = lambda *a, **k: types.SimpleNamespace(Table=lambda n: types.SimpleNamespace(put_item=lambda **kw: None))
    sys.modules["managed_secret"] = types.SimpleNamespace(managed_secret=lambda *a, **k: "x")
    sys.modules["polygon_bankfirst"] = types.SimpleNamespace(install=lambda: None)
    sys.modules.pop("lambda_function", None)
    import lambda_function as lf
    return lf


def sessions(n):
    d, out = datetime.now(timezone.utc).date(), []
    while len(out) < n:
        d -= timedelta(days=1)
        if d.weekday() < 5:
            out.append(d.isoformat())
    return out[::-1]


def test_a_split_does_not_read_as_a_breakdown():
    dates, k = sessions(240), 200
    before, after = [400.0 + i * 0.1 for i in range(k)], [105.0 + i * 0.1 for i in range(40)]
    series = {"MTUM": before + after, "SPY": [600.0 + i * 0.1 for i in range(240)], "FELL": before + [x * 1.45 for x in after]}
    lf = boot({"data/_ma200/closes.json": {"dates": dates, "series": series}})
    lf.grouped = lambda ds: {t: (s[dates.index(ds)], 9e6) for t, s in series.items()}
    lf.lambda_handler({}, None)
    out, buf = json.loads(lf.S3.docs[lf.OUT_KEY]), json.loads(lf.S3.docs[lf.BUF_KEY])
    assert [(e["ticker"], e["factor"]) for e in out["splits_adjusted_this_run"]] == [("MTUM", 0.25)]
    s = buf["series"]
    assert max(s["MTUM"]) < 120 and min(s["MTUM"]) > 99 and s["SPY"] == series["SPY"][-len(s["SPY"]):] and s["FELL"][0] > 400
    assert out["version"] == lf.VERSION == "1.0.1"
    lf.lambda_handler({}, None)
    assert json.loads(lf.S3.docs[lf.OUT_KEY])["splits_adjusted_this_run"] == []


if __name__ == "__main__":
    test_a_split_does_not_read_as_a_breakdown(); print("ok")
