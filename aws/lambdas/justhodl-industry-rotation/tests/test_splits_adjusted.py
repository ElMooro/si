"""Daily bars are put on the newest share count before an industry is ranked (ITA split 3 for 1 on 2026-11-05)."""
import io
import json
import os
import pathlib
import sys
import types
from datetime import datetime, timedelta, timezone

HERE = pathlib.Path(__file__).resolve()
sys.path[:0] = [str(HERE.parents[1] / "source"), str(HERE.parents[4] / "aws/shared")]


class S3Stub:
    reads = 0

    def get_object(self, Bucket, Key):
        S3Stub.reads += 1
        return {"Body": io.BytesIO(json.dumps({"since": "2026-08-29", "banked_at": "2026-12-22", "splits": [
            {"ticker": "ITA", "execution_date": "2026-11-05", "split_from": 1.0, "split_to": 3.0}]}).encode())}


def boot():
    os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
    import boto3
    boto3.client = lambda *a, **k: S3Stub()
    boto3.resource = lambda *a, **k: types.SimpleNamespace(Table=lambda n: None)
    sys.modules["managed_secret"] = types.SimpleNamespace(managed_secret=lambda *a, **k: "x")
    sys.modules["polygon_bankfirst"] = types.SimpleNamespace(install=lambda: None)
    sys.modules.pop("lambda_function", None)
    import lambda_function as lf
    return lf


def bars(factor):
    start, out = datetime(2026, 6, 1, 4, tzinfo=timezone.utc), []
    for i in range(200):
        d = start + timedelta(days=i)
        if d.weekday() < 5:
            after = d.strftime("%Y-%m-%d") >= "2026-11-05"
            out.append({"t": int(d.timestamp() * 1000), "c": 200.0 * (factor if after else 1), "v": 900 / (factor if after else 1)})
    return out


def test_split_is_adjusted_in_closes_and_volumes_once():
    lf = boot()
    lf._http = lambda url, **k: {"results": bars(1 / 3 if "/ITA/" in url else 1.0)}
    c, v, d = lf.polygon_daily_cv("ITA")
    assert len(c) == len(v) == len(d) and max(c) - min(c) < 0.01 and abs(c[0] - 200 / 3) < 0.01 and max(v) - min(v) < 0.01
    assert lf.polygon_daily("ITA") == c
    assert [(e["ticker"], e["date"]) for e in lf.SPLITS["found"]] == [("ITA", "2026-11-05")]
    assert set(lf.polygon_daily("XLK")) == {200.0} and S3Stub.reads == 1
    lf._http = lambda url, **k: None
    assert lf.polygon_daily_cv("ITA") == ([], [], []) and lf.polygon_daily("ITA") == []


if __name__ == "__main__":
    test_split_is_adjusted_in_closes_and_volumes_once()
    print("ok")
