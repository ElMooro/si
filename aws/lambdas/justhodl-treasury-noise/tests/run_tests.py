"""justhodl-treasury-noise offline tests (2026-12-12, ops 7547).  No network, no AWS.

One FRED 500 on DGS2 made every run from 2026-12-08 write {"ok": false} over the last good reading, and the page said
"No data yet".  These hold: FRED is asked again, then the fleet's FRED warehouse; and a run that still lacks the curve
keeps the last good reading, marked with the failed attempt.

Run: python3 aws/lambdas/justhodl-treasury-noise/tests/run_tests.py
"""
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [os.path.join(HERE, "..", "source"), os.path.join(HERE, "..", "..", "..", "shared")]
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
os.environ.setdefault("AWS_ACCESS_KEY_ID", "test")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "test")
os.environ.setdefault("FRED_KEY", "test")

import lambda_function as L  # noqa: E402

FRED_SERIES = L.fred_series


class FakeS3:
    def __init__(self, objects=None):
        self.objects = dict(objects or {})

    def get_object(self, Bucket, Key):
        if Key not in self.objects:
            raise KeyError(Key)

        class B:
            def __init__(self, raw):
                self.raw = raw

            def read(self):
                return self.raw
        return {"Body": B(self.objects[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.objects[Key] = Body


def test_fred_is_asked_three_times_then_the_warehouse():
    calls = []

    def direct(sid, start):
        calls.append(sid)
        raise OSError("HTTP Error 500")
    L._fred_direct, L._fred_resolver = direct, lambda sid, start: {"2026-12-10": 3.5}
    assert FRED_SERIES("DGS2", "2024-01-01", sleep=lambda s: None) == {"2026-12-10": 3.5}
    assert calls == ["DGS2"] * 3


def test_a_good_answer_on_the_second_try_needs_no_warehouse():
    answers = [OSError("500"), {"2026-12-10": 4.1}]

    def direct(sid, start):
        a = answers.pop(0)
        if isinstance(a, Exception):
            raise a
        return a

    def resolver(sid, start):
        raise AssertionError("not asked")
    L._fred_direct, L._fred_resolver = direct, resolver
    assert FRED_SERIES("DGS10", "2024-01-01", sleep=lambda s: None) == {"2026-12-10": 4.1}


def test_a_run_without_the_curve_keeps_the_last_good_reading():
    good = {"engine": "justhodl-treasury-noise", "ok": True, "latest_date": "2026-12-07", "treasury_stress": 50.5}
    s3 = FakeS3({L.OUT_KEY: json.dumps(good).encode()})
    L.S3 = s3
    L.fred_series = lambda sid, start: {}
    res = json.loads(L.lambda_handler()["body"])
    kept = json.loads(s3.objects[L.OUT_KEY])
    assert res["ok"] is False and res["kept_last_good"] is True and "DGS2" in res["missing"], res
    assert kept["ok"] is True and kept["treasury_stress"] == 50.5 and kept["last_failed_attempt"]["error"] == "no CMT data"


def test_with_no_good_reading_before_the_failure_is_written_plainly():
    s3 = FakeS3()
    L.S3 = s3
    L.fred_series = lambda sid, start: {}
    L.lambda_handler()
    doc = json.loads(s3.objects[L.OUT_KEY])
    assert doc["ok"] is False and doc["missing"]


def main():
    tests = [(n, f) for n, f in sorted(globals().items()) if n.startswith("test_") and callable(f)]
    for name, fn in tests:
        fn()
    print("justhodl-treasury-noise: %d tests passed" % len(tests))


if __name__ == "__main__":
    main()
