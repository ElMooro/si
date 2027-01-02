"""justhodl-systemic-stress: the bounded parallel ECB read, the warehouse fallback, and a whole run on stand-in data.

Before Dec 11, 2026 the run asked the ECB for 19 series one after another; on four of fourteen days that passed the
150-second limit and nothing was published.  The observations below are invented stand-ins in the ECB's layout.
"""
from pathlib import Path
import json
import sys
import threading
import time
import types
import unittest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "source"))
try:
    import boto3  # noqa: F401
except ImportError:                       # the module makes an S3 client at import; tests never call it
    sys.modules["boto3"] = types.SimpleNamespace(client=lambda *a, **k: None)
import lambda_function as L  # noqa: E402


def obs(level, n=2900):
    """Newest first, daily-looking dates, rising to `level` at the newest."""
    out = []
    for i in range(n):
        y, d = 2026 - i // 365, i % 365
        out.append(("%04d-%02d-%02d" % (y, 12 - (d // 31) % 12, 28 - d % 28), level * (1 - i / n)))
    return out


class FakeS3:
    def __init__(self, docs):
        self.docs, self.put = docs, {}

    def get_object(self, Bucket, Key):
        if Key not in self.docs:
            raise KeyError(Key)
        return {"Body": types.SimpleNamespace(read=lambda: json.dumps(self.docs[Key]).encode())}

    def put_object(self, Bucket, Key, Body, **kw):
        self.put[Key] = json.loads(Body)


class Ctx:
    def __init__(self, seconds):
        self.end = time.monotonic() + seconds

    def get_remaining_time_in_millis(self):
        return int((self.end - time.monotonic()) * 1000)


class FetchTests(unittest.TestCase):
    def test_all_at_once_and_bounded(self):
        live, peak, lock = [0], [0], threading.Lock()

        def fetch(key):
            with lock:
                live[0] += 1
                peak[0] = max(peak[0], live[0])
            try:
                if ".FR." in key and "SOV" in key:
                    time.sleep(3)                 # one slow series must not hold the rest
                if ".GR." in key:
                    raise OSError("HTTP 503")
                time.sleep(0.05)
                return obs(0.2)
            finally:
                with lock:
                    live[0] -= 1
        t0 = time.monotonic()
        got, missing = L.fetch_all(time.monotonic() + 1.0, fetch=fetch)
        self.assertLess(time.monotonic() - t0, 2.0)
        self.assertEqual(len(got), 17)
        self.assertIn("503", missing[("SovCISS", "GR")])
        self.assertEqual(missing[("SovCISS", "FR")], "no answer before the deadline")
        self.assertGreater(peak[0], 1)
        self.assertLessEqual(peak[0], 6)

    def test_warehouse_series_names(self):
        doc = {"series": {"EA_CISS": {"d": ["2026-12-04", "2026-11-27"], "v": [0.1, 0.2]},
                          "SOV_IT": {"d": ["2026-12-04"], "v": [0.3]}}}
        self.assertEqual(L.warehouse_obs(doc, "CISS", "U2"), [("2026-12-04", 0.1), ("2026-11-27", 0.2)])
        self.assertEqual(L.warehouse_obs(doc, "SovCISS", "IT"), [("2026-12-04", 0.3)])
        self.assertEqual(L.warehouse_obs(doc, "SovCISS", "PT"), [])
        self.assertEqual(L.warehouse_obs(None, "CISS", "US"), [])


class RunTests(unittest.TestCase):
    def test_run_fills_gaps_from_the_warehouse(self):
        weekly = {"d": ["2026-12-%02d" % (28 - i % 28) for i in range(100)], "v": [0.25 - i * 0.001 for i in range(100)]}
        fake = FakeS3({L.WAREHOUSE_KEY: {"series": {"SOV_GR": weekly, "CISS_CN": weekly}}})
        L.s3 = fake
        orig = L.ciss_series

        def fetch(key):
            if ".GR." in key or ".CN." in key:
                raise OSError("timed out")
            return obs(0.12 if "SOV" in key else 0.08)
        L.ciss_series = fetch
        try:
            res = L.lambda_handler({}, Ctx(100))
        finally:
            L.ciss_series = orig
        doc = fake.put[L.OUT_KEY]
        self.assertTrue(doc["ok"])
        self.assertEqual(sorted(doc["from_warehouse"]), ["CISS/CN", "SovCISS/GR"])
        self.assertEqual(doc["sovereign_stress"]["countries"]["GR"]["source"], "warehouse_weekly")
        self.assertEqual(doc["sovereign_stress"]["countries"]["IT"]["source"], "ecb_daily")
        self.assertEqual(doc["errors"], [])
        self.assertIsNotNone(doc["composite"]["score_0_100"])
        self.assertEqual(json.loads(res["body"])["errors"], 0)

    def test_run_reports_what_neither_source_has(self):
        fake = FakeS3({})
        L.s3 = fake
        orig = L.ciss_series
        L.ciss_series = lambda key: [] if ".PT." in key else obs(0.1)
        try:
            L.lambda_handler({}, Ctx(100))
        finally:
            L.ciss_series = orig
        doc = fake.put[L.OUT_KEY]
        self.assertEqual(doc["errors"], ["SovCISS/PT: empty"])
        self.assertNotIn("PT", doc["sovereign_stress"]["countries"])


if __name__ == "__main__":
    unittest.main(verbosity=1)
