"""justhodl-finra-full 1.1.0 tests: keyless when no secret, resumable drains joined into one gzip file."""
import gzip
import io
import json
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, "..", "..", "..", ".."))
sys.path[:0] = [os.path.join(HERE, "..", "source"), os.path.join(ROOT, "aws", "shared")]
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
import lambda_function as L  # noqa: E402


class FakeS3:
    def __init__(self):
        self.o = {}

    def upload_file(self, path, Bucket, Key, ExtraArgs=None):
        self.o[Key] = open(path, "rb").read()

    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO(self.o[Key])}

    def delete_object(self, Bucket, Key):
        self.o.pop(Key, None)

    def put_object(self, Bucket, Key, Body, **kw):
        self.o[Key] = Body


class T(unittest.TestCase):
    def setUp(self):
        self.fs = FakeS3()
        L.s3 = self.fs
        L.PAGE = 2
        L.SPACING = 0

    def test_no_secret_means_no_token(self):
        L.CID, L.CSEC = "someid", ""
        self.assertIsNone(L.token())

    def test_resumable_drain(self):
        data = [{"d": i} for i in range(5)]
        L.call = lambda path, **kw: json.dumps(data[int(path.split("offset=")[1]):int(path.split("offset=")[1]) + 2]).encode()
        state = {"have": {}, "failures": {}}
        clock = [0]
        real = L.time.time

        # first run: budget runs out after the first page
        L.BUDGET_S = 100
        L._t0 = real() - 40
        L.time.time = lambda: real() + (clock[0])
        clock[0] = 0
        orig_sleep = L.time.sleep
        L.time.sleep = lambda s: clock.__setitem__(0, clock[0] + 100)
        try:
            self.assertFalse(L.drain_one(state, "otcMarket__weeklySummary"))
            self.assertEqual(state["resume"]["otcMarket__weeklySummary"]["off"], 2)
            L.time.sleep = lambda s: None
            clock[0] = 0
            L._t0 = real()
            self.assertTrue(L.drain_one(state, "otcMarket__weeklySummary"))
        finally:
            L.time.time, L.time.sleep = real, orig_sleep
        self.assertNotIn("otcMarket__weeklySummary", state["resume"])
        self.assertEqual(state["have"]["otcMarket__weeklySummary"]["rows"], 5)
        body = gzip.decompress(self.fs.o["data/warm/finra-full/src/otcMarket__weeklySummary.jsonl.gz"]).decode()
        self.assertEqual([json.loads(x)["d"] for x in body.splitlines()], [0, 1, 2, 3, 4])
        self.assertFalse([k for k in self.fs.o if "/_parts/" in k])


if __name__ == "__main__":
    r = unittest.main(exit=False, verbosity=1).result
    sys.exit(0 if r.wasSuccessful() else 1)
