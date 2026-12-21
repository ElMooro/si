"""ndl_limit: daily caps per caller, spacing, the 429 stop and the one-at-a-time lease (fake S3, no network)."""
import json
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import ndl_limit as NL  # noqa: E402


class Err(Exception):
    def __init__(self, code):
        self.response = {"Error": {"Code": code}}


class FakeS3:
    def __init__(self):
        self.d, self.n = {}, 0

    def get_object(self, Bucket, Key):
        if Key not in self.d:
            raise Err("NoSuchKey")

        class B:
            def __init__(s, b):
                s.b = b

            def read(s):
                return s.b
        return {"Body": B(self.d[Key][0]), "ETag": self.d[Key][1]}

    def put_object(self, Bucket, Key, Body, ContentType=None, IfNoneMatch=None, IfMatch=None):
        if IfNoneMatch == "*" and Key in self.d:
            raise Err("PreconditionFailed")
        if IfMatch and (Key not in self.d or self.d[Key][1] != IfMatch):
            raise Err("PreconditionFailed")
        self.n += 1
        self.d[Key] = (Body, "e%d" % self.n)


class T(unittest.TestCase):
    def setUp(self):
        self.s3 = FakeS3()
        NL._S.update({"last": 0.0, "left": 0, "lease": None, "s3": self.s3, "stop_checked": False, "hit429": False})
        NL.MIN_GAP_S = 0.0

    def test_caller_cap_and_counts(self):
        NL.CALLER_CAP["agent"] = 3
        NL.BLOCK = 2
        for _ in range(3):
            NL.acquire("agent")
        with self.assertRaises(NL.NdlBudget):
            NL.acquire("agent")
        day = json.loads(self.s3.d["ndl-limit/%s.json" % NL._today()][0])
        self.assertEqual(day["by"]["agent"], 3)

    def test_429_stops_everyone(self):
        NL.acquire("sharadar")
        NL.stop429("sharadar", "QELx06")
        with self.assertRaises(NL.NdlBudget):
            NL.acquire("sharadar")
        NL._S.update({"hit429": False, "stop_checked": False, "lease": None, "left": 0})
        with self.assertRaises(NL.NdlBudget):
            NL.acquire("rtat")
        self.assertGreater(NL.stopped(), 5)

    def test_lease_one_at_a_time(self):
        self.assertTrue(NL.lease("sharadar", wait_s=0))
        NL._S["lease"] = None
        self.assertFalse(NL.lease("rtat", wait_s=0))
        NL.release("sharadar")
        self.assertTrue(NL.lease("rtat", wait_s=0))

    def test_agent_never_waits_for_lease(self):
        NL.lease("sharadar", wait_s=0)
        NL._S["lease"] = None
        with self.assertRaises(NL.NdlBudget):
            NL.acquire("agent")


if __name__ == "__main__":
    unittest.main()
