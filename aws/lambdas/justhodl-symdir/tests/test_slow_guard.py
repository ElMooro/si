"""The limits of slow_guard.py: same ECB numbers as the engine's own reader, small memory, one try, a stop, and a memory of failures."""
from types import SimpleNamespace
from unittest.mock import patch
import gzip
import io
import json
import time
import unittest
import urllib.error

import slow_guard as sg
from test_universal_provider_search import SYMDIR, FakeS3, load_lambda

lf = load_lambda("slow_guard_engine", SYMDIR, FakeS3())   # the engine as the other tests load it: nothing real is reached

HEAD = "KEY,FREQ,TIME_PERIOD,OBS_VALUE,TITLE,TITLE_COMPL,UNIT\n"


def table(keys, years):
    return HEAD + "".join('%s,M,%d-%02d,%s,"T, %s","Whole ""%s""",PCT\n' % (k, y, m, y + m / 100, k, k) for k in keys for y in years for m in range(1, 13))


KEYS = ["HICP.M.AT.X", "HICP.M.DE.X", "HICP.M.DE.X1", "HICP.M.FR.X"]
STORE = {"data/warm/ecb/data/HICP__2000_2004.dat.gz": gzip.compress(table(KEYS, range(2000, 2005)).encode()),
         "data/warm/ecb/data/HICP__2005_2009.dat.gz": gzip.compress(table(KEYS, range(2005, 2010)).encode()),
         "data/warm/ecb/data/HICPX.dat.gz": gzip.compress(table(["HICP.M.DE.X"], [1950]).encode())}


class Store:
    def __init__(self):
        self.d = dict(STORE)

    def get_object(self, Bucket, Key, **_):
        return {"Body": io.BytesIO(self.d[Key])}

    def put_object(self, Bucket, Key, Body, **_):
        self.d[Key] = Body


def web(path, **qs):
    return {"rawPath": path, "queryStringParameters": qs}


class SlowGuard(unittest.TestCase):
    def setUp(self):
        self.s3 = Store()
        sg._ecb["until"] = 0.0
        self.asked = []
        for p in (patch.object(lf, "s3", self.s3), patch.object(lf, "_get", lambda k, rng=None: self.s3.d[k]), patch.object(lf, "label_key", lambda *a, **k: None),
                  patch.object(lf, "_list", lambda prefix, max_keys=None: [{"Key": k} for k in sorted(self.s3.d) if k.startswith(prefix)]),
                  patch.object(lf, "_http", self.http)):
            p.start()
            self.addCleanup(p.stop)
        self.error = TimeoutError("timed out")

    def http(self, url, **kw):
        self.asked.append(kw)
        raise self.error

    def test_the_same_answer_as_the_engines_own_reader(self):
        for rest in ("HICP:M.DE.X", "HICP:HICP.M.DE.X", "HICP:M.FR.X", "HICP:M.NO.X"):
            sg._ecb["until"] = 0.0
            old, new = lf.r_ecb("ecb:" + rest, rest, None), sg.ecb_reader(lf)("ecb:" + rest, rest, None)
            for x in (old, new):
                x.pop("as_of")
            self.assertEqual(old, new)
        self.assertEqual(120, lf.r_ecb("ecb:HICP:M.DE.X", "HICP:M.DE.X", None)["n"])

    def test_one_short_try_then_the_service_is_left_alone(self):
        read = sg.ecb_reader(lf)
        read("a", "HICP:M.DE.X", None)
        read("b", "HICP:M.FR.X", None)
        self.assertEqual([{"timeout": 12, "retries": 0}], self.asked)

    def test_a_no_to_one_id_does_not_pause_the_service(self):
        self.error = urllib.error.HTTPError("u", 404, "Not Found", {}, None)
        read = sg.ecb_reader(lf)
        read("a", "HICP:M.DE.X", None)
        read("b", "HICP:M.FR.X", None)
        self.assertEqual(2, len(self.asked))

    def test_reading_stops_after_the_series_and_at_the_time_limit(self):
        seen = []

        def lines():
            for ln in table(KEYS, range(2000, 2005)).encode().splitlines(True):
                seen.append(ln)
                yield ln
        obs, _ = sg.rows_of(lines(), "HICP.M.AT.X", time.time() + 9)
        self.assertEqual((60, 62), (len(obs), len(seen)))
        many = iter([HEAD.encode()] + [b"HICP.Z,M,2000-01,1,,,\n"] * 50000)
        with self.assertRaises(TimeoutError):
            sg.rows_of(many, "HICP.M.AT.X", time.time() - 1)

    def test_a_lookup_ends_at_the_limit_and_is_not_repeated(self):
        runs = []

        def slow(event, context):
            runs.append(1)
            for _ in range(50):
                try:
                    time.sleep(0.05)
                except Exception:  # noqa: BLE001 - as the lookups do
                    pass
            return {"statusCode": 200}
        with patch.object(sg, "SLOW_S", 0.05):
            run = sg.guarded(slow, self.s3, "b", limit=0.2)
            t0 = time.time()
            first = run(web("/series", id="ecb:HICP:M.DE.X"), None)
            self.assertLess(time.time() - t0, 1)
            self.assertEqual(504, first["statusCode"])
            self.assertEqual([], json.loads(first["body"])["obs"])
            self.assertEqual(first, run(web("/series", id="ecb:HICP:M.DE.X"), None))
            self.assertEqual(1, len(runs))
            run(web("/series", id="ecb:HICP:M.DE.X", nocache="1"), None)
            self.assertEqual(2, len(runs))
        key = sg.note_key("ecb:HICP:M.DE.X")
        self.s3.d[key] = json.dumps({**json.loads(self.s3.d[key]), "at": time.time() - 3 * 3600}).encode()
        self.assertIsNone(sg.remembered(self.s3, "b", "ecb:HICP:M.DE.X"))

    def test_quick_failures_good_answers_and_other_requests_leave_no_note(self):
        before = dict(self.s3.d)
        for status in (500, 200):
            sg.guarded(lambda e, c, s=status: {"statusCode": s}, self.s3, "b")(web("/series", id="fred:X"), None)
        got = sg.guarded(lambda e, c: e, self.s3, "b")({"mode": "build"}, SimpleNamespace())
        self.assertEqual({"mode": "build"}, got)
        self.assertEqual(before, self.s3.d)

    def test_the_door_starts_the_engine_through_the_limits(self):
        with patch.dict(lf.RESOLVERS), patch.object(lf, "lambda_handler", lf.lambda_handler):
            run = sg.install(lf)
            self.assertIs(run, lf.lambda_handler)
            self.assertIsNot(lf.r_ecb, lf.RESOLVERS["ecb"])
            self.assertEqual(404, run({"rawPath": "/nothing"}, None)["statusCode"])


if __name__ == "__main__":
    unittest.main()
