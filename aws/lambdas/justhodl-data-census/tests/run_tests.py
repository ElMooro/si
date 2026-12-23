#!/usr/bin/env python3
"""justhodl-data-census: the listing stays on the published level of data/ and a run publishes a catalog."""
from datetime import datetime, timezone
from pathlib import Path
import io
import json
import sys
import types
import unittest

SRC = Path(__file__).resolve().parents[1] / "source"


class FakeS3:
    def __init__(self, objects):
        self.objects = objects
        self.lists = []
        self.puts = {}

    def list_objects_v2(self, **kw):
        self.lists.append(dict(kw))
        prefix, delim = kw.get("Prefix", ""), kw.get("Delimiter")
        keys = sorted(k for k in self.objects if k.startswith(prefix))
        if delim:
            keys = [k for k in keys if delim not in k[len(prefix):]]
        at = datetime(2026, 12, 11, 12, 0, tzinfo=timezone.utc)
        return {"Contents": [{"Key": k, "Size": len(self.objects[k]), "LastModified": at} for k in keys], "IsTruncated": False}

    def get_object(self, Bucket, Key):
        if Key not in self.objects:
            raise KeyError(Key)
        return {"Body": io.BytesIO(self.objects[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.puts[Key] = Body if isinstance(Body, bytes) else Body.encode()


def load(fake):
    boto3 = types.ModuleType("boto3")
    boto3.client = lambda *a, **k: fake
    sys.modules["boto3"] = boto3
    sys.path.insert(0, str(SRC))
    sys.modules.pop("lambda_function", None)
    import lambda_function
    return lambda_function


class Census(unittest.TestCase):
    def test_lists_only_the_published_level_and_publishes(self):
        objs = {
            "data/korea-exports.json": json.dumps({"korea_exports": {"yoy_pct": 47.96}, "generated_at": "2026-12-11"}).encode(),
            "data/japan-trade.json": json.dumps({"japan_exports": {"yoy_pct": 3.1}}).encode(),
            "data/warm/some-bank/series/X.json": json.dumps({"v": 1}).encode(),
            "data/evidence/polygon/abc.json": json.dumps({"v": 2}).encode(),
        }
        fake = FakeS3(objs)
        lf = load(fake)
        out = lf.lambda_handler({}, None)
        self.assertTrue(out.get("ok"))
        data_lists = [k for k in fake.lists if k.get("Prefix") == "data/"]
        self.assertTrue(data_lists and all(k.get("Delimiter") == "/" for k in data_lists))
        doc = json.loads(fake.puts["data/data-census.json"])
        walked = {a["key"] for a in doc["artifacts"]}
        self.assertEqual(walked, {"data/korea-exports.json", "data/japan-trade.json"})
        self.assertEqual(doc["totals"]["artifacts_truncated_by_time_budget"], 0)
        self.assertIn("v2.4", lf.MARKER)

    def test_stale_flags_pages_and_full_counts(self):
        objs = {"data/f%02d.json" % i: json.dumps({"us_cpi": {"yoy_pct": 1.0 + i}}).encode() for i in range(70)}
        objs["data/feed-registry.json"] = json.dumps({"stale": [{"key": "data/f00.json"}],
            "feeds": [{"key": "data/f%02d.json" % i, "stale": i < 65} for i in range(70)]}).encode()
        objs["data/dependency-graph.json"] = json.dumps({"page_reads": {"b.html": ["data/data/f01.json"], "a.html": ["data/f01.json"]}}).encode()
        fake = FakeS3(objs)
        load(fake).lambda_handler({}, None)
        doc = json.loads(fake.puts["data/data-census.json"])
        self.assertEqual(doc["totals"]["artifacts_stale"], 65)
        self.assertEqual(next(a for a in doc["artifacts"] if a["key"] == "data/f01.json")["pages"], ["a.html", "b.html"])
        self.assertGreaterEqual(doc["totals"]["measure_conflicts"], len(doc["measure_conflicts"]))


if __name__ == "__main__":
    res = unittest.main(exit=False, verbosity=2).result
    sys.exit(0 if res.wasSuccessful() else 1)
