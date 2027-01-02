"""The dominant desk's weight is read from the allocator's own field name (capital_weight_pct)."""
from pathlib import Path
import io, json, sys, types, unittest
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[4]
sys.path[:0] = [str(ROOT / "aws/shared"), str(Path(__file__).resolve().parents[1] / "source")]
sys.modules.setdefault("boto3", types.SimpleNamespace(client=lambda *a, **k: None))
import lambda_function as L  # noqa: E402


class S3:
    def __init__(self, docs):
        self.docs, self.puts = docs, {}

    def get_object(self, Bucket, Key):
        if Key not in self.docs:
            raise KeyError(Key)
        return {"Body": io.BytesIO(json.dumps(self.docs[Key]).encode()), "LastModified": datetime.now(timezone.utc)}

    def put_object(self, Bucket, Key, Body, **k):
        self.puts[Key] = json.loads(Body)


def concentration(desks):
    s3 = S3({"data/desk-allocator.json": {"generated_at": "2026-12-23T00:30:26+00:00", "firm": {"dominant_desk": "Trend Desk"}, "desks": desks}})
    L.s3 = s3
    L.lambda_handler({}, None)
    out = s3.puts[L.OUT_KEY]
    return ([d["headline"] for d in out["dimensions"] if d["dimension"] == "CONCENTRATION"][0],
            [u["value"] for u in out["limit_utilization"] if u["limit"] == "Dominant desk weight"][0])


class Desk(unittest.TestCase):
    def test_weight_is_read_and_a_missing_one_is_not_zero(self):
        head, value = concentration([{"name": "Pairs Desk", "capital_weight_pct": 21.6}, {"name": "Trend Desk", "capital_weight_pct": 22.07}])
        self.assertEqual(value, 22.07)
        self.assertIn("Trend Desk 22.1% of capital", head)
        head, value = concentration([{"name": "Trend Desk"}])
        self.assertIsNone(value)
        self.assertIn("weight not read", head)


if __name__ == "__main__":
    unittest.main()
