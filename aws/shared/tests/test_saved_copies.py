"""The board engines read the symbol directory's saved copy of a series no other route could read. No network."""
import hashlib
import sys
import types
import unittest
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws/shared"))
sys.modules.setdefault("boto3", types.SimpleNamespace(client=lambda *_a, **_k: None))
import blackswan_resolver as r  # noqa: E402


def key(sid):
    h = hashlib.sha1(sid.encode()).hexdigest()
    return "data/series-cache/%s/%s.json" % (h[:2], h)


class SavedCopies(unittest.TestCase):
    def setUp(self):
        self.old = r.s3_json

    def tearDown(self):
        r.s3_json = self.old

    def test_reads_only_the_same_symbol(self):
        obs = [[(date(2026, 12, 1) + timedelta(days=i)).isoformat(), 100.0 + i] for i in range(20)]
        docs = {key("ECONOMICS:USMCEC"): {"id": "ECONOMICS:USMCEC", "source": "bank", "obs": obs},
                key("tv:INDEX:MMTW"): {"id": "tv:INDEX:MMTW", "obs": obs},
                key("FTSE:SS03"): {"id": "FTSE:OTHER", "obs": obs},
                key("FTSE:WI01"): {"id": "FTSE:WI01", "obs": []}}
        r.s3_json = docs.get
        got = r.saved_copies(["ECONOMICS:USMCEC", "INDEX:MMTW", "FTSE:SS03", "FTSE:WI01", "FINRA:NONE"])
        self.assertEqual(set(got), {"ECONOMICS:USMCEC", "INDEX:MMTW"})
        self.assertEqual(got["ECONOMICS:USMCEC"]["series"][-1], {"date": "2026-12-20", "value": 119.0})
        self.assertIn("saved copy", got["INDEX:MMTW"]["via"])

    def test_both_boards_use_it(self):
        for name in ("top", "bottom"):
            text = (ROOT / ("aws/lambdas/justhodl-%s-signals/source/lambda_function.py" % name)).read_text()
            self.assertIn("_bsr.saved_copies(need)", text)
            page = (ROOT / (name + "-signals.html")).read_text()
            self.assertIn("x.stale?'OLD READING'", page)


if __name__ == "__main__":
    unittest.main()
