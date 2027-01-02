"""An error kept from an earlier packet must not sit beside a figure that was measured today."""
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]
sys.path[:0] = [str(Path(__file__).resolve().parents[1] / "source"), str(ROOT / "aws/shared")]
import asia_store as store


class T(unittest.TestCase):
    def field(self, status):
        row = {"key": "korea_exports", "latest_month": "2026-11", "level": 7e10, "unit": "USD", "status": status, "definition_status": "reviewed", "returned_rows": 900}
        out = store.projection({"methodology": {}, "korea_exports": {"error": "no observations"}}, {"korea_exports": {"label": "Korea"}}, {"series": {"X": row}}, "2026-12-23T14:00:00+00:00", {})
        return out["korea_exports"]

    def test_cleared_only_when_measured(self):
        self.assertNotIn("error", self.field("measured"))
        self.assertEqual(self.field("measured")["last_value"], 7e10)
        self.assertEqual(self.field("source_unavailable")["error"], "no observations")


if __name__ == "__main__":
    unittest.main()
