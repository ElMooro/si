"""A refused key is replaced by the stored one; when both are refused the collector's own copies are read."""
import importlib.util
import io
import json
import os
import sys
import types
import unittest
import urllib.error
from pathlib import Path
from unittest.mock import patch

SRC = Path(__file__).resolve().parents[1] / "source/lambda_function.py"
FILES = {"data/warm/real-economy/eia_cushing.json": {"status": "OK", "series": [{"date": "2026-12-04", "value": 24491.0}, {"date": "2026-12-11", "value": 24234.0}]}}


def load(stored):
    s3 = types.SimpleNamespace(get_object=lambda Bucket, Key: {"Body": io.BytesIO(json.dumps(FILES[Key]).encode())})
    with patch.dict(sys.modules, {"boto3": types.SimpleNamespace(client=lambda *a, **k: s3), "managed_secret": types.SimpleNamespace(managed_secret=lambda *a: stored)}), \
            patch.dict(os.environ, {"EIA_API_KEY": "old"}):
        spec = importlib.util.spec_from_file_location("eia_agent", SRC)
        m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(m)
    return m


class T(unittest.TestCase):
    def test_stored_key_takes_over_once(self):
        m = load("new")
        asked = []

        def get(url, timeout=20):
            asked.append(url.rsplit("=", 1)[1])
            if asked[-1] == "old":
                raise urllib.error.HTTPError(url, 403, "Forbidden", {}, None)
            return json.dumps({"response": {"data": [{"period": "2026-12-11", "value": "5"}, {"period": "2026-12-04", "value": "4"}]}})
        with patch.object(m, "_get", side_effect=get):
            self.assertEqual(m.eia_v2("PET.WCESTUS1.W")["value"], 5.0)
            self.assertEqual(m.eia_v2("PET.WCRFPUS2.W")["read_from"], "EIA")
        self.assertEqual(asked, ["old", "new", "new"])

    def test_refused_everywhere(self):
        m = load("old")
        with patch.object(m, "_get", side_effect=urllib.error.HTTPError("u", 403, "Forbidden", {}, None)) as get:
            row = m.eia_v2("PET.W_EPC0_SAX_YCUOK_MBBL.W")
            self.assertEqual((row["period"], row["value"], row["chg"]), ("2026-12-11", 24234.0, -257.0))
            self.assertIn("eia_cushing", row["read_from"])
            self.assertIn("403", m.eia_v2("PET.WCESTUS1.W")["error"])
            self.assertEqual(get.call_count, 1)

    def test_the_eia_is_asked_without_a_browser_name(self):
        m, seen = load("new"), []

        class Answer(io.BytesIO):
            __enter__ = lambda self: self
            __exit__ = lambda self, *a: False
        with patch.object(m.urllib.request, "urlopen", side_effect=lambda req, timeout: seen.append(req.headers.get("User-agent")) or Answer(b"{}")):
            m._get("https://api.eia.gov/v2/seriesid/X")
            m._get("https://api.stlouisfed.org/fred/x")
        self.assertIsNone(seen[0])
        self.assertIn("JustHodl", seen[1])


if __name__ == "__main__":
    unittest.main()
