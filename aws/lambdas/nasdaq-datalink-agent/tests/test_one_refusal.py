"""One refusal from Nasdaq is enough for a run: the other series go to FRED at once, with the refusal named."""
import importlib.util
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[4]
SRC = Path(__file__).resolve().parents[1] / "source/lambda_function.py"
sys.path[:0] = [str(ROOT / "aws/shared")]


class T(unittest.TestCase):
    def test_one_refusal(self):
        fakes = {"managed_secret": types.SimpleNamespace(managed_secret=lambda *a: "k"), "api_auth": types.SimpleNamespace(authorize=lambda *a, **k: ({}, None)),
                 "ndl_limit": types.SimpleNamespace(acquire=lambda c: None, stop429=lambda *a: None, release=lambda c: None)}
        with patch.dict(sys.modules, fakes):
            spec = importlib.util.spec_from_file_location("ndl_agent", SRC)
            m = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(m)
            asked = []

            def get(url):
                asked.append("ndl" if "data.nasdaq.com" in url else "fred")
                if asked[-1] == "ndl":
                    raise m.ProviderError("PROVIDER_REQUEST_OR_JSON_FAILED")
                return {"observations": [{"date": "2026-12-01", "value": "2"}, {"date": "2026-11-01", "value": "1"}]}
            m.get_json = get
            with patch.object(m, "ThreadPoolExecutor", lambda max_workers: Serial()):
                out = m.build_snapshot()
        self.assertEqual((asked.count("ndl"), asked.count("fred")), (1, 21))
        self.assertEqual((out["metrics_ok"], out["metrics_err"], out["status"]), (21, 3, "PARTIAL"))
        self.assertEqual(out["categories"]["labor"]["FRED/ICSA"]["primary_provider_status"], {"error": "PROVIDER_REQUEST_OR_JSON_FAILED"})
        self.assertIsNone(m._RUN)


class Serial:
    def __enter__(self): return self
    def __exit__(self, *a): return False
    def map(self, fn, items): return [fn(x) for x in items]


if __name__ == "__main__":
    unittest.main()
