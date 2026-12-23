"""Speeches the AI could not read are listed, and the Fed is not called neutral without a single score."""
import importlib.util
import json
import sys
import types
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

SRC = Path(__file__).resolve().parents[1] / "source/lambda_function.py"


def run(entries, state, answer=None):
    out = {}
    s3 = types.SimpleNamespace(put_object=lambda **k: out.update({k["Key"]: json.loads(k["Body"])}))
    with patch.dict(sys.modules, {"boto3": types.SimpleNamespace(client=lambda *a, **k: s3), "anthropic_shim": types.SimpleNamespace()}):
        spec = importlib.util.spec_from_file_location("fed_speak", SRC)
        m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(m)
        with patch.object(m, "fetch_rss", return_value=entries), patch.object(m, "load_state", return_value=state), \
                patch.object(m, "call_claude_classify", return_value=answer), patch.object(m.time, "sleep"):
            m.lambda_handler({}, None)
    return m, out["data/fed-speak.json"]


def speech():
    when = datetime.now(timezone.utc) - timedelta(days=3)
    return {"title": "Barr, Bank Capital", "speaker": "Barr", "link": "https://www.federalreserve.gov/x.htm", "description": "", "pub_date": when.isoformat(), "pub_dt": when}


class T(unittest.TestCase):
    def test_reader_off(self):
        m, doc = run([speech()], {"by_link": {}})
        self.assertEqual(doc["aggregate"]["interpretation"], "NO READING")
        self.assertIsNone(doc["aggregate"]["avg_sentiment"])
        self.assertEqual((doc["n_speeches_30d"], doc["n_published_30d"], doc["n_unscored_30d"]), (0, 1, 1))
        self.assertEqual(doc["unscored"][0]["title"], "Barr, Bank Capital")
        self.assertEqual(m.extract_speaker_from_title("Bowman, A Coordinated Approach"), "Bowman")

    def test_reader_on(self):
        _, doc = run([speech()], {"by_link": {}}, {"sentiment_score": 4, "classification": "HAWKISH"})
        self.assertEqual(doc["aggregate"]["interpretation"], "FED LEANING HAWKISH")
        self.assertEqual((doc["n_speeches_30d"], doc["n_unscored_30d"]), (1, 0))


if __name__ == "__main__":
    unittest.main()
