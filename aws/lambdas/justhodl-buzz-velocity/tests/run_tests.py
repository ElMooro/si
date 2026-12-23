"""What a source did not answer is unknown, never zero; a name nobody measured has no score. No network."""
import io
import json
import sys
import types
import unittest
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]
SRC = ROOT / "aws/lambdas/justhodl-buzz-velocity/source/lambda_function.py"
STORE, OUT = {}, {}


class S3:
    def get_object(self, Bucket=None, Key=None):
        return {"Body": io.BytesIO(json.dumps(STORE[Key]).encode())}

    def put_object(self, **k):
        OUT[k["Key"]] = json.loads(k["Body"])


def load(answers):
    """The engine with the web replaced by answers(url)."""
    OUT.clear()
    fakes = {"boto3": types.SimpleNamespace(client=lambda *_a, **_k: S3()),
             "_sentry_lite": types.SimpleNamespace(track_errors=lambda f: f),
             "managed_secret": types.SimpleNamespace(managed_secret=lambda *_a, **_k: "k"),
             "system_events": types.SimpleNamespace(publish_many=lambda *_a: None)}
    old = {k: sys.modules.get(k) for k in fakes}
    sys.modules.update(fakes)
    try:
        ns = {"__name__": "buzz"}
        exec(compile(SRC.read_text(encoding="utf-8"), "buzz", "exec"), ns)
    finally:
        for k, v in old.items():
            sys.modules.pop(k) if v is None else sys.modules.update({k: v})
    ns["time"] = types.SimpleNamespace(sleep=lambda _s: None)
    ns["MEME_CANDIDATES"] = []
    ns["asked"] = []

    def get(url, headers=None, timeout=None):
        ns["asked"].append(url)
        return answers(url)
    ns["_get_json"] = get
    return ns


ROWS = [{"symbol": "META", "companyName": "Meta Platforms, Inc."}, {"symbol": "AAPL", "companyName": "Apple Inc."},
        {"symbol": "VTSAX", "companyName": "Vanguard Index"}, {"symbol": "QQQ", "companyName": "Invesco", "isEtf": True}]


class Buzz(unittest.TestCase):
    def setUp(self):
        STORE.clear()
        STORE["data/retail-sentiment.json"] = {
            "collection": {"completed_at": datetime.now(timezone.utc).isoformat()},
            "communities": {"all-stocks": {"rows": [{"symbol": "AAPL", "mentions": 20, "mentions_24h_ago": 10}, {"symbol": "ZZZ", "mentions": 9}]}}}

    def web(self, news):
        def answers(url):
            if "company-screener" in url:
                return ROWS
            if "reddit.com" in url:
                return {"_err": "HTTP Error 403"}
            if "newsapi" in url:
                return news(url)
            return [{"close": 100.0}] * 9
        return answers

    def test_refused_is_no_reading(self):
        n = load(self.web(lambda _u: {"status": "error", "code": "rateLimited"}))
        n["handler"]({}, None)
        d = OUT["data/buzz-velocity.json"]
        self.assertEqual((d["status"], d["all_results"], d["no_reading"]), ("NO_READING", [], ["META", "AAPL"]))
        self.assertEqual(sum("reddit.com" in u for u in n["asked"]), n["GIVE_UP_AFTER"])
        self.assertTrue(d["sources"]["reddit"]["stopped_asking"])
        self.assertEqual(d["reddit_today"]["rows"], [{"ticker": "AAPL", "mentions": 20, "day_before": 10}])

    def test_news_alone_scores_and_half_an_answer_is_no_surge(self):
        seen = []

        def news(url):
            seen.append(url)
            if "Meta+Platforms" in url:           # the week answered, the month refused: 5.0 "from zero" before
                return {"status": "ok", "totalResults": 32, "articles": []} if sum("Meta+Platforms" in u for u in seen) == 1 else {"status": "error"}
            return {"status": "ok", "totalResults": 70 if sum("AAPL" in u for u in seen) == 1 else 150, "articles": []}
        n = load(self.web(news))
        n["handler"]({}, None)
        d = OUT["data/buzz-velocity.json"]
        self.assertEqual(d["no_reading"], ["META"])
        self.assertEqual([(r["ticker"], r["composite_velocity"], r["score"]) for r in d["all_results"]], [("AAPL", 2.0, 50.0)])
        self.assertIsNone(d["all_results"][0]["reddit_breakdown_7d"]["stocks"])
        self.assertNotIn("%22META%22", "".join(seen))


if __name__ == "__main__":
    unittest.main()
