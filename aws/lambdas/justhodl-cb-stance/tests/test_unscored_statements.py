"""A July score must not read as December's stance, and past scores fill the history."""
import io, json, os, sys, pathlib
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
R = pathlib.Path(__file__).resolve().parents[4]
sys.path[:0] = [str(R / "aws/lambdas/justhodl-cb-stance/source"), str(R / "aws/shared")]
import lambda_function as L


class S3:
    def __init__(self, docs): self.docs = dict(docs); self.put = {}
    def get_object(self, Bucket, Key):
        if Key not in self.docs: raise KeyError(Key)
        return {"Body": io.BytesIO(json.dumps(self.docs[Key]).encode())}
    def put_object(self, **k): self.put[k["Key"]] = json.loads(k["Body"])


def item(d): return ("<item><title>Federal Reserve issues FOMC statement</title><link>https://www.federalreserve.gov/newsevents/"
                     "pressreleases/monetary%sa.htm</link><pubDate>x</pubDate></item>" % d)


def score(v): return {"title": "t", "url": "u", "score": {"hawkish_score": v, "policy_action": "HOLD"}}


def run(monkeypatch, feed, cached):
    s3 = S3({**{L.cache_key_for(d): score(v) for d, v in cached.items()},
             L.CALENDAR_KEY: {"calendar": {"meetings": [{"end_date": x} for x in ("2026-04-29", "2026-06-17", "2026-07-29", "2026-12-09")]}}})
    monkeypatch.setattr(L, "s3", s3)
    monkeypatch.setattr(L, "http_get", lambda url, **k: "".join(item(d) for d in feed) if "press_monetary" in url else "x" * 10)
    sent = []; monkeypatch.setattr(L, "send_telegram", lambda t: sent.append(t))
    assert L.lambda_handler({}, None)["statusCode"] == 200
    return s3.put[L.OUTPUT_KEY]["fed"], sent


def test_newer_statement_without_a_score_means_no_reading(monkeypatch):
    fed, sent = run(monkeypatch, ["20261209", "20260729"], {"20260729": 25, "20260617": 10, "20260429": 15})
    assert fed["regime"] == "UNKNOWN" and fed["regime_signal"].startswith("No reading: 1 newer statement (latest Dec 9, 2026)")
    assert fed["delta_hawkish_score"] is None and fed["last_scored_delta"] == 15 and fed["shift_classification"] == "NO_READING"
    assert [r["date"] for r in fed["recent_statements"]] == ["20260729", "20260617", "20260429"] and not sent


def test_scored_newest_keeps_the_verdict(monkeypatch):
    fed, _ = run(monkeypatch, ["20260729"], {"20260729": 25, "20260617": 10})
    assert fed["regime"] == "MILD_HAWKISH" and fed["delta_hawkish_score"] == 15 and fed["statements_not_scored"] == []
