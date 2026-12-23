"""Our engines say who they are to our own addresses, and to nobody else (Khalid, 2026-12-23: "Yes, add a sign-in")."""
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "aws", "shared"))
import jh_pass  # noqa: E402


def test_only_our_own_addresses_are_told():
    kept, jh_pass._secret = jh_pass._secret, "a-test-secret"
    try:
        engine = sorted(e for e in jh_pass.ENGINES if len(e) == 32)[0]
        for url in ("https://justhodl.ai/data/a.json", "https://api.justhodl.ai/", "https://justhodl-data-proxy.raafouis.workers.dev/quotes?x=1",
                    "https://%s.lambda-url.us-east-1.on.aws/" % engine, "https://i5msak7bhk.execute-api.us-east-1.amazonaws.com/prod/crypto"):
            assert jh_pass.headers(url) == {"X-JH-Pass": jh_pass.value("pass")}, url
        assert jh_pass.headers("https://justhodl-dashboard-live.s3.amazonaws.com/a.json") == {"Referer": jh_pass.value("bucket")}
        for url in ("https://justhodl.ai.evil.example/", "http://justhodl.ai/", "https://%s.lambda-url.us-east-1.on.aws/" % ("a" * 32), "https://%s.lambda-url.us-east-1.on.aws.evil.example/" % engine,
                    "https://api.stlouisfed.org/fred?x=https://justhodl.ai/", "https://justhodl-dashboard-live.s3.amazonaws.com.evil.example/", "", None):
            assert jh_pass.headers(url) == {}, url
    finally:
        jh_pass._secret = kept
