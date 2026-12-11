#!/usr/bin/env python3
"""ops 7408 - news sentiment fix: back up, then run justhodl-news-sentiment v3 live and prove it scores articles.

Khalid, 2026-12-11 05:48 UTC: "Fix it" (the news sentiment engine scored none of its last 500 articles, because its
AI scoring step failed every time). Cause: the standing no-paid-AI policy shim blocks the paid AI host and returns empty
text, so every scoring batch failed to parse. v3 (commit 07df7502) scores the same real FMP headlines with a fixed
finance word list (headline_tone.py).

A. Backup to the private bucket: the current sentiment/data.json, the function's settings and its deployed package.
B. Wait until the deployed package holds headline_tone.py (the v3 deploy).
C. Invoke once with {"force": true} (the engine's own job: it rewrites sentiment/data.json).
D. Read sentiment/data.json back: method, stocks with news, stocks scored, headlines scored, signal counts, samples.
E. The page route https://api.justhodl.ai/agent/sentiment answers.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import io
import json
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
REGION, ACCOUNT = "us-east-1", "857687956942"
PRIVATE, LIVE = "justhodl-ops-private-%s" % ACCOUNT, "justhodl-dashboard-live"
FN, KEY = "justhodl-news-sentiment", "sentiment/data.json"
STAMP = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
BACKUP = "backups/news-sentiment-v3-2026-12-11/%s/" % STAMP


def fetch(url, timeout=60, origin=None):
    headers = {"User-Agent": "JustHodl-ops/7408"}
    if origin:
        headers["Origin"] = origin
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.status, resp.read()


def summarize(doc):
    return ("generated_at=%s model=%s count=%s stocks_with_news=%s stocks_scored=%s headlines_scored=%s "
            "bullish=%s bearish=%s neutral=%s elapsed=%s" % (
                doc.get("generated_at"), doc.get("model"), doc.get("count"), doc.get("stocks_with_news"),
                doc.get("stocks_scored"), doc.get("headlines_scored"), doc.get("bullish_count"),
                doc.get("bearish_count"), doc.get("neutral_count"), doc.get("elapsed_seconds")))


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    cfg = Config(retries={"max_attempts": 6, "mode": "standard"}, read_timeout=660, connect_timeout=10)
    lam = boto3.client("lambda", region_name=REGION, config=cfg)
    s3 = boto3.client("s3", region_name=REGION, config=cfg)
    fails = []
    with report("ops_7408_news_sentiment_live_check") as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7408 - news sentiment v3: backup, live run, proof of scored articles")

        r.section("A. Backup")
        before = s3.get_object(Bucket=LIVE, Key=KEY)
        raw = before["Body"].read()
        s3.put_object(Bucket=PRIVATE, Key=BACKUP + "sentiment-data.json", Body=raw, ContentType="application/json")
        old = json.loads(raw)
        r.log("before (last_modified %s): %s" % (before["LastModified"].isoformat(), summarize(old)))
        fn = lam.get_function(FunctionName=FN)
        s3.put_object(Bucket=PRIVATE, Key=BACKUP + "function-configuration.json",
                      Body=json.dumps(fn["Configuration"], default=str, indent=1).encode(), ContentType="application/json")
        _, pkg = fetch(fn["Code"]["Location"], 120)
        s3.put_object(Bucket=PRIVATE, Key=BACKUP + "deployed-package.zip", Body=pkg)
        check(True, "backed up to s3://%s/%s (sentiment-data.json, function-configuration.json, deployed-package.zip)" % (PRIVATE, BACKUP))

        r.section("B. Deployed package is v3")
        names = []
        for attempt in range(30):
            fn = lam.get_function(FunctionName=FN)
            _, pkg = fetch(fn["Code"]["Location"], 120)
            zf = zipfile.ZipFile(io.BytesIO(pkg))
            names = zf.namelist()
            if "headline_tone.py" in names and b"from_firm" in zf.read("headline_tone.py"):
                break
            r.log("  attempt %d: headline_tone.py not deployed yet (last_modified %s); waiting 20s" % (
                attempt + 1, fn["Configuration"].get("LastModified")))
            time.sleep(20)
        if not check("headline_tone.py" in names and b"from_firm" in zipfile.ZipFile(io.BytesIO(pkg)).read("headline_tone.py"), "deployed package holds headline_tone.py (last_modified %s, sha %s)" % (
                fn["Configuration"].get("LastModified"), fn["Configuration"].get("CodeSha256"))):
            return 1
        src = zipfile.ZipFile(io.BytesIO(pkg)).read("lambda_function.py").decode()
        check("api.anthropic.com" not in src and "score_headlines" in src, "deployed engine makes no AI call and uses score_headlines")

        r.section("C. Live run")
        t0 = time.time()
        resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", LogType="Tail",
                          Payload=json.dumps({"force": True}).encode())
        body = resp["Payload"].read().decode("utf-8", "replace")
        r.log("invoke %.0fs status=%s function_error=%s body=%s" % (
            time.time() - t0, resp.get("StatusCode"), resp.get("FunctionError"), body[:800]))
        for line in base64.b64decode(resp.get("LogResult") or b"").decode("utf-8", "replace").splitlines()[-20:]:
            if line.strip() and not line.startswith(("START", "END", "REPORT")):
                r.log("   log: %s" % line.strip()[:220])
        check(not resp.get("FunctionError"), "engine ran without a function error")

        r.section("D. Output read back")
        after = s3.get_object(Bucket=LIVE, Key=KEY)
        doc = json.loads(after["Body"].read())
        r.log("after (last_modified %s): %s" % (after["LastModified"].isoformat(), summarize(doc)))
        r.log("method: %s" % json.dumps(doc.get("method")))
        fresh = after["LastModified"].timestamp() > time.time() - 900
        check(fresh, "sentiment/data.json was rewritten by this run")
        check(doc.get("model") == "finance-headline-lexicon-v1", "output names the word-list method")
        scored = doc.get("stocks_scored") or 0
        with_news = doc.get("stocks_with_news") or 0
        check(scored > 0 and scored == with_news, "every stock with headlines was scored: %s of %s (before: %s)" % (
            scored, with_news, old.get("stocks_scored")))
        check((doc.get("headlines_scored") or 0) > 0, "headlines scored: %s" % doc.get("headlines_scored"))
        rows = doc.get("sentiment") or []
        nonzero = [x for x in rows if x.get("hasNews") and x.get("sentimentScore")]
        check(len(nonzero) > 0, "stocks with a non-zero score: %d" % len(nonzero))
        check(all(-1 <= (x.get("sentimentScore") or 0) <= 1 for x in rows), "all scores within -1..1")
        r.log("law-firm notices seen: %d, in %d stocks" % (
            sum(x.get("lawFirmNotices") or 0 for x in rows), sum(1 for x in rows if x.get("lawFirmNotices"))))
        for x in rows:
            if x["symbol"] in ("FOX", "FOXA"):
                r.log("   %s %+.3f %s %s" % (x["symbol"], x.get("sentimentScore") or 0, x.get("sentimentSignal"), x.get("sentimentReason")))
        for sig in ("bullish", "bearish"):
            picks = sorted([x for x in rows if x.get("sentimentSignal") == sig],
                           key=lambda x: x.get("sentimentScore") or 0, reverse=(sig == "bullish"))[:6]
            for x in picks[:6]:
                r.log("   %s %-6s %+.3f  %s | %s" % (sig, x["symbol"], x["sentimentScore"], x.get("sentimentReason"),
                                                    (x.get("headlines") or [""])[0][:140]))

        r.section("E. Page route")
        try:
            status, raw = fetch("https://api.justhodl.ai/agent/sentiment", 120, origin="https://justhodl.ai")
            r.log("api.justhodl.ai/agent/sentiment -> %s %s" % (status, raw[:400].decode("utf-8", "replace")))
            check(status == 200, "page route answers 200")
        except Exception as exc:  # noqa: BLE001
            check(False, "page route error: %s" % exc)

        r.log("result: %s" % ("clean" if not fails else "%d failed" % len(fails)))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
