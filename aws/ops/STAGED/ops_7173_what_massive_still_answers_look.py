#!/usr/bin/env python3
"""ops 7173 - the endpoint families engines still ask Massive for and the warehouse does not answer: which of them does
Massive answer TODAY on this plan?  READ-ONLY.  One small question per family (key from SSM, sent as a header, never in
a logged address), then the age of the documents the engines behind them publish.  No function is invoked.

A family Massive already refuses is not something the cancellation takes away.
"""
from datetime import datetime, timezone
from pathlib import Path
import json
import re
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7173_what_massive_still_answers_look"
BUCKET = "justhodl-dashboard-live"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
FAMILIES = [
    ("news", "/v2/reference/news?limit=1", "deal-scanner (one leg), financial-secretary, narrative-density-tracker, stock-analyzer"),
    ("news for one ticker", "/v2/reference/news?ticker=AAPL&limit=1", "the same"),
    ("Benzinga earnings", "/benzinga/v1/earnings?limit=1", "benzinga-earnings, estimate-revisions, earnings-tracker (aws/shared/benzinga.py)"),
    ("Benzinga ratings", "/benzinga/v1/ratings?limit=1", "aws/shared/benzinga.py"),
    ("Benzinga guidance", "/benzinga/v1/guidance?limit=1", "aws/shared/benzinga.py"),
    ("financial statements", "/vX/reference/financials?ticker=AAPL&limit=1", "financial-secretary"),
    ("IPO calendar", "/vX/reference/ipos?limit=1", "financial-secretary"),
    ("ETF Global constituents", "/etf-global/v1/constituents?limit=1", "the ETF lane"),
    ("ETF Global fund flows", "/etf-global/v1/fund-flows?limit=1", "the ETF lane"),
    ("quotes (bid and ask)", "/v3/quotes/AAPL?limit=1", "liquidity-profile"),
    ("the one-call snapshot", "/v3/snapshot?ticker.any_of=AAPL&limit=1", "trade-ticket-monitor"),
    ("an index's bars", "/v2/aggs/ticker/I:SPX/prev", "several"),
    ("option contracts", "/v3/reference/options/contracts?underlying_ticker=AAPL&limit=1", "the options engines (set aside)"),
    ("an option chain", "/v3/snapshot/options/AAPL?limit=1", "the options engines (set aside)"),
]
DOCS = ["data/benzinga-earnings.json", "data/benzinga-earnings-calendar.json", "data/estimate-revisions.json", "data/narrative-density.json",
        "data/earnings-tracker.json", "data/tape-reader.json", "data/accumulation-radar.json", "data/warm/us-equities-daily/latest-summary.json",
        "data/symbol-dictionary.json", "data/liquidity-inflection.json", "data/katlin.json"]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    ssm = boto3.client("ssm", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        now = datetime.now(timezone.utc)
        r.heading("7173 - what Massive still answers that the warehouse does not, %s (read-only)" % now.isoformat(timespec="minutes"))
        key = ssm.get_parameter(Name="/justhodl/massive-api-key", WithDecryption=True)["Parameter"]["Value"]
        r.section("1. one small question per family")
        answered, refused = [], []
        for label, path, who in FAMILIES:
            time.sleep(1.3)
            req = urllib.request.Request("https://api.polygon.io" + path, headers={"Authorization": "Bearer " + key, "User-Agent": "JustHodl-ops/1.0"})
            try:
                with urllib.request.urlopen(req, timeout=30) as resp:
                    d = json.loads(resp.read())
                res = d.get("results")
                n = len(res) if isinstance(res, list) else (1 if res else 0)
                answered.append(label)
                r.log(clean("   %-26s ANSWERS (HTTP 200, %d row%s)   asked by: %s" % (label, n, "" if n == 1 else "s", who)))
            except urllib.error.HTTPError as e:
                try:
                    body = json.loads(e.read() or b"{}")
                except Exception:  # noqa: BLE001
                    body = {}
                if e.code in (401, 402, 403):
                    refused.append(label)
                r.log(clean("   %-26s HTTP %s %s   asked by: %s" % (label, e.code, str(body.get("status") or "")[:30], who)))
            except Exception as e:  # noqa: BLE001
                r.log(clean("   %-26s %s   asked by: %s" % (label, type(e).__name__, who)))
        r.log("answered today: %s" % ", ".join(answered))
        r.log("refused today (the plan does not carry it - the cancellation takes nothing away here): %s" % ", ".join(refused))
        r.section("2. the documents behind them")
        for k in DOCS:
            try:
                h = s3.head_object(Bucket=BUCKET, Key=k)
                age = (now - h["LastModified"]).total_seconds() / 3600
                note = ""
                if h["ContentLength"] < 3_000_000:
                    try:
                        d = json.loads(s3.get_object(Bucket=BUCKET, Key=k)["Body"].read())
                        if isinstance(d, dict):
                            bits = {f: d.get(f) for f in ("source", "provider", "data_source", "status", "degraded", "generated_at", "n", "count") if d.get(f) is not None}
                            note = clean(json.dumps(bits, default=str))[:260]
                    except Exception:  # noqa: BLE001
                        note = "(not read)"
                r.log("   %-52s written %5.1f h ago, %7d bytes  %s" % (k, age, h["ContentLength"], note))
            except Exception as e:  # noqa: BLE001
                r.log("   %-52s %s" % (k, type(e).__name__))
        r.kv(answered=len(answered), refused=len(refused), asked=len(FAMILIES))
        r.ok("looked")
    return 0


if __name__ == "__main__":
    sys.exit(main())
