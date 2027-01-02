#!/usr/bin/env python3
"""ops 7185 - READ-ONLY: the shape of two folders the FMP bank already keeps (data/warm/fmp/ipos-calendar/ and
historical-chart-1min/) and of Massive's IPO calendar answer, so the stand-in can answer the IPO calendar from the
warehouse in Massive's own shape.  Names, counts, field names and two rows of public market data are printed.
Massive: 2 questions.  Nothing is written; no function is invoked.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import re
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7185_ipo_and_minute_folders_shape"
BUCKET = "justhodl-dashboard-live"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    ssm = boto3.client("ssm", region_name="us-east-1")
    with report(NAME) as r:
        say = lambda t: r.log(clean(t)[:1700])      # noqa: E731
        r.heading("7185 - the IPO and one-minute folders of the FMP bank, and Massive's IPO answer (read-only), %s" % datetime.now(timezone.utc).isoformat(timespec="minutes"))
        for folder in ("ipos-calendar", "historical-chart-1min", "ipos-disclosure", "ipos-prospectus"):
            r.section("data/warm/fmp/%s/" % folder)
            keys, token = [], None
            while len(keys) < 30000:
                kw = dict(Bucket=BUCKET, Prefix="data/warm/fmp/%s/" % folder)
                if token:
                    kw["ContinuationToken"] = token
                page = s3.list_objects_v2(**kw)
                keys += [(o["Key"], o["Size"], o["LastModified"]) for o in page.get("Contents", [])]
                token = page.get("NextContinuationToken")
                if not token:
                    break
            if not keys:
                say("empty")
                continue
            newest = max(keys, key=lambda k: k[2])
            say("%d objects, %.1f MB; first %s; last %s; newest written %s at %s" % (len(keys), sum(k[1] for k in keys) / 1e6, keys[0][0].split("/", 3)[-1], keys[-1][0].split("/", 3)[-1],
                                                                                newest[0].split("/", 3)[-1], newest[2].strftime("%Y-%m-%d %H:%M")))
            say("the ten newest by name: %s" % [k[0].split("/", 3)[-1] for k in sorted(keys)[-10:]])
            if folder in ("ipos-calendar", "historical-chart-1min"):
                raw = s3.get_object(Bucket=BUCKET, Key=newest[0])["Body"].read()
                if raw[:2] == b"\x1f\x8b":
                    raw = gzip.decompress(raw)
                try:
                    doc = json.loads(raw)
                except Exception as e:              # noqa: BLE001
                    say("the newest could not be parsed (%s)" % type(e).__name__)
                    continue
                if isinstance(doc, dict):
                    say("a document with fields %s" % sorted(doc.keys())[:20])
                    rows = next((v for v in doc.values() if isinstance(v, list) and v), [])
                else:
                    rows = doc
                say("rows %d; fields %s" % (len(rows), sorted(rows[0].keys()) if rows and isinstance(rows[0], dict) else type(rows[0]).__name__ if rows else "-"))
                say("two rows: %s" % json.dumps(rows[:2], default=str)[:700])

        r.section("Massive's IPO calendar")
        key = ssm.get_parameter(Name="/justhodl/massive-api-key", WithDecryption=True)["Parameter"]["Value"]
        for path in ("/vX/reference/ipos?limit=3&order=desc&sort=listing_date", "/vX/reference/ipos?limit=1000&listing_date.gte=2026-11-01&order=asc&sort=listing_date"):
            try:
                with urllib.request.urlopen(urllib.request.Request("https://api.polygon.io" + path, headers={"Authorization": "Bearer " + key, "User-Agent": "JustHodl-ops/1.0"}), timeout=40) as resp:
                    d = json.loads(resp.read())
            except urllib.error.HTTPError as e:
                say("%s -> HTTP %s" % (path.split("?")[0], e.code))
                continue
            rows = d.get("results") or []
            say("%s -> %d rows; envelope fields %s; row fields %s" % (path, len(rows), sorted(d.keys()), sorted({k for x in rows for k in x})))
            say("   statuses %s" % sorted({str(x.get("ipo_status")) for x in rows}))
            for x in rows[:2]:
                keep = {k: v for k, v in x.items() if k not in ("isin", "us_code", "cusip", "figi", "cik")}
                say("   a row (identifiers left out): %s" % json.dumps(keep)[:600])
        r.ok("read")
    return 0


if __name__ == "__main__":
    sys.exit(main())
