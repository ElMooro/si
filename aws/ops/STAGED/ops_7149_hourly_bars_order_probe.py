#!/usr/bin/env python3
"""ops 7149 - why the chart's 1h view ends in March 2025, and whether asking Massive newest-first mends it.

The Worker's /ohlc asks Massive for a window oldest-first with limit=50000.  Massive counts the limit in BASE bars
(minutes under an hour bar), so a long window of hour bars is cut - at the old end of the window, far from today.
READ-ONLY: four small questions to Massive with the key from SSM (a header, never in a logged URL); nothing is written.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import re
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7149_hourly_bars_order_probe"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/massive-api-key", WithDecryption=True)["Parameter"]["Value"]
    with report(NAME) as r:
        now = datetime.now(timezone.utc)
        r.heading("7149 - hour bars over a long window: oldest-first against newest-first (read-only), %s" % now.isoformat(timespec="minutes"))

        def ask(url):
            time.sleep(0.6)
            req = urllib.request.Request(url, headers={"Authorization": "Bearer " + key, "User-Agent": "JustHodl-ops/1.0"})
            try:
                with urllib.request.urlopen(req, timeout=40) as resp:
                    return json.loads(resp.read()), None
            except urllib.error.HTTPError as e:
                return None, "HTTP %s" % e.code
            except Exception as e:                           # noqa: BLE001
                return None, type(e).__name__

        def stamp(ms):
            return datetime.fromtimestamp(ms / 1000, timezone.utc).isoformat(timespec="minutes")

        seen = {}
        for label, ticker, mult, span, days in (("AAPL 1 hour, 730 days", "AAPL", 1, "hour", 730), ("AAPL 4 hours, 730 days", "AAPL", 4, "hour", 730),
                                                ("AAPL 30 minutes, 365 days", "AAPL", 30, "minute", 365), ("AAPL 5 minutes, 30 days", "AAPL", 5, "minute", 30)):
            a, b = (now - timedelta(days=days)).date().isoformat(), now.date().isoformat()
            for order in ("asc", "desc"):
                doc, err = ask("https://api.polygon.io/v2/aggs/ticker/%s/range/%d/%s/%s/%s?adjusted=true&sort=%s&limit=50000" % (ticker, mult, span, a, b, order))
                rows = (doc or {}).get("results") or []
                ts = [x["t"] for x in rows]
                seen[(label, order)] = ts
                r.log(clean("%s, %s: %s%d bars; first row %s, last row %s; oldest %s, newest %s; more pages: %s" % (
                    label, order, "[%s] " % err if err else "", len(rows), stamp(ts[0]) if ts else None, stamp(ts[-1]) if ts else None,
                    stamp(min(ts)) if ts else None, stamp(max(ts)) if ts else None, bool((doc or {}).get("next_url"))))[:900])
            up, down = seen[(label, "asc")], seen[(label, "desc")]
            if up and down:
                age_up, age_down = (now.timestamp() - max(up) / 1000) / 86400, (now.timestamp() - max(down) / 1000) / 86400
                same = sorted(up) == sorted(down)
                r.log("   %s: oldest-first ends %.0f days ago, newest-first ends %.1f days ago; the same bars both ways: %s; newest-first turned round is in time order: %s" % (
                    label, age_up, age_down, same, list(reversed(down)) == sorted(down)))
        long_up, long_down = seen.get(("AAPL 1 hour, 730 days", "asc")) or [0], seen.get(("AAPL 1 hour, 730 days", "desc")) or [0]
        cut = (now.timestamp() - max(long_up) / 1000) / 86400 > 30
        mended = (now.timestamp() - max(long_down) / 1000) / 86400 < 5
        (r.ok if cut else r.log)("the defect is %s: the 1h window asked oldest-first ends %.0f days ago" % ("there" if cut else "not there", (now.timestamp() - max(long_up) / 1000) / 86400))
        (r.ok if mended else r.fail)("asked newest-first the same window ends %.1f days ago (%d bars)" % ((now.timestamp() - max(long_down) / 1000) / 86400, len(long_down)))
        short_up, short_down = seen.get(("AAPL 5 minutes, 30 days", "asc")) or [], seen.get(("AAPL 5 minutes, 30 days", "desc")) or []
        (r.ok if short_up and sorted(short_up) == sorted(short_down) else r.fail)("a window that fits is the same bars either way (%d and %d)" % (len(short_up), len(short_down)))
        if not mended:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
