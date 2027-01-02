#!/usr/bin/env python3
"""ops 7178 - REHEARSAL of stand-in 1.4.0 (aws/shared/massive_standin.py as it is in the repo), on the runner, over the
live bucket, beside Massive's own answers while Massive still answers.

What 1.4.0 mends (found by ops 7177): a ticker's own price-bank file is refreshed when its turn comes, so its newest
row could be a session old - and the stand-in handed that out as the previous close.  The sessions a ticker's file has
not caught up with are now taken from the whole-market day files; a stock's previous close is stamped where Massive
stamps it (04:00 New York).

READ-ONLY.  No function is invoked, nothing is written.  Massive is asked 36 small questions (key from SSM, a header).

  1. the previous close of 28 names: ours beside Massive's - the same session, the same close, the same stamp?
  2. the last ten days of 8 names: every completed session there, the same closes?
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
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7178_standin_newest_sessions_rehearsal"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
PREV = ["AAPL", "MSFT", "NVDA", "AMZN", "GOOGL", "META", "TSLA", "BRK.B", "JPM", "XOM", "KO", "SPY", "QQQ", "IWM", "PLTR", "GLD",
        "AVGO", "LLY", "V", "UNH", "COST", "WMT", "NFLX", "AMD", "HIMS", "SOFI", "TLT", "XLE"]
RANGE = ["MSFT", "GOOGL", "META", "JPM", "KO", "IWM", "GLD", "AAPL"]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    import massive_standin as MS
    ssm = boto3.client("ssm", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def say(text, limit=1700):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1600])
            if not ok:
                fails.append(text)
            return ok

        now = datetime.now(timezone.utc)
        r.heading("7178 - stand-in %s: a ticker's newest sessions and the previous close's stamp (read-only), %s" % (MS.VERSION, now.isoformat(timespec="minutes")))
        check(MS.VERSION == "1.4.0", "the module on the runner is stand-in %s" % MS.VERSION)
        key = ssm.get_parameter(Name="/justhodl/massive-api-key", WithDecryption=True)["Parameter"]["Value"]
        asked = {"n": 0}

        def massive(url):
            time.sleep(1.3)
            asked["n"] += 1
            req = urllib.request.Request(url, headers={"Authorization": "Bearer " + key, "User-Agent": "JustHodl-ops/1.0"})
            for attempt in (1, 2):
                try:
                    with urllib.request.urlopen(req, timeout=30) as resp:
                        return json.loads(resp.read()), None
                except urllib.error.HTTPError as e:
                    if e.code == 429 and attempt == 1:
                        time.sleep(20)
                        continue
                    return None, "HTTP %s" % e.code
                except Exception as e:  # noqa: BLE001
                    return None, type(e).__name__

        def ours(url):
            raw = MS.stand_in(url, datetime.now(timezone.utc))
            return json.loads(raw) if raw else None

        base = "https://api.polygon.io"
        near = lambda a, b, tol: a is not None and b is not None and abs(a - b) <= tol * max(abs(a), abs(b), 1e-9)      # noqa: E731

        r.section("1. the previous close of %d names" % len(PREV))
        same = compared = filled = 0
        for t in PREV:
            url = "%s/v2/aggs/ticker/%s/prev?adjusted=true" % (base, t)
            mine = ours(url)
            theirs, err = massive(url)
            a = ((theirs or {}).get("results") or [None])[0]
            b = ((mine or {}).get("results") or [None])[0]
            if a is None:
                say("   %-6s Massive: %s | ours: %s" % (t, err or "no bar", b and b.get("c")))
                continue
            compared += 1
            src = (mine or {}).get("stand_in", {}).get("source")
            filled += "day-files" in str(src)
            ok = b is not None and near(b.get("c"), a.get("c"), 0.001) and near(b.get("o"), a.get("o"), 0.002) and b.get("t") == a.get("t")
            same += ok
            if not ok or "day-files" in str(src):
                say("   %-6s close %s / %s | stamp %s | from %s%s" % (t, b and b.get("c"), a.get("c"), "same" if b and b.get("t") == a.get("t") else "%s / %s" % (b and b.get("t"), a.get("t")),
                                                                 src, "" if ok else "   <-- DIFFERENT"))
        say("%d of %d previous closes equal Massive's (close 0.1%%, open 0.2%%, the same stamp); %d were caught up from the whole-market day file" % (same, compared, filled))
        check(compared >= 24 and same == compared, "every previous close is Massive's own session, close and stamp")

        r.section("2. the last ten days of %d names" % len(RANGE))
        frm, to = (now - timedelta(days=10)).date().isoformat(), now.date().isoformat()
        whole = 0
        for t in RANGE:
            url = "%s/v2/aggs/ticker/%s/range/1/day/%s/%s?adjusted=true&sort=asc&limit=50" % (base, t, frm, to)
            mine = ours(url)
            theirs, err = massive(url)
            A = {x["t"]: x for x in (theirs or {}).get("results") or []}
            B = {x["t"]: x for x in (mine or {}).get("results") or []}
            done = sorted(A)[:-1] if A else []                         # Massive's newest bar is today's, still moving
            missing = [datetime.fromtimestamp(k / 1000, tz=timezone.utc).strftime("%m-%d") for k in done if k not in B]
            off = [datetime.fromtimestamp(k / 1000, tz=timezone.utc).strftime("%m-%d") for k in done if k in B and not near(B[k]["c"], A[k]["c"], 0.001)]
            ok = bool(done) and not missing and not off
            whole += ok
            say("   %-6s Massive's completed sessions %d | missing in ours %s | another close %s | from %s%s" % (
                t, len(done), missing, off, (mine or {}).get("stand_in", {}).get("source"), "" if ok else "   <-- DIFFERENT"))
        check(whole == len(RANGE), "every completed session of the last ten days is there with Massive's close, on %d of %d names" % (whole, len(RANGE)))
        say("Massive was asked %d small questions; no function was invoked; nothing was written" % asked["n"])
        (r.ok if not fails else r.fail)("clean" if not fails else "%d checks failed" % len(fails))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
