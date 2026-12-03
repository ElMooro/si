#!/usr/bin/env python3
"""ops 7188 - READ-ONLY look: where the warehouse's daily closes and Massive's part for the four stocks ops 7187 named
(FDX, CMCSA, HON, BRK.B) - on which dates, by how much, and whether it is a step (an adjustment one side makes and the
other does not) or noise.  Massive: 4 questions.  Nothing is written; no function is invoked.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import re
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7188_adjustment_difference_look"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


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
    with report(NAME) as r:
        say = lambda t: r.log(clean(t)[:1700])      # noqa: E731
        now = datetime.now(timezone.utc)
        r.heading("7188 - where the warehouse's closes and Massive's part (read-only), %s" % now.isoformat(timespec="minutes"))
        key = ssm.get_parameter(Name="/justhodl/massive-api-key", WithDecryption=True)["Parameter"]["Value"]
        end = (now - timedelta(days=2)).date()
        start = end - timedelta(days=400)
        day = lambda ms: datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")      # noqa: E731
        for sym in ("FDX", "CMCSA", "HON", "BRK.B"):
            r.section(sym)
            url = "https://api.polygon.io/v2/aggs/ticker/%s/range/1/day/%s/%s?adjusted=true&sort=asc&limit=50000" % (sym, start, end)
            with urllib.request.urlopen(urllib.request.Request(url, headers={"Authorization": "Bearer " + key, "User-Agent": "JustHodl-ops/1.0"}), timeout=40) as resp:
                theirs = {day(b["t"] + 6 * 3600 * 1000): b["c"] for b in json.loads(resp.read()).get("results") or []}
            body = MS.stand_in(url)
            ours = {day(b["t"] + 6 * 3600 * 1000): b["c"] for b in (json.loads(body).get("results") if body else [])}
            both = sorted(set(theirs) & set(ours))
            say("Massive %d sessions, the warehouse %d, both %d (%s .. %s); files: %s" % (len(theirs), len(ours), len(both), both[0] if both else "-", both[-1] if both else "-",
                                                                                   (json.loads(body).get("stand_in") or {}).get("source") if body else "-"))
            if not both:
                continue
            ratio = [(d, ours[d] / theirs[d]) for d in both if theirs[d]]
            steps, prev = [], ratio[0][1]
            for d, x in ratio[1:]:
                if abs(x / prev - 1) > 0.004:
                    steps.append("%s: warehouse/Massive %.4f -> %.4f" % (d, prev, x))
                prev = x
            say("warehouse close over Massive close: first %.4f (%s: %s / %s), last %.4f (%s: %s / %s), least %.4f, most %.4f" % (
                ratio[0][1], ratio[0][0], ours[ratio[0][0]], theirs[ratio[0][0]], ratio[-1][1], ratio[-1][0], ours[ratio[-1][0]], theirs[ratio[-1][0]], min(x for _, x in ratio), max(x for _, x in ratio)))
            say("steps of more than 0.4%% in that ratio (%d): %s" % (len(steps), steps[:8]))
            apart = [d for d, x in ratio if abs(x - 1) > 0.001]
            say("sessions more than 0.1%% apart: %d of %d; the newest five: %s" % (len(apart), len(ratio), [(d, ours[d], theirs[d]) for d in apart[-5:]]))
            try:
                sp = MS._object(MS.SHELF_ROOT + "splits/%s.json.gz" % sym)
                say("splits the shelf keeps for it: %s" % (json.dumps(sp, default=str)[:300] if sp else "none"))
            except Exception as e:                  # noqa: BLE001
                say("the shelf's splits could not be read (%s)" % type(e).__name__)
        r.ok("read")
    return 0


if __name__ == "__main__":
    sys.exit(main())
