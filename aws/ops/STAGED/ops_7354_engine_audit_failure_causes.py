#!/usr/bin/env python3
"""ops 7354 - READ-ONLY: why the failing or silent engines of the 2026-12-11 audit (ops 7353) fail.

For each named engine: the newest three log streams (by last event), and in them the lines that name an exception,
a time-out, a refusal or a failure - scrubbed (no addresses, no long tokens, at most 160 characters), at most eight per
engine, newest last. Also the newest run's REPORT line (duration, memory used). Private engines are not in the list.

Nothing is written to AWS; no function is invoked.
"""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7354_engine_audit_failure_causes"
ENGINES = [
    # failing in the last 7 days (ops 7353)
    "justhodl-estimate-revisions", "justhodl-signal-genealogy", "justhodl-outcome-checker", "justhodl-data-census",
    "justhodl-campaign-scan", "justhodl-forensic-screen", "justhodl-stock-volatility", "justhodl-systemic-stress",
    "justhodl-port-cargo", "justhodl-esma-ratings", "justhodl-sector-rotation", "justhodl-credit-before-equity",
    "justhodl-cycle-clock", "justhodl-macro-nowcast", "bls-labor-agent", "justhodl-freight-pulse",
    # run on schedule but their document is old or absent
    "justhodl-dealer-gex", "justhodl-miss-detector", "justhodl-world-data", "justhodl-capital-inflows-countries",
    "justhodl-equity-ftd", "justhodl-sec-10kq", "treasury-api", "macro-financial-intelligence", "justhodl-symbology-master",
    "justhodl-fund-owners", "justhodl-liquidity-profile",
    # throttled
    "justhodl-equity-research",
]
PAT = re.compile(r"(Traceback|Error|Exception|Task timed out|refus|FAIL|failed|denied|429|403|402|401|timed out|exceed)", re.I)


def clean(s, n=160):
    s = re.sub(r"https?://\S+", "<url>", str(s))
    s = re.sub(r"[A-Za-z0-9_\-]{24,}", "<tok>", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s[:n]


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    logs = boto3.client("logs", region_name="us-east-1", config=Config(retries={"max_attempts": 8, "mode": "adaptive"}))

    def look(fn):
        out = []
        try:
            streams = logs.describe_log_streams(logGroupName="/aws/lambda/%s" % fn, orderBy="LastEventTime", descending=True, limit=3).get("logStreams") or []
        except Exception as e:  # noqa: BLE001
            return fn, ["log group unread: %s" % type(e).__name__]
        if not streams:
            return fn, ["no log streams (log retention ~14 days)"]
        hits, report_line, last = [], "", ""
        for st in reversed(streams):
            try:
                ev = logs.get_log_events(logGroupName="/aws/lambda/%s" % fn, logStreamName=st["logStreamName"], startFromHead=False, limit=400).get("events") or []
            except Exception as e:  # noqa: BLE001
                out.append("stream unread: %s" % type(e).__name__)
                continue
            for e in ev:
                m = e.get("message", "")
                if m.startswith("REPORT"):
                    report_line = clean(m.replace(st["logStreamName"], ""), 200)
                elif PAT.search(m) and not m.startswith(("START", "END", "INIT_START")):
                    hits.append(clean(m))
            last = str(st.get("lastEventTimestamp"))
        dedup = []
        for h in hits:
            if h not in dedup:
                dedup.append(h)
        out.extend(dedup[-8:] or ["no error lines in the newest three streams"])
        out.append("newest REPORT: %s" % (report_line or "none"))
        return fn, out

    with report(NAME) as r:
        r.heading("ops 7354 - why the failing or silent engines fail (read-only)")
        with ThreadPoolExecutor(6) as ex:
            for fn, lines in ex.map(look, ENGINES):
                r.section(fn)
                for ln in lines:
                    r.log(ln)
        r.ok("read complete")


if __name__ == "__main__":
    main()
