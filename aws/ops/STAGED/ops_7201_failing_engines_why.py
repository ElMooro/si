#!/usr/bin/env python3
"""ops 7201 - READ-ONLY: why the engines found by ops 7200 fail or leave their main document unwritten.

For engines that only handle market data (named in MARKET below): from the last failed run's log, the place in the
code where it stopped (file, line, function - the repository is the same code) and the exception line, with keys,
addresses and long tokens masked; and for the engines that end in a second or two without writing, their last lines.
For the two engines that handle private portfolio figures (PRIVATE) nothing of the log is copied: counts only.
Also since when each engine fails: failed runs per day over 14 days, and when its code was last deployed.

Nothing is written; no function is invoked.
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7201_failing_engines_why"
FAILING = ["justhodl-share-flows", "justhodl-estimate-revisions", "justhodl-research-backtest", "justhodl-dark-pool",
           "justhodl-causality-scanner", "justhodl-cryptoquant", "justhodl-families-feed", "justhodl-port-cargo",
           "justhodl-signal-fabric"]
QUIET = ["justhodl-crypto-funding", "justhodl-catalyst-clusters", "justhodl-ai-brief-router", "justhodl-nyfed-dealer-survey",
         "justhodl-sovereign-fiscal", "justhodl-retail-sentiment", "justhodl-sec-10kq", "justhodl-china-liquidity",
         "justhodl-sec-filing-diff", "justhodl-backfill-orchestrator"]
PRIVATE = ["justhodl-position-sizer", "justhodl-ticket-ai-rationale"]
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|auth=|key=|secret=|password=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"),
         (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"),
         (re.compile(r"\b[A-Za-z0-9_\-]{28,}\b"), "<long token>"),
         (re.compile(r"\b\d{12}\b"), "<account>")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text.replace("\n", " ").strip()


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    cfg = Config(retries={"max_attempts": 8, "mode": "adaptive"}, max_pool_connections=16)
    logs = boto3.client("logs", region_name="us-east-1", config=cfg)
    cw = boto3.client("cloudwatch", region_name="us-east-1", config=cfg)
    lam = boto3.client("lambda", region_name="us-east-1", config=cfg)
    now = datetime.now(timezone.utc)

    def days(fn):
        out = {}
        for metric in ("Invocations", "Errors"):
            try:
                d = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=metric, Dimensions=[{"Name": "FunctionName", "Value": fn}],
                                             StartTime=(now - timedelta(days=14)).replace(hour=0, minute=0, second=0, microsecond=0),
                                             EndTime=now, Period=86400, Statistics=["Sum"]).get("Datapoints", [])
                for p in d:
                    out.setdefault(p["Timestamp"].strftime("%m-%d"), {})[metric] = int(p["Sum"])
            except Exception as e:
                out["unread"] = {metric: type(e).__name__}
        return out

    def tail(fn, want_lines):
        got = {"frames": [], "exc": [], "last": [], "when": None, "dur": None, "counts": {}}
        try:
            st = logs.describe_log_streams(logGroupName=f"/aws/lambda/{fn}", orderBy="LastEventTime", descending=True, limit=2).get("logStreams", [])
            evs = []
            for s in st[:2]:
                evs += logs.get_log_events(logGroupName=f"/aws/lambda/{fn}", logStreamName=s["logStreamName"], limit=300, startFromHead=False).get("events", [])
            evs.sort(key=lambda e: e["timestamp"])
            if evs:
                got["when"] = datetime.fromtimestamp(evs[-1]["timestamp"] / 1000, tz=timezone.utc).strftime("%m-%d %H:%M")
            body = []
            for e in evs:
                m = e.get("message", "")
                d = re.search(r"REPORT RequestId.*?Duration: ([\d.]+) ms.*?Max Memory Used: (\d+) MB", m)
                if d:
                    got["dur"] = (round(float(d.group(1)) / 1000, 1), int(d.group(2)))
                    continue
                if m.startswith(("START RequestId", "END RequestId", "INIT_START", "REPORT ")):
                    continue
                body.append(m)
            text = "\n".join(body)
            got["counts"] = {"lines": len(body), "tracebacks": text.count("Traceback"), "timeouts": text.count("Task timed out")}
            frames = re.findall(r'File "(?:/var/task/|/opt/python/)?([^"]+)", line (\d+), in (\S+)', text)
            got["frames"] = [f"{f}:{ln} {fnc}" for f, ln, fnc in frames[-7:]]
            if want_lines:
                for line in text.splitlines():
                    if re.match(r"\s*(\[ERROR\]|[A-Za-z_.]*(Error|Exception)\b)", line) or "Task timed out" in line or "errorMessage" in line:
                        got["exc"].append(clean(line)[:260])
                got["exc"] = got["exc"][-3:]
                got["last"] = [clean(x)[:200] for x in text.splitlines() if x.strip()][-5:]
        except Exception as e:
            got["counts"] = {"log unread": type(e).__name__}
        return got

    def deployed(fn):
        try:
            c = lam.get_function_configuration(FunctionName=fn)
            return c.get("LastModified", "")[:16], c.get("Timeout"), c.get("MemorySize")
        except Exception as e:
            return type(e).__name__, None, None

    with report(NAME) as r:
        r.heading("ops 7201 - why these engines fail or write nothing (read-only)")
        r.section("A. engines whose runs fail")
        with ThreadPoolExecutor(8) as pool:
            res = list(pool.map(lambda fn: (fn, days(fn), tail(fn, True), deployed(fn)), FAILING))
        for fn, d, t, dep in res:
            per = " ".join(f"{day}:{v.get('Errors', 0)}/{v.get('Invocations', 0)}" for day, v in sorted(d.items()) if isinstance(v, dict) and "Invocations" in v)
            r.log(f"{fn} | code deployed {dep[0]} | limit {dep[1]} s, {dep[2]} MB | last log {t['when']} | last run {t['dur']} (s, MB) | {t['counts']}")
            r.log(f"    failed/runs by day: {per}")
            r.log("    stopped at: " + (" <- ".join(reversed(t["frames"])) or "no traceback in the last runs"))
            for x in t["exc"]:
                r.log("    says: " + x)
            if not t["exc"]:
                for x in t["last"][-3:]:
                    r.log("    last lines: " + x)
        r.section("B. engines that run without failing yet leave the main document unwritten")
        with ThreadPoolExecutor(8) as pool:
            res = list(pool.map(lambda fn: (fn, days(fn), tail(fn, True), deployed(fn)), QUIET))
        for fn, d, t, dep in res:
            per = " ".join(f"{day}:{v.get('Errors', 0)}/{v.get('Invocations', 0)}" for day, v in sorted(d.items())[-5:] if isinstance(v, dict) and "Invocations" in v)
            r.log(f"{fn} | code deployed {dep[0]} | last log {t['when']} | last run {t['dur']} (s, MB) | {t['counts']} | failed/runs last days: {per}")
            for x in t["exc"]:
                r.log("    says: " + x)
            for x in t["last"]:
                r.log("    last lines: " + x)
        r.section("C. the two engines with private figures: counts only")
        with ThreadPoolExecutor(4) as pool:
            res = list(pool.map(lambda fn: (fn, days(fn), tail(fn, False), deployed(fn)), PRIVATE))
        for fn, d, t, dep in res:
            per = " ".join(f"{day}:{v.get('Errors', 0)}/{v.get('Invocations', 0)}" for day, v in sorted(d.items())[-5:] if isinstance(v, dict) and "Invocations" in v)
            r.log(f"{fn} | code deployed {dep[0]} | last log {t['when']} | last run {t['dur']} (s, MB) | {t['counts']} | failed/runs last days: {per}")
        r.ok("read complete")


if __name__ == "__main__":
    main()
