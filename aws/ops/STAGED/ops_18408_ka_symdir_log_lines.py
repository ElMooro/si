"""ops 18408 (read only) - where KA metrics and symdir write their logs now (LoggingConfig), and the lines of
KA metrics' Dec 25 runs after 10:15 UTC plus symdir's error lines on Dec 25 10:00-14:00 UTC. Nothing is changed."""
from pathlib import Path
import re
import sys
import time
from collections import Counter
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
CUT = re.compile(r"(https?://[^\s?'\"]+)\?[^\s'\"]*")


def ms(s):
    return int(datetime.strptime(s, "%Y-%m-%d %H:%M").replace(tzinfo=timezone.utc).timestamp() * 1000)


def main():
    import boto3
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    with report("ops_18408_ka_symdir_log_lines") as r:
        r.heading("ops 18408 - KA metrics and symdir log lines")
        groups = {}
        for fn in ("justhodl-ka-metrics", "justhodl-symdir"):
            lc = lam.get_function_configuration(FunctionName=fn).get("LoggingConfig") or {}
            groups[fn] = lc.get("LogGroup") or "/aws/lambda/" + fn
            r.kv(fn=fn, log_group=groups[fn], log_format=lc.get("LogFormat"), app_level=lc.get("ApplicationLogLevel"))
        r.section("KA metrics, Dec 25 10:15 - Dec 26 10:00 UTC")
        ev, tok = [], None
        for _ in range(6):
            kw = {"logGroupName": groups["justhodl-ka-metrics"], "startTime": ms("2026-12-25 10:15"), "endTime": ms("2026-12-26 10:00"), "limit": 1000,
                  "filterPattern": '?REPORT ?START ?ERROR ?Error ?"Task timed out" ?Traceback ?status'}
            if tok:
                kw["nextToken"] = tok
            out = logs.filter_log_events(**kw)
            ev += out.get("events") or []
            tok = out.get("nextToken")
            if not tok:
                break
        r.kv(lines=len(ev))
        for e in ev[:60]:
            m = CUT.sub(r"\1?...", e["message"].strip()).replace("\n", " | ")
            if m.startswith("REPORT"):
                d = re.search(r"Duration: ([\d.]+) ms", m)
                m = "REPORT %ss" % (round(float(d.group(1)) / 1000) if d else "?")
            r.log("%s %s" % (time.strftime("%m-%d %H:%M:%S", time.gmtime(e["timestamp"] / 1000)), m[:300]))
        r.section("symdir error lines, Dec 25 10:00 - 14:00 UTC")
        ev, tok = [], None
        for _ in range(6):
            kw = {"logGroupName": groups["justhodl-symdir"], "startTime": ms("2026-12-25 10:00"), "endTime": ms("2026-12-25 14:00"), "limit": 1000,
                  "filterPattern": '?ERROR ?Error ?"Task timed out" ?Traceback ?"Runtime." ?Exception'}
            if tok:
                kw["nextToken"] = tok
            out = logs.filter_log_events(**kw)
            ev += out.get("events") or []
            tok = out.get("nextToken")
            if not tok:
                break
        sigs, first = Counter(), {}
        for e in ev:
            m = CUT.sub(r"\1?...", e["message"].strip()).replace("\n", " | ")
            sig = re.sub(r"\d+", "#", m)[:140]
            sigs[sig] += 1
            first.setdefault(sig, (e["timestamp"], m[:350]))
        r.kv(error_lines=len(ev), kinds=len(sigs))
        for sig, n in sigs.most_common(8):
            t, m = first[sig]
            r.log("x%d first %s: %s" % (n, time.strftime("%m-%d %H:%M", time.gmtime(t / 1000)), m))


if __name__ == "__main__":
    main()
