"""ops 18410 (read only) - failing-engines task, Dec 27 brief: error lines of justhodl-portfolio-snapshot and
justhodl-risk-sizer since Dec 26 00:00 UTC, KA metrics' step times from its Dec 26 runs, and the BIS bank's Dec 26 run.
Nothing is invoked or changed. Query strings are cut."""
from pathlib import Path
import re
import sys
import time
from collections import Counter
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
CUT = re.compile(r"(https?://[^\s?'\"]+)\?[^\s'\"]*")
START = int(datetime(2026, 12, 26, tzinfo=timezone.utc).timestamp() * 1000)


def lines(logs, fn, pattern, pages=6):
    out, tok = [], None
    for _ in range(pages):
        kw = {"logGroupName": "/aws/lambda/" + fn, "startTime": START, "limit": 1000, "filterPattern": pattern}
        if tok:
            kw["nextToken"] = tok
        r = logs.filter_log_events(**kw)
        out += r.get("events") or []
        tok = r.get("nextToken")
        if not tok:
            break
    return out


def show(r, ev, n=10):
    sigs, first = Counter(), {}
    for e in ev:
        m = CUT.sub(r"\1?...", e["message"].strip()).replace("\n", " | ")
        if m.startswith("REPORT"):
            d = re.search(r"Duration: ([\d.]+) ms", m)
            st = re.search(r"Status: (\w+)|Error Type: ([\w.]+)", m)
            m = "REPORT %ss %s" % (round(float(d.group(1)) / 1000) if d else "?", st.group(0) if st else "")
        sig = re.sub(r"\d+", "#", m)[:150]
        sigs[sig] += 1
        first.setdefault(sig, (e["timestamp"], m[:700]))
    for sig, k in sorted(sigs.items(), key=lambda x: first[x[0]][0])[:n]:
        t, m = first[sig]
        r.log("x%d first %s: %s" % (k, time.strftime("%m-%d %H:%M", time.gmtime(t / 1000)), m))


def main():
    import boto3
    from ops_report import report
    logs = boto3.client("logs", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    with report("ops_18410_dec27_snapshot_sizer_ka_probe") as r:
        r.heading("ops 18410 - portfolio snapshot, risk sizer, KA metrics step times, BIS")
        for fn in ("justhodl-portfolio-snapshot", "justhodl-risk-sizer"):
            r.section(fn)
            c = lam.get_function_configuration(FunctionName=fn)
            r.kv(fn=fn, modified=c.get("LastModified"), timeout=c.get("Timeout"), memory=c.get("MemorySize"), arch=",".join(c.get("Architectures") or []))
            ev = lines(logs, fn, '?ERROR ?Error ?Traceback ?"Task timed out" ?Exception ?"Status: error" ?failed')
            r.kv(fn=fn, error_lines=len(ev))
            show(r, ev, 12)
            rep = lines(logs, fn, "REPORT", 2)
            for e in rep[-4:]:
                d = re.search(r"Duration: ([\d.]+) ms", e["message"])
                r.log("run %s %ss%s" % (time.strftime("%m-%d %H:%M", time.gmtime(e["timestamp"] / 1000)), round(float(d.group(1)) / 1000) if d else "?",
                                       " ERROR" if "Status: error" in e["message"] else ""))
        r.section("KA metrics step times")
        for e in lines(logs, "justhodl-ka-metrics", '?"[ka-metrics]" ?"Task timed out" ?ERRORS ?REPORT')[-12:]:
            m = e["message"].strip()
            if m.startswith("REPORT"):
                d = re.search(r"Duration: ([\d.]+) ms", m)
                if d and float(d.group(1)) < 2000:
                    continue
                m = "REPORT %ss" % (round(float(d.group(1)) / 1000) if d else "?")
            r.log("%s %s" % (time.strftime("%m-%d %H:%M", time.gmtime(e["timestamp"] / 1000)), CUT.sub(r"\1?...", m)[:300]))
        r.section("BIS bank")
        for e in lines(logs, "justhodl-bis-xru", '?ERROR ?REPORT', 2)[-4:]:
            r.log("%s %s" % (time.strftime("%m-%d %H:%M", time.gmtime(e["timestamp"] / 1000)), CUT.sub(r"\1?...", e["message"].strip()).replace("\n", " | ")[:220]))


if __name__ == "__main__":
    main()
