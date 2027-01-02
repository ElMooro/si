"""ops 18421 (read only) - failing-engines task, Dec 28 brief: error lines and runs since Dec 26 00:00 UTC of
justhodl-opportunity-calibrator and justhodl-port-cargo, and justhodl-portfolio-snapshot's runs since Dec 27 21:00 UTC.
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


def ms(*a):
    return int(datetime(*a, tzinfo=timezone.utc).timestamp() * 1000)


def events(logs, fn, start, pattern, pages=6):
    out, tok = [], None
    for _ in range(pages):
        kw = {"logGroupName": "/aws/lambda/" + fn, "startTime": start, "limit": 1000, "filterPattern": pattern}
        if tok:
            kw["nextToken"] = tok
        r = logs.filter_log_events(**kw)
        out += r.get("events") or []
        tok = r.get("nextToken")
        if not tok:
            break
    return out


def t(e):
    return time.strftime("%m-%d %H:%M", time.gmtime(e["timestamp"] / 1000))


def errors(r, ev, n=12):
    sigs, first = Counter(), {}
    for e in ev:
        m = CUT.sub(r"\1?...", e["message"].strip()).replace("\n", " | ")
        if m.startswith("REPORT"):
            continue
        sig = re.sub(r"\d+", "#", m)[:150]
        sigs[sig] += 1
        first.setdefault(sig, (e, m[:900]))
    for sig, k in sorted(sigs.items(), key=lambda x: first[x[0]][0]["timestamp"])[:n]:
        e, m = first[sig]
        r.log("x%d first %s: %s" % (k, t(e), m))


def runs(r, ev):
    for e in ev[-10:]:
        d = re.search(r"Duration: ([\d.]+) ms", e["message"])
        r.log("run %s %ss%s" % (t(e), round(float(d.group(1)) / 1000) if d else "?", " ERROR " + (re.search(r"Error Type: ([\w.]+)", e["message"]) or re.search(r"Status: (\w+)", e["message"])).group(1) if "Status: error" in e["message"] or "timeout" in e["message"] else ""))


def main():
    import boto3
    from ops_report import report
    logs = boto3.client("logs", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    with report("ops_18421_dec28_calibrator_cargo_snapshot") as r:
        r.heading("ops 18421 - opportunity calibrator, port cargo, portfolio snapshot")
        for fn, start in (("justhodl-opportunity-calibrator", ms(2026, 12, 26)), ("justhodl-port-cargo", ms(2026, 12, 26)),
                          ("justhodl-portfolio-snapshot", ms(2026, 12, 27, 21))):
            r.section(fn)
            c = lam.get_function_configuration(FunctionName=fn)
            try:
                live = lam.get_alias(FunctionName=fn, Name="live")["FunctionVersion"]
            except Exception:  # noqa: BLE001
                live = "-"
            r.kv(fn=fn, modified=c.get("LastModified"), timeout=c.get("Timeout"), memory=c.get("MemorySize"), live=live)
            errors(r, events(logs, fn, start, '?ERROR ?Error ?Traceback ?"Task timed out" ?Exception ?failed ?refused ?"provider error" ?"provider transport"'))
            runs(r, events(logs, fn, start, "REPORT", 2))


if __name__ == "__main__":
    main()
