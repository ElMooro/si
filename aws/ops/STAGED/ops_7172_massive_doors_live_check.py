#!/usr/bin/env python3
"""ops 7172 - the seven doors after their deploy. READ-ONLY, re-runnable. No function is invoked.

For each engine that got Massive's stand-in through its entry module (source/massive_door.py):
  1. the function's handler is the door, its update succeeded, and its package holds the repo's own door, the repo's own
     stand-in (1.2.0) and the engine's own untouched file, byte for byte
  2. since the deploy: how often it ran by itself, and whether any run failed to start (an import error, the door's own
     complaint, a time-out, a traceback)
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import io
import re
import sys
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7172_massive_doors_live_check"
PUSHED = datetime(2026, 12, 6, 22, 59, tzinfo=timezone.utc)   # the ninth fleet deploy: stand-in 1.8.0 (no-session days, a coin's finished day, off says what it withheld); the eighth was 2026-12-03 03:10 UTC
SNAPSHOT = "justhodl-portfolio-snapshot"          # its own entry module: the previous close's second origin (source/previous_close_door.py)
DOORED = ["justhodl-accumulation-radar", "justhodl-ai-chat", "justhodl-daily-report-v3", "justhodl-financial-secretary", "justhodl-stock-analyzer",
          "justhodl-symbol-dictionary", "justhodl-tape-reader"]
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
BAD = ['"Runtime.ImportModuleError"', '"massive-door"', '"Task timed out"', '"Traceback"', '"Runtime.HandlerNotFound"']


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def say(text, limit=1500):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        now = datetime.now(timezone.utc)
        r.heading("7172 - the seven doors, live, %s (read-only)" % now.isoformat(timespec="minutes"))
        standin = (ROOT / "aws/shared/massive_standin.py").read_text(encoding="utf-8")
        check('VERSION = "1.8.0"' in standin, "the repo's stand-in is 1.8.0")
        start = int((PUSHED - timedelta(minutes=1)).timestamp() * 1000)
        for fn in DOORED + [SNAPSHOT]:
            r.section(fn)
            module = "previous_close_door" if fn == SNAPSHOT else "massive_door"
            which = {"Qualifier": "live"} if fn == SNAPSHOT else {}          # the snapshot runs from its alias: a validated version
            try:
                cfg = lam.get_function_configuration(FunctionName=fn, **which)
            except Exception as e:                               # noqa: BLE001
                check(False, "%s: the function could not be read (%s)" % (fn, type(e).__name__))
                continue
            at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
            with urllib.request.urlopen(lam.get_function(FunctionName=fn, **which)["Code"]["Location"], timeout=60) as resp:
                zf = zipfile.ZipFile(io.BytesIO(resp.read()))
            names = set(zf.namelist())
            src = ROOT / "aws/lambdas" / fn / "source"

            def same(member, path):
                return member in names and zf.read(member) == path.read_bytes()

            door, own, shim = same(module + ".py", src / (module + ".py")), same("lambda_function.py", src / "lambda_function.py"), \
                same("massive_standin.py", ROOT / "aws/shared/massive_standin.py")
            check(cfg.get("Handler") == module + ".lambda_handler" and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") == "Successful" and at >= PUSHED,
                  "handler %s%s, state %s, last update %s at %s UTC (%s s, %s MB)" % (
                      cfg.get("Handler"), " on alias live (version %s)" % cfg.get("Version") if which else "", cfg.get("State"), cfg.get("LastUpdateStatus"),
                      at.strftime("%m-%d %H:%M"), cfg.get("Timeout"), cfg.get("MemorySize")))
            check(door and own and shim, "its package holds the repo's door (%s), the engine's own file untouched (%s) and the repo's stand-in (%s), byte for byte" % (door, own, shim))
            group = "/aws/lambda/" + fn
            try:
                runs = sum(len(p.get("events") or []) for p in logs.get_paginator("filter_log_events").paginate(
                    logGroupName=group, startTime=int(at.timestamp() * 1000), filterPattern='"REPORT RequestId"', PaginationConfig={"MaxItems": 400}))
                bad = []
                for pat in BAD:
                    for p in logs.get_paginator("filter_log_events").paginate(logGroupName=group, startTime=int(at.timestamp() * 1000), filterPattern=pat,
                                                                              PaginationConfig={"MaxItems": 20}):
                        bad += [(pat.strip('"'), clean(e.get("message", ""))[:160].replace("\n", " ")) for e in p.get("events") or []]
                before = sum(len(p.get("events") or []) for p in logs.get_paginator("filter_log_events").paginate(
                    logGroupName=group, startTime=start - 86400000, endTime=int(at.timestamp() * 1000), filterPattern='"Task timed out"', PaginationConfig={"MaxItems": 20}))
                starts = [b for b in bad if b[0] in ("Runtime.ImportModuleError", "massive-door", "Runtime.HandlerNotFound")]
                say("   runs since its deploy: %d | lines that name a failure: %d %s | time-outs in the day before the deploy: %d" % (
                    runs, len(bad), sorted({b[0] for b in bad}), before))
                for b in bad[:4]:
                    say("      %s: %s" % b)
                check(not starts, "no run failed to start: no import error, no handler-not-found, no complaint from the door (%d runs so far)" % runs)
            except Exception as e:                               # noqa: BLE001
                say("   its log could not be read: %s" % type(e).__name__)
        (r.ok if not fails else r.fail)("clean" if not fails else "%d checks failed" % len(fails))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
