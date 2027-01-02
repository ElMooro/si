"""One first light, start to end, for the ops that light a new engine (Request M's engines share it).

  light(name, fn, modules, title, watch_key, ...)
      1. first_light.prepare(): the function is the repo's, its schedule is live, no self-retry, the manifest gains it
      2. before(ctx)            the op's own steps before the run (a first fill on the runner, a look at what is there)
      3. ONE run of the function, unless its log already holds a run (then it is never started again)
      4. after(ctx)             what the run wrote
      5. the run's own account: its REPORT line, and no error, timeout or memory failure in its log
ctx: r, say, check, stop, s3, doc_of(key), fails, ran (the start time, or None when the function had run before).
"""
from datetime import datetime, timezone
import gzip
import json
import re
import time

LIVE = "justhodl-dashboard-live"
MASKS = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[A-Za-z0-9_\-\.]+", re.I), r"\1***"), (re.compile(r"[A-Za-z0-9._%+\-]+\x40[A-Za-z0-9.\-]+\.[A-Za-z]{2,}"), "[address]"),
         (re.compile(r"\b[0-9a-fA-F]{24,}\b"), "[hex]")]


def clean(text):
    text = str(text)
    for rx, to in MASKS:
        text = rx.sub(to, text)
    return text


class Ctx:
    pass


def light(name, fn, modules, title, watch_key, wait_s=880, before=None, after=None, payload=b"{}"):
    import boto3
    from ops_report import report
    import first_light as FL
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    ctx = Ctx()
    ctx.fails, ctx.s3, ctx.ran, ctx.kv = [], s3, None, {}
    with report(name) as r:
        def say(text, limit=1900):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1800])
            if not ok:
                ctx.fails.append(text)
            return ok

        def stop(text):
            r.fail(clean(text)[:900])
            r.kv(failed_checks=len(ctx.fails) + 1)
            raise SystemExit(1)

        def doc_of(key, default=None):
            try:
                raw = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
            except Exception:                    # noqa: BLE001
                return default
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        def reports():
            try:
                return logs.filter_log_events(logGroupName="/aws/lambda/" + fn, filterPattern="REPORT", limit=20).get("events", [])
            except Exception:                    # noqa: BLE001 - no log group: the function has never run
                return []
        ctx.r, ctx.say, ctx.check, ctx.stop, ctx.doc_of = r, say, check, stop, doc_of

        r.heading("%s, %s" % (title, datetime.now(timezone.utc).isoformat(timespec="minutes")))
        FL.prepare(r, say, check, stop, fn, modules)
        if before:
            before(ctx)
        if reports():
            r.section("The function has run before")
            r.ok("its log holds a run: the function is NOT run again by this op")
        else:
            r.section("First light: one run")
            ctx.ran, _head = FL.start_once(say, stop, fn, watch_key, wait_s, payload)
            time.sleep(8)
        if after:
            r.section("What it wrote")
            after(ctx)
        r.section("The run's own account")
        for e in reports()[-3:]:
            say(e["message"].strip()[:300])
        try:
            errs = logs.filter_log_events(logGroupName="/aws/lambda/" + fn, filterPattern='?"Traceback" ?"Task timed out" ?"Runtime exited"', limit=5).get("events", [])
            check(not errs, "no error, timeout or memory failure in its log: %s" % [e["message"][:160] for e in errs])
        except Exception as exc:                 # noqa: BLE001
            say("log: %s" % type(exc).__name__)
        r.kv(failed_checks=len(ctx.fails), ran=ctx.ran.isoformat(timespec="seconds") if ctx.ran else "", **ctx.kv)
        if ctx.fails:
            raise SystemExit(1)
        r.ok("%s is lit" % fn)
