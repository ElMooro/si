#!/usr/bin/env python3
"""ops 7260 - APPLY ONCE: first light of justhodl-plumbing-sources and justhodl-plumbing-gauges, and the OFR bank's
first run with its wider refresh.

Khalid, 2026-12-06: "What other data can we add to my system that would detect plumbing stress? Scan my system and
add all the data that my system dont have that would detect plumbing stress".

The three engines were deployed by the commit before this run; the page block that draws the gauges is pushed after
it. So each engine is run ONCE by hand - three one-off runs, disclosed to the owner:

  A. what is deployed: each engine's code is the repository's, byte for byte; the two new schedules exist
  B. the bucket's schedule manifest (the copy the reconciler reads) declares the two new schedules exactly as the
     repository's does, after backing the previous copy up; the bucket's engine list is brought level with the
     repository's (two engines more), previous copy backed up
  C. the OFR bank, once: its refresh now keeps the whole hedge fund monitor level (495 series written this first time)
  D. the plumbing sources bank, once: four requests to its two publishers from inside AWS, two documents written
  E. the plumbing gauges, once: data/plumbing-gauges.json
  F. what was published

NEVER re-run as a check (every run of this op runs three engines): ops 7259 (the dry run) and ops 7261 (the live
proof) are the re-runnable ones. No key is read; a signed code address is used and never logged.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import io
import json
import re
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7260_plumbing_first_light"
ACCOUNT = "857687956942"
BUCKET, PRIVATE = "justhodl-dashboard-live", "justhodl-ops-private-%s" % ACCOUNT
OFR, BANK, DESK = "justhodl-ofr-stfm", "justhodl-plumbing-sources", "justhodl-plumbing-gauges"
MANIFEST, ENGINES = "config/schedule-manifest.json", "data/engine-manifest.json"
SCHEDULES = {"justhodl-plumbing-sources-daily": "cron(25 13 * * ? *)", "justhodl-plumbing-gauges-daily": "cron(50 13 * * ? *)"}
FILES = {OFR: ("ofr_refresh.py",), BANK: ("lambda_function.py", "plumbing_parse.py", "xlsx_min.py"), DESK: ("lambda_function.py", "gauges.py", "gauge_math.py")}
OUT = "data/plumbing-gauges.json"


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    return re.sub(r"\b[A-Za-z0-9_\-]{48,}\b", "<long token>", text).replace("\n", " ")


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=930, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    sched = boto3.client("scheduler", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:900])
            if not ok:
                fails.append(text)
            return ok

        def read(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        def once(fn):
            t0 = time.time()
            resp = lam.invoke(FunctionName=fn, InvocationType="RequestResponse", Payload=b"{}")
            out = json.loads(resp["Payload"].read() or b"{}")
            if isinstance(out, dict) and isinstance(out.get("body"), str):
                try:
                    out = json.loads(out["body"])
                except ValueError:
                    pass
            r.log("%s ran %.0f s; status %s; function error %s" % (fn, time.time() - t0, resp.get("StatusCode"), resp.get("FunctionError")))
            return resp, out

        r.heading("ops 7260 - first light of the plumbing sources bank and the plumbing gauges (apply once)")
        r.section("A. what is deployed")
        for fn, names in FILES.items():
            try:
                info = lam.get_function(FunctionName=fn)
                with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:          # signed address: never logged
                    z = zipfile.ZipFile(io.BytesIO(resp.read()))
                held = set(z.namelist())
                same = all(n in held and z.read(n).decode("utf-8") == (ROOT / "aws/lambdas" / fn / "source" / n).read_text(encoding="utf-8") for n in names)
                cfg = info["Configuration"]
                r.log("%s: code of %s; state %s; %s MB, %s s" % (fn, str(cfg.get("LastModified"))[:19], cfg.get("State"), cfg.get("MemorySize"), cfg.get("Timeout")))
                check(same, "%s: the deployed code is the repository's, byte for byte (%s)" % (fn, ", ".join(names)))
            except Exception as e:  # noqa: BLE001
                check(False, "%s could not be read: %s" % (fn, type(e).__name__))
        for name, expr in SCHEDULES.items():
            try:
                s = sched.get_schedule(Name=name)
                check(s.get("State") == "ENABLED" and s.get("ScheduleExpression") == expr, "schedule %s: %s %s (%s)" % (name, s.get("ScheduleExpression"), s.get("State"), s.get("ScheduleExpressionTimezone")))
            except Exception as e:  # noqa: BLE001
                check(False, "schedule %s could not be read: %s" % (name, type(e).__name__))
        if fails:
            r.fail("nothing was changed and no engine was run")
            return

        r.section("B. the bucket's schedule manifest and engine list")
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        repo = json.loads((ROOT / MANIFEST).read_text(encoding="utf-8"))
        wanted = [x for x in repo["schedules"] if x["name"] in SCHEDULES]
        check(len(wanted) == 2, "the repository's manifest declares both schedules")
        live_text = s3.get_object(Bucket=BUCKET, Key=MANIFEST)["Body"].read().decode("utf-8")
        live = json.loads(live_text)
        have = [x["name"] for x in live.get("schedules") or []]
        add = [x for x in wanted if x["name"] not in have]
        if not add:
            r.log("the bucket's copy already declares both (%d schedules): not changed" % len(have))
        elif not fails:
            s3.put_object(Bucket=PRIVATE, Key="backups/schedule-manifest/%s/schedule-manifest.before.json" % stamp, Body=live_text.encode("utf-8"), ContentType="application/json")
            live["schedules"] = list(live.get("schedules") or []) + add
            s3.put_object(Bucket=BUCKET, Key=MANIFEST, Body=(json.dumps(live, indent=1, ensure_ascii=False) + "\n").encode("utf-8"), ContentType="application/json", CacheControl="no-cache")
            back = json.loads(s3.get_object(Bucket=BUCKET, Key=MANIFEST)["Body"].read())
            names = [x["name"] for x in back["schedules"]]
            check(all(n in names for n in SCHEDULES) and len(names) == len(have) + len(add) and len(set(names)) == len(names) and back.get("rules") == json.loads(live_text).get("rules"),
                  "the bucket's manifest now declares %s; its rules and its other %d schedules are as they were (previous copy under s3://%s/backups/schedule-manifest/%s/)" % (
                      ", ".join(x["name"] for x in add), len(have), PRIVATE, stamp))
        try:
            body = (ROOT / "engine-manifest.json").read_bytes()
            mine = json.loads(body)["engines"]
            old_raw = s3.get_object(Bucket=BUCKET, Key=ENGINES)["Body"].read()
            old = json.loads(old_raw)["engines"]
            count = lambda e: len(e)                                         # noqa: E731
            names_of = lambda e: set(e if isinstance(e, dict) else [x.get("engine") for x in e])   # noqa: E731
            gained, lost = sorted(names_of(mine) - names_of(old)), sorted(names_of(old) - names_of(mine))
            if not gained and not lost and old_raw == body:
                r.log("the bucket's engine list is already the repository's (%d engines)" % count(mine))
            elif lost and len(lost) > 3:
                r.warn("the bucket's engine list names %d engines the repository's does not: left as it is" % len(lost))
            else:
                s3.put_object(Bucket=PRIVATE, Key="backups/engine-manifest/%s/engine-manifest.before.json" % stamp, Body=old_raw, ContentType="application/json")
                s3.put_object(Bucket=BUCKET, Key=ENGINES, Body=body, ContentType="application/json", CacheControl="max-age=900")
                check(s3.get_object(Bucket=BUCKET, Key=ENGINES)["Body"].read() == body, "the bucket's engine list is the repository's: %d engines (was %d); gained %s; no longer named %s" % (
                    count(mine), count(old), gained[:8], lost[:4]))
        except Exception as e:  # noqa: BLE001
            r.warn("the bucket's engine list was not refreshed: %s" % type(e).__name__)
        if fails:
            return

        r.section("C. the OFR bank, once")
        before = read("data/warm/ofr-hfm/state.json")
        resp, out = once(OFR)
        r.log("returned: %s" % clean(json.dumps({k: out.get(k) for k in ("ok", "refresh", "refresh_problems", "hf_refresh", "hf")}))[:900])
        after = read("data/warm/ofr-hfm/state.json")
        tff = read("data/warm/ofr-hfm/series/TFF-LF_TREAS_SHORT_POS10YREQV.json.gz")
        rows = [x for x in (tff.get("TFF-LF_TREAS_SHORT_POS10YREQV") or {}).get("timeseries", {}).get("aggregation") or [] if x[1] is not None]
        ok = check(not resp.get("FunctionError") and out.get("ok") is True and len(after.get("series") or {}) >= 480 and (out.get("hf_refresh") or {}).get("written", 0) >= 400,
                   "the hedge fund monitor is level with its source: %d series known (was %d), %s written by this run; leveraged funds' short Treasury futures now to %s" % (
                       len(after.get("series") or {}), len(before.get("series") or {}), (out.get("hf_refresh") or {}).get("written"), rows[-1][0] if rows else None))
        check((out.get("refresh_problems") or {}).get("failed", 0) == 0 and (out.get("refresh_problems") or {}).get("shrank", 0) == 0, "its own five datasets ran as on any day: %s" % json.dumps(out.get("refresh")))
        if not ok:
            r.warn("the gauges will read the basis-trade series as the bank held them")

        r.section("D. the plumbing sources bank, once")
        resp, out = once(BANK)
        r.log("returned: %s" % clean(json.dumps(out))[:700])
        if not check(not resp.get("FunctionError") and out.get("ok") is True and all(v.get("ok") and v.get("written") for v in (out.get("sources") or {}).values()) and len(out.get("sources") or {}) == 2,
                     "both publishers answered from inside AWS and both documents were written"):
            r.fail("the gauges were not run")
            return
        rde, dl = read("data/warm/plumbing-sources/reserve-demand-elasticity.json"), read("data/warm/plumbing-sources/daylight-overdrafts.json")
        check(rde["n"] >= 725 and rde["first"] == "2010-01-20" and dl["n"] >= 847 and dl["first"] == "1994-04-27" and dl["quarterly"]["peak"]["dates"][0] == "1986-03-31",
              "reserve demand elasticity: %d estimates to %s; daylight overdrafts: %d periods to %s, quarters from 1986" % (rde["n"], rde["last"], dl["n"], dl["last"]))

        r.section("E. the plumbing gauges, once")
        resp, out = once(DESK)
        r.log("returned: %s" % clean(json.dumps(out))[:900])
        if not check(not resp.get("FunctionError") and out.get("ok") is True and out.get("n") == 13 and not out.get("inputs_missing"), "thirteen gauges built, no input missing"):
            return

        r.section("F. what was published")
        raw = s3.get_object(Bucket=BUCKET, Key=OUT)["Body"].read()
        doc = json.loads(raw)
        h = doc["headline"]
        check(doc["engine"] == DESK and doc["version"] == "1.0.0" and doc["n"] == 13 and not doc["left_out"], "%s: %s bytes, engine %s, generated %s" % (OUT, format(len(raw), ","), doc["version"], doc["generated_at"]))
        check(not h["late"], "no gauge reads an input older than its publisher's rhythm allows%s" % ("" if not h["late"] else ": late " + ", ".join(h["late"])))
        g = {x["id"]: x for x in doc["gauges"]}
        i = g["rde"]["dates"].index("2019-09-16")
        check(g["rde"]["grade"][i] == 3 and g["dlod_peak"]["record"] == {"value": 275.563, "date": "2008-10-08"} and g["curve_fit"]["first"] == "1996-01-02" and g["basis_unwind"]["episodes"]["mar2020"]["level"] == "high",
              "the known dates read as their publishers have them: reserve scarcity extreme in the week of 16 Sep 2019; daylight overdrafts' most ever $275.6bn in the two weeks to 8 Oct 2008; the curve since 2 Jan 1996; the basis trade's fall of March 2020 high")
        for x in doc["gauges"]:
            n = x["now"]
            r.log("    %-14s %-50s %s: %s %s | %s%s%s | %d days old" % (x["id"], x["name"][:50], n["date"], n["value"], x["unit"], n["level"].upper(),
                                                                    "" if n["x"] is None else " %sx normal" % n["x"], "" if n["rank"] is None else " rank %s" % n["rank"], n["age_days"]))
        r.log("counts %s; above normal: %s" % (json.dumps(h["counts"]), [(a["name"], a["level"]) for a in h["above_normal"]] or "none"))
        check("\x40" not in raw.decode("utf-8"), "the document carries no address")
        r.kv(failures=len(fails), gauges=doc["n"], worst=h["worst"], bytes=len(raw))


if __name__ == "__main__":
    main()
