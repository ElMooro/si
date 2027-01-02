#!/usr/bin/env python3
"""ops 7289 - APPLY ONCE: first light of justhodl-borrow-bank and justhodl-taiwan-revenue.

Khalid, 2026-12-06 21:50 CT: "Continue with these: What I'd add, in order 1. Borrow cost and shares available, every
stock, daily ... 2. Taiwan monthly company sales ...".

Both engines were deployed by the commit before this run. Each is run by hand - disclosed to the owner:
  A. what is deployed: each engine's code is the repository's, byte for byte; the two new schedules exist
  B. the bucket's schedule manifest declares the two new schedules exactly as the repository's does (previous copy
     backed up); the bucket's engine list is brought level with the repository's (previous copy backed up)
  C. the borrow bank, once: one login to the public file from inside AWS; originals, the day's table, the month's
     panel and `latest` written under borrow-bank/ - and a stranger is refused every one of them
  D. the Taiwan revenue bank: its first run fetches every month from 2013 (about 334 small files); if its time runs
     out or the publisher turns it away it is run again, at most four runs in all
  E. what was published: data/taiwan-revenue.json, read back and checked against known figures

APPLIED 2026-12-07 04:41-05:16 UTC (the borrow bank once, the Taiwan bank three times; its last lines stopped on this
op's own wrong field name, mended since - ops 7290 read the rest). NEVER re-run as a check (every run of this op runs two engines): ops 7288 (the dry run) and ops 7290 (the own-runs
check) are the re-runnable ones. No key is read; a signed code address is used and never logged.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import io
import json
import re
import sys
import time
import urllib.error
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7289_borrow_and_taiwan_first_light"
ACCOUNT = "857687956942"
BUCKET, PRIVATE = "justhodl-dashboard-live", "justhodl-ops-private-%s" % ACCOUNT
BORROW, TAIWAN = "justhodl-borrow-bank", "justhodl-taiwan-revenue"
MANIFEST, ENGINES = "config/schedule-manifest.json", "data/engine-manifest.json"
SCHEDULES = {"justhodl-borrow-bank-daily": ("cron(40 14 ? * MON-FRI *)", "America/New_York"), "justhodl-taiwan-revenue-daily": ("cron(30 10 * * ? *)", "UTC")}
FILES = {BORROW: ("lambda_function.py", "borrow_parse.py"), TAIWAN: ("lambda_function.py", "tw_parse.py", "tw_read.py", "tw_chain.py")}
OUT = "data/taiwan-revenue.json"
ISIN, FIGI = re.compile(r"\b[A-Z]{2}[A-Z0-9]{9}\d\b"), re.compile(r"\bBBG[A-Z0-9]{9}\b")


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = ISIN.sub("<isin>", FIGI.sub("<figi>", text))
    return re.sub(r"\b[A-Za-z0-9_\-]{48,}\b", "<long token>", text).replace("\n", " ")


def stranger(key):
    """What someone with no credentials gets for a key of the bucket: the HTTP status."""
    try:
        with urllib.request.urlopen(urllib.request.Request("https://%s.s3.amazonaws.com/%s" % (BUCKET, key), headers={"User-Agent": "JustHodl-ops/1.0"}), timeout=30) as resp:
            return resp.status
    except urllib.error.HTTPError as e:
        return e.code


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

        def once(fn, event=None):
            t0 = time.time()
            resp = lam.invoke(FunctionName=fn, InvocationType="RequestResponse", Payload=json.dumps(event or {}).encode())
            out = json.loads(resp["Payload"].read() or b"{}")
            r.log("%s ran %.0f s; status %s; function error %s" % (fn, time.time() - t0, resp.get("StatusCode"), resp.get("FunctionError")))
            return resp, out if isinstance(out, dict) else {}

        r.heading("ops 7289 - first light of the borrow bank and the Taiwan revenue bank (apply once)")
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
        for name, (expr, tz) in SCHEDULES.items():
            try:
                s = sched.get_schedule(Name=name)
                check(s.get("State") == "ENABLED" and s.get("ScheduleExpression") == expr and s.get("ScheduleExpressionTimezone") == tz,
                      "schedule %s: %s %s (%s)" % (name, s.get("ScheduleExpression"), s.get("State"), s.get("ScheduleExpressionTimezone")))
            except Exception as e:  # noqa: BLE001
                check(False, "schedule %s could not be read: %s" % (name, type(e).__name__))
        if fails:
            r.fail("nothing was changed and no engine was run")
            raise SystemExit(1)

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
            names_of = lambda e: set(e if isinstance(e, dict) else [x.get("engine") for x in e])   # noqa: E731
            gained, lost = sorted(names_of(mine) - names_of(old)), sorted(names_of(old) - names_of(mine))
            if not gained and not lost and old_raw == body:
                r.log("the bucket's engine list is already the repository's (%d engines)" % len(mine))
            elif lost and len(lost) > 3:
                r.warn("the bucket's engine list names %d engines the repository's does not: left as it is" % len(lost))
            else:
                s3.put_object(Bucket=PRIVATE, Key="backups/engine-manifest/%s/engine-manifest.before.json" % stamp, Body=old_raw, ContentType="application/json")
                s3.put_object(Bucket=BUCKET, Key=ENGINES, Body=body, ContentType="application/json", CacheControl="max-age=900")
                check(s3.get_object(Bucket=BUCKET, Key=ENGINES)["Body"].read() == body, "the bucket's engine list is the repository's: %d engines (was %d); gained %s; no longer named %s" % (
                    len(mine), len(old), gained[:8], lost[:4]))
        except Exception as e:  # noqa: BLE001
            r.warn("the bucket's engine list was not refreshed: %s" % type(e).__name__)
        if fails:
            raise SystemExit(1)

        r.section("C. the borrow bank, once")
        resp, out = once(BORROW)
        r.log("returned: %s" % clean(json.dumps(out))[:900])
        if check(not resp.get("FunctionError") and out.get("ok") is True and (out.get("us") or {}).get("tickers", 0) >= 15000 and out.get("objects_written", 0) >= 5,
                 "the public file was read from inside AWS: %s files, %s tickers in the United States table, %s objects written" % (out.get("files"), (out.get("us") or {}).get("tickers"), out.get("objects_written"))):
            day = out["day"]
            latest, state = read("borrow-bank/us/latest.json.gz"), read("borrow-bank/_state.json.gz")
            rows = latest["rows"]
            check(latest["day"] == day and len(rows) == out["us"]["tickers"] and latest["columns"][:4] == ["fee", "rebate", "available", "capped"] and state["days"][-1] == day,
                  "latest is of %s: %d tickers, file stamped %s New York (%.2f hours before the run), stale %s" % (day, len(rows), latest["us"]["file_time_new_york"], latest["us"]["file_age_hours"] or -1, latest["us"]["stale"]))
            text = json.dumps(latest) + json.dumps(read("borrow-bank/us/day/%s/%s.json.gz" % (day[:4], day))) + json.dumps(read("borrow-bank/us/panel/%s.json.gz" % day[:7]))
            check(not ISIN.search(text) and not FIGI.search(text), "no ISIN and no FIGI in the three tables")
            listing = s3.list_objects_v2(Bucket=BUCKET, Prefix="borrow-bank/original/", MaxKeys=200).get("Contents") or []
            check(len(listing) >= 15, "%d originals kept (%d bytes packed), each country's file whole" % (len(listing), sum(o["Size"] for o in listing)))
            probes = ["borrow-bank/us/latest.json.gz", "borrow-bank/_state.json.gz", "borrow-bank/us/day/%s/%s.json.gz" % (day[:4], day), listing[0]["Key"] if listing else "borrow-bank/original/usa/x"]
            got = {k: stranger(k) for k in probes}
            check(all(v in (401, 403) for v in got.values()), "a stranger is refused every part of the bank: %s" % sorted(set(got.values())))
            top = sorted(((v[0], t, v[2]) for t, v in rows.items() if v[0] is not None), reverse=True)[:10]
            r.log("the ten dearest to borrow: %s" % ["%s %.0f%% %s" % (t, f, a) for f, t, a in top])
            r.log("the table: %s" % json.dumps({k: v for k, v in latest["us"].items() if k != "left_out"}))

        r.section("D. the Taiwan revenue bank (first run: every month from 2013)")
        runs, out = 0, {}
        while runs < 4:
            if runs:
                time.sleep(90)                                   # the publisher turns a fast asker away: leave it a moment
            runs += 1
            resp, out = once(TAIWAN, {"backfill": 400})
            r.log("run %d returned: %s" % (runs, clean(json.dumps({k: v for k, v in out.items() if k not in ("chain", "checks")}, ensure_ascii=False))[:900]))
            if resp.get("FunctionError") or not out.get("months_still_to_fetch"):
                break
        check(not resp.get("FunctionError") and out.get("months_still_to_fetch") == 0 and out.get("months_held", 0) >= 160,
              "every month from 2013 is held after %d run(s): %s months, %s companies; errors of the last run: %s" % (runs, out.get("months_held"), out.get("companies"), out.get("errors")))

        r.section("E. what was published")
        try:
            raw = s3.get_object(Bucket=BUCKET, Key=OUT)["Body"].read()
            doc = json.loads(raw)
            check(doc.get("ok") is True and doc["schema"] == "taiwan-revenue.v1" and doc["history_from"] == "2013-01", "%s: %s bytes, month %s, history from %s, %d companies, generated %s" % (
                OUT, format(len(raw), ","), doc.get("month"), doc.get("history_from"), doc.get("companies_held") or 0, doc.get("generated_at")))
            ch = doc["chain"]
            check(not doc["checks"]["name_differs"] and len(ch["companies"]) >= 50, "the hardware chain: %d of 54 companies read, none filed under another name; not in the files: %s" % (len(ch["companies"]), doc["checks"]["not_in_the_files"]))
            tsmc = next(c for c in ch["companies"] if c["code"] == "2330")
            panel = read("data/warm/taiwan-revenue/panel.json.gz")
            row = dict(zip(panel["months"], panel["revenue"]["2330"]))
            check(row.get("2026-10") == 586890319 and row.get("2025-10") == 367473051, "TSMC as the exchange's own feed had it on 2026-12-07: October 2026 NT$586.9bn, October 2025 NT$367.5bn (ops 7287)")
            r.log("TSMC now: %s NT$%.1fbn, on the year %s%%, three months %s%%, record %s, first seen %s" % (tsmc["month"], tsmc["revenue"] / 1e6, tsmc["yoy"], tsmc["yoy_3m"], tsmc["record"], tsmc["first_seen"]))
            r.log("the chain together: %s; pulse %s" % (json.dumps(ch["all"]), json.dumps(ch["pulse"])))
            for g in ch["groups"]:
                r.log("   %-28s %2d companies, on the year %s%%, three months %s%%, quickening %s" % (g["role"], g["companies"], g["yoy"], g["yoy_3m"], g["quickening"]))
            r.log("month being filed: %s" % json.dumps({k: v for k, v in (doc.get("in_progress") or {}).items() if k != "chain"}))
            check(stranger(OUT) == 200, "the reading is published: a visitor can read %s" % OUT)
            check("\x40" not in raw.decode("utf-8"), "the document carries no address")
            r.kv(failures=len(fails), month=doc.get("month"), chain=len(ch["companies"]), bytes=len(raw))
        except Exception as e:  # noqa: BLE001
            check(False, "the reading could not be checked: %s: %s" % (type(e).__name__, str(e)[:200]))
        if fails:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
