#!/usr/bin/env python3
"""ops 7252 - APPLY ONCE: first light of justhodl-sec-ftd-history, and the first run of justhodl-fails-to-deliver 1.3.0.

Khalid, 2026-12-06: "extend the stock and fund to go all the way back ... im more interest in the visual chart on
number of them failing more than anything im more in gaging stress".

Both engines were deployed by the commit before this run. The bank's archives were filled by ops 7251 from the runner;
the page that draws the record is pushed after this run. So each engine is run ONCE by hand - two one-off runs,
disclosed to the owner:

  A. what is deployed: both engines' code is the repository's, byte for byte; the bank's schedule exists
  B. the bucket's schedule manifest (the copy the reconciler reads) declares the bank's new schedule, exactly as the
     repository's manifest declares it, after backing the previous copy up; nothing else in that document is touched
  C. the bank, once: it reads the SEC's index from inside AWS, finds every archive held, stamps its table again
  D. the desk engine 1.3.0, once: it publishes data/fails-to-deliver/market-history.json and names it in the desk
  E. what was published: the record, the gauge on the newest date, the alarms, and the desk as it was

NEVER re-run as a check (every run of this op runs both engines): ops 7250 (the bank's dry run) and ops 7253 (the live
proof) are the re-runnable ones. No key is read; a signed code address is used and never logged.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import io
import json
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7252_ftd_history_first_light"
ACCOUNT = "857687956942"
BUCKET, PRIVATE = "justhodl-dashboard-live", "justhodl-ops-private-%s" % ACCOUNT
BANK, DESK = "justhodl-sec-ftd-history", "justhodl-fails-to-deliver"
MANIFEST = "config/schedule-manifest.json"
SCHEDULE = "justhodl-sec-ftd-history-daily"
MARKET = "data/fails-to-deliver/market-history.json"
JOINED = "data/warm/sec-ftd-history/joined.json.gz"
FILES = {BANK: ("ftd_archive.py", "lambda_function.py"), DESK: ("ftd_build.py", "lambda_function.py", "dealer_fails.py", "ftd_history.py")}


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
            (r.ok if ok else r.fail)(str(text)[:900])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7252 - first light of the SEC fails archive's bank and of the desk engine 1.3.0 (apply once)")
        r.section("A. what is deployed")
        for fn, names in FILES.items():
            try:
                info = lam.get_function(FunctionName=fn)
                with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:          # signed address: never logged
                    z = zipfile.ZipFile(io.BytesIO(resp.read()))
                held = set(z.namelist())
                same = all(n in held and z.read(n).decode("utf-8") == (ROOT / "aws/lambdas" / fn / "source" / n).read_text(encoding="utf-8") for n in names)
                cfg = info["Configuration"]
                r.log("%s: code of %s; state %s; %s MB, %s s; edgar.py in the package: %s" % (fn, str(cfg.get("LastModified"))[:19], cfg.get("State"), cfg.get("MemorySize"), cfg.get("Timeout"), "edgar.py" in held))
                check(same, "%s: the deployed code is the repository's, byte for byte (%s)" % (fn, ", ".join(names)))
            except Exception as e:  # noqa: BLE001
                check(False, "%s could not be read: %s" % (fn, type(e).__name__))
        try:
            s = sched.get_schedule(Name=SCHEDULE)
            check(s.get("State") == "ENABLED" and s.get("ScheduleExpression") == "cron(40 13 * * ? *)", "the bank's schedule: %s %s (%s)" % (s.get("ScheduleExpression"), s.get("State"), s.get("ScheduleExpressionTimezone")))
        except Exception as e:  # noqa: BLE001
            check(False, "the bank's schedule could not be read: %s" % type(e).__name__)
        if fails:
            r.fail("nothing was changed and no engine was run")
            return

        r.section("B. the bucket's schedule manifest")
        repo = json.loads((ROOT / MANIFEST).read_text(encoding="utf-8"))
        wanted = [x for x in repo["schedules"] if x["name"] == SCHEDULE]
        check(len(wanted) == 1, "the repository's manifest declares %s" % SCHEDULE)
        live_text = s3.get_object(Bucket=BUCKET, Key=MANIFEST)["Body"].read().decode("utf-8")
        live = json.loads(live_text)
        have = [x["name"] for x in live.get("schedules") or []]
        if SCHEDULE in have:
            r.log("the bucket's copy already declares it (%d schedules): not changed" % len(have))
        elif wanted and not fails:
            stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            s3.put_object(Bucket=PRIVATE, Key="backups/schedule-manifest/%s/schedule-manifest.before.json" % stamp, Body=live_text.encode("utf-8"), ContentType="application/json")
            live["schedules"] = list(live.get("schedules") or []) + wanted
            s3.put_object(Bucket=BUCKET, Key=MANIFEST, Body=(json.dumps(live, indent=1, ensure_ascii=False) + "\n").encode("utf-8"), ContentType="application/json", CacheControl="no-cache")
            back = json.loads(s3.get_object(Bucket=BUCKET, Key=MANIFEST)["Body"].read())
            names = [x["name"] for x in back["schedules"]]
            check(SCHEDULE in names and len(names) == len(have) + 1 and len(set(names)) == len(names) and back.get("rules") == json.loads(live_text).get("rules"),
                  "the bucket's manifest now declares %s; its rules and its other %d schedules are as they were (previous copy under s3://%s/backups/schedule-manifest/%s/)" % (SCHEDULE, len(have), PRIVATE, stamp))
        if fails:
            return

        r.section("C. the bank, once")
        before = json.loads(gzip.decompress(s3.get_object(Bucket=BUCKET, Key=JOINED)["Body"].read()))
        t0 = time.time()
        resp = lam.invoke(FunctionName=BANK, InvocationType="RequestResponse", Payload=b"{}")
        out = json.loads(resp["Payload"].read() or b"{}")
        r.log("ran %.0f s; status %s; function error %s; returned %s" % (time.time() - t0, resp.get("StatusCode"), resp.get("FunctionError"), json.dumps(out)[:700]))
        if not check(out.get("ok") is True and not resp.get("FunctionError"), "the bank ran from inside AWS: the SEC's index was read (%s archives advertised), %s held, %s banked now, %s request(s) to the SEC" % (
                out.get("advertised"), out.get("held"), out.get("banked_now"), out.get("asked"))):
            r.fail("the desk engine was not run")
            return
        after = json.loads(gzip.decompress(s3.get_object(Bucket=BUCKET, Key=JOINED)["Body"].read()))
        check(out.get("complete") and after["generated_at"] > before["generated_at"] and (out.get("banked_now") > 0 or (after["dates"], after["cols"]) == (before["dates"], before["cols"])),
              "its table is stamped again (%s) and reads as the fill left it: %s dates to %s" % (after["generated_at"], format(len(after["dates"]), ","), after["last"]))

        r.section("D. the desk engine 1.3.0, once")
        was = json.loads(s3.get_object(Bucket=BUCKET, Key="data/fails-to-deliver.json")["Body"].read())
        t0 = time.time()
        resp = lam.invoke(FunctionName=DESK, InvocationType="RequestResponse", Payload=b"{}")
        out = json.loads(resp["Payload"].read() or b"{}")
        r.log("ran %.0f s; status %s; function error %s" % (time.time() - t0, resp.get("StatusCode"), resp.get("FunctionError")))
        r.log("returned: %s" % json.dumps({k: v for k, v in out.items() if k not in ("headline", "boards")})[:1100])
        if not check(out.get("ok") is True and not resp.get("FunctionError") and out.get("version") == "1.3.0", "the run completed as 1.3.0"):
            return
        check((out.get("market_history") or {}).get("ok") is True and (out.get("dealers") or {}).get("ok") is True, "the record since 2004 was built, and the dealers layer as before: %s" % json.dumps(out.get("market_history")))

        r.section("E. what was published")
        desk = json.loads(s3.get_object(Bucket=BUCKET, Key="data/fails-to-deliver.json")["Body"].read())
        h, hb = desk["headline"], was["headline"]
        check(desk["version"] == "1.3.0" and desk["generated_at"] > was["generated_at"], "the desk is the new run's (%s, %s)" % (desk["version"], desk["generated_at"][:19]))
        check(desk["as_of"] == was["as_of"] and (h["securities"], h["shares"], round(h["usd"])) == (hb["securities"], hb["shares"], round(hb["usd"])),
              "the latest settlement date reads as it did: %s, %s securities" % (desk["as_of"], format(h["securities"], ",")))
        check(sorted(set(was) - set(desk)) == [] and sorted(set(desk) - set(was)) == ["market_history"] and desk["dealers"]["ok"] is True and desk["history"] == was["history"],
              "the desk gained one block, 'market_history', and lost none; each symbol's own series is where it was")
        raw = s3.get_object(Bucket=BUCKET, Key=MARKET)["Body"].read()
        doc = json.loads(raw)
        dates, cols = doc["dates"], doc["cols"]
        r.log("%s: %s B; engine %s; generated %s; quality %s" % (MARKET, format(len(raw), ","), doc.get("version"), doc["generated_at"][:19], json.dumps(doc["quality"])))
        check(doc["generated_at"] == desk["generated_at"] and desk["market_history"]["ok"] is True and desk["market_history"]["last"] == doc["last"], "written by this run and named by the desk")
        check(len(dates) >= 5659 and dates[0] == "2004-03-22" and all(len(v) == len(dates) for v in cols.values()) and all(len(v) == len(dates) for v in doc["avg"].values()),
              "%s settlement dates from %s to %s, every column whole" % (format(len(dates), ","), dates[0], dates[-1]))
        at = dates.index
        check((cols["n10k"][at("2008-09-22")], cols["n10k"][at("2020-03-24")], cols["n13"][at("2008-07-21")], cols["n"][at("2008-09-15")], cols["n"][at("2008-09-16")]) == (4198, 1775, 1427, None, 11316),
              "the known dates read as the SEC's files have them: 2008-09-22 4,198 securities failing 10,000 shares or more (the most ever); 2020-03-24 1,775; 1,427 failing 13 dates in a row on 2008-07-21; every balance listed from 2008-09-16 (11,316)")
        check(not doc["quality"]["late"] and doc["quality"]["complete"], "the newest date (%s) is %s days old: not late; %s archives, complete" % (doc["last"], doc["quality"]["days_old"], doc["quality"]["archives"]))
        r.log("headline: %s" % json.dumps(doc["headline"]))
        for s in doc["series"]:
            now = doc["now"].get(s["key"]) or {}
            r.log("  %-32s %14s | month %12s | normal %12s | x%-5s | 5y rank %-4s | %s" % (s["name"], format(now.get("value") or 0, ","), now.get("avg"), now.get("normal"), now.get("x"), now.get("rank"), now.get("level")))
        r.log("alarms by series and level: %s" % json.dumps(doc["alarm_counts"]))
        for a in [a for a in doc["alarms"] if a["series"] in ("n10k", "n5", "n13") and a["level"] >= 2]:
            r.log("    %-5s %s .. %s: %s dates, %s, %sx normal at most, %s on %s" % (a["series"], a["from"], a["to"], a["dates"], ("normal", "elevated", "high", "extreme")[a["level"]], a["peak_x"], format(a["peak"], ","), a["peak_date"]))
        check("cusip" not in raw.decode("utf-8").lower(), "the published record names no identifier of a security")
        fx = {"made_by": "justhodl-fails-to-deliver %s, its own first run (ops 7252)" % doc.get("version"), "market": doc, "desk_market_history": desk["market_history"]}
        packed = gzip.compress(json.dumps(fx, separators=(",", ":")).encode("utf-8"), 9, mtime=0)
        text = base64.b64encode(packed).decode("ascii")
        r.lines.append("<!-- DATA market-history-fixture %d bytes" % len(packed))
        r.lines.extend(text[i:i + 160] for i in range(0, len(text), 160))
        r.lines.append("DATA-END -->")
        r.kv(failures=len(fails), dates=len(dates), last=dates[-1], level=doc["headline"]["level"])


if __name__ == "__main__":
    main()
