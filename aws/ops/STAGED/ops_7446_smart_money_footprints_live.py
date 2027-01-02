#!/usr/bin/env python3
"""ops 7446 - APPLY ONCE: smart money footprints go live.

Khalid, 2026-12-11 18:41 UTC: "Audit my system and add anything thats necessary to track smart money. Buying and
selling and accumulation ... add whatever necessary to smart money foot prints."

  A. what is deployed: the repository's code, byte for byte, in justhodl-campaign-scan 1.1.0 (now also writes every
     scanned symbol's tape accumulation read, data/campaign-scan/tape.json) and the new
     justhodl-smart-money-footprints; the footprints' daily schedule exists
  B. the bucket's engine list and schedule list gain the footprints engine (previous copies backed up privately)
  C. a failed scheduled run of the footprints is not retried
  D. the campaign scan runs once (its document backed up privately first) and the tape table is checked
  E. the footprints run once as a dry run (writes nothing); only when the dry run is sound do they run for real,
     and the published files are checked, read as a stranger would

NEVER re-run as a check: ops 7447 is the read-only check.
"""
from datetime import datetime, timezone
from pathlib import Path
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
NAME = "ops_7446_smart_money_footprints_live"
BUCKET, PRIVATE = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
ENGINES, SCHEDULES = "data/engine-manifest.json", "config/schedule-manifest.json"
FP, CS = "justhodl-smart-money-footprints", "justhodl-campaign-scan"
SCHEDULE, CRON = "justhodl-smart-money-footprints-daily", "cron(50 22 * * ? *)"
FUNCS = {CS: ("lambda_function.py", "leaders_tape.py", "chart_scans.py"), FP: ("lambda_function.py", "fp_build.py")}


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"https?://[\w.-]*workers\.dev[^\s\"']*", "<edge>", text)
    text = re.sub(r"(?<![\d.])\d{12}(?![\d.])", "<account>", text)
    return re.sub(r"\b[A-Za-z0-9_\-]{48,}\b", "<long token>", text).replace("\n", " ")


def stranger(key):
    try:
        with urllib.request.urlopen(urllib.request.Request("https://%s.s3.amazonaws.com/%s" % (BUCKET, key), headers={"User-Agent": "JustHodl-ops/1.0"}), timeout=30) as resp:
            return resp.status
    except urllib.error.HTTPError as e:
        return e.code


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=960, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        def doc(key):
            return json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())

        r.heading("ops 7446 - smart money footprints go live (apply once)")
        r.section("A. what is deployed")
        for fn, files in FUNCS.items():
            try:
                info = lam.get_function(FunctionName=fn)
                with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:     # signed address: never logged
                    z = zipfile.ZipFile(io.BytesIO(resp.read()))
                held = set(z.namelist())
                same = all(n in held and z.read(n) == (ROOT / "aws/lambdas" / fn / "source" / n).read_bytes() for n in files)
                cfg = info["Configuration"]
                r.log("%s: code of %s; %s; %s MB, %s s" % (fn, str(cfg.get("LastModified"))[:19], cfg.get("State"), cfg.get("MemorySize"), cfg.get("Timeout")))
                check(same and cfg.get("State") == "Active", "%s runs the repository's code byte for byte (%s) and is Active" % (fn, ", ".join(files)))
            except Exception as e:  # noqa: BLE001
                check(False, "%s could not be read: %s" % (fn, type(e).__name__))
        sched_live = {}
        try:
            sched_live = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name=SCHEDULE)
            check(sched_live.get("State") == "ENABLED" and sched_live.get("ScheduleExpression") == CRON and sched_live.get("Target", {}).get("Arn", "").endswith(":function:" + FP),
                  "schedule %s: %s %s, %s (once a day)" % (SCHEDULE, sched_live.get("ScheduleExpression"), sched_live.get("ScheduleExpressionTimezone"), sched_live.get("State")))
        except Exception as e:  # noqa: BLE001
            check(False, "the schedule %s could not be read: %s" % (SCHEDULE, type(e).__name__))
        if fails:
            r.fail("nothing was changed and nothing was run")
            raise SystemExit(1)

        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        r.section("B. the bucket's engine list and schedule list")
        try:
            body = (ROOT / "engine-manifest.json").read_bytes()
            mine = json.loads(body)["engines"]
            old_raw = s3.get_object(Bucket=BUCKET, Key=ENGINES)["Body"].read()
            old = json.loads(old_raw)["engines"]

            def names_of(e):
                return set(e if isinstance(e, dict) else [x.get("engine") for x in e])
            gained, lost = sorted(names_of(mine) - names_of(old)), sorted(names_of(old) - names_of(mine))
            if old_raw == body:
                r.log("the bucket's engine list is already the repository's (%d engines)" % len(mine))
            elif lost or gained not in ([FP], []):
                r.warn("the two lists differ by more than this engine (gained %s, no longer named %s): left as it is" % (gained[:6], lost[:6]))
            else:
                s3.put_object(Bucket=PRIVATE, Key="backups/engine-manifest/%s/engine-manifest.before.json" % stamp, Body=old_raw, ContentType="application/json")
                s3.put_object(Bucket=BUCKET, Key=ENGINES, Body=body, ContentType="application/json", CacheControl="max-age=900")
                check(s3.get_object(Bucket=BUCKET, Key=ENGINES)["Body"].read() == body, "the bucket's engine list is the repository's: %d engines (previous copy backed up under %s)" % (len(mine), stamp))
        except Exception as e:  # noqa: BLE001
            r.warn("the bucket's engine list was not refreshed: %s" % type(e).__name__)
        try:
            want = next(s for s in json.loads((ROOT / SCHEDULES).read_text())["schedules"] if s["name"] == SCHEDULE)
            live_raw = s3.get_object(Bucket=BUCKET, Key=SCHEDULES)["Body"].read()
            live = json.loads(live_raw)
            have = [s for s in live.get("schedules") or [] if s.get("name") == SCHEDULE]
            if have == [want]:
                r.log("the bucket's schedule list already declares %s" % SCHEDULE)
            elif have:
                r.warn("the bucket's schedule list declares %s differently: left as it is" % SCHEDULE)
            elif sched_live.get("ScheduleExpression") != want["expr"]:
                r.warn("the live schedule does not match the declared one: the bucket's schedule list is left as it is")
            else:
                live["schedules"].append(want)
                s3.put_object(Bucket=PRIVATE, Key="backups/schedule-manifest/%s/schedule-manifest.before.json" % stamp, Body=live_raw, ContentType="application/json")
                s3.put_object(Bucket=BUCKET, Key=SCHEDULES, Body=json.dumps(live, indent=1, ensure_ascii=False).encode("utf-8"), ContentType="application/json")
                back = json.loads(s3.get_object(Bucket=BUCKET, Key=SCHEDULES)["Body"].read())
                check([s for s in back["schedules"] if s.get("name") == SCHEDULE] == [want],
                      "the bucket's schedule list now declares %s (%d schedules; previous copy backed up under %s)" % (SCHEDULE, len(back["schedules"]), stamp))
        except Exception as e:  # noqa: BLE001
            r.warn("the bucket's schedule list was not changed: %s" % type(e).__name__)

        r.section("C. retries")
        try:
            lam.put_function_event_invoke_config(FunctionName=FP, MaximumRetryAttempts=0)
            r.ok("a failed scheduled run of %s is not retried" % FP)
        except Exception as e:  # noqa: BLE001
            r.warn("retries could not be set to none: %s" % type(e).__name__)

        r.section("D. the campaign scan runs once and writes the tape table")
        try:
            before = s3.get_object(Bucket=BUCKET, Key="data/campaign-scan.json")["Body"].read()
            s3.put_object(Bucket=PRIVATE, Key="backups/smart-money-footprints-%s/data__campaign-scan.json" % stamp, Body=before, ContentType="application/json")
            r.log("backed up data/campaign-scan.json (%d bytes) under backups/smart-money-footprints-%s" % (len(before), stamp))
        except Exception as e:  # noqa: BLE001
            check(False, "data/campaign-scan.json could not be backed up (%s): nothing run" % type(e).__name__)
            raise SystemExit(1)
        t0 = time.time()
        resp = lam.invoke(FunctionName=CS, InvocationType="RequestResponse", Payload=json.dumps({"trigger": "ops-7446"}).encode())
        out = resp["Payload"].read().decode("utf-8", "replace")
        r.log("%s ran %.0f s; function error %s; answer %s" % (CS, time.time() - t0, resp.get("FunctionError"), clean(out)[:600]))
        try:
            camp, tape = doc("data/campaign-scan.json"), doc("data/campaign-scan/tape.json")
            cols = tape.get("columns") or []
            at = {c: i for i, c in enumerate(cols)}
            rows = tape.get("rows") or []
            scored = [x for x in rows if x[at["score"]] is not None]
            stocks = [x for x in scored if x[at["kind"]] == "stock"]
            check(not resp.get("FunctionError") and camp.get("version") == "1.1.0" and len(rows) == (camp.get("universe") or {}).get("scanned") and len(stocks) > 2500,
                  "the campaign scan (%s, as of %s) wrote %d tape reads, %d of them stocks; tape summary %s"
                  % (camp.get("version"), tape.get("as_of"), len(rows), len(stocks), json.dumps((camp.get("tape") or {}).get("bands"))))
            r.log("   accumulation share %s%%, distribution share %s%% of %s stocks" % ((camp.get("tape") or {}).get("accumulation_share_pct"), (camp.get("tape") or {}).get("distribution_share_pct"), (camp.get("tape") or {}).get("stocks")))
            for t in ("NVDA", "AAPL", "MSFT", "SPY", "TSLA"):
                hit = next((x for x in rows if x[0] == t), None)
                if hit:
                    r.log("   %s: tape %s %s, cmf21 %s, ud50 %s, obv63 %s, delta_21 %s" % (t, hit[at["score"]], hit[at["label"]], hit[at["cmf21"]], hit[at["ud50"]], hit[at["obv63"]], hit[at["delta_21"]]))
        except Exception as e:  # noqa: BLE001
            check(False, "the tape table could not be read: %s %s" % (type(e).__name__, str(e)[:200]))
        if fails:
            r.fail("the footprints were not run")
            r.kv(status="RED")
            sys.exit(1)

        r.section("E. the footprints: a dry run, then the first run")
        t0 = time.time()
        resp = lam.invoke(FunctionName=FP, InvocationType="RequestResponse", Payload=json.dumps({"dry_run": True, "trigger": "ops-7446-dry"}).encode())
        dry = json.loads(resp["Payload"].read() or b"{}")
        r.log("dry run %.0f s; function error %s" % (time.time() - t0, resp.get("FunctionError")))
        for s in dry.get("sources") or []:
            r.log("   source %s: used %s, %s days old%s" % (s[0], s[1], s[2], "" if s[1] else " (%s)" % s[3]))
        r.log("   market %s" % json.dumps(dry.get("market")))
        r.log("   top buying %s" % dry.get("top_buying"))
        r.log("   top selling %s" % dry.get("top_selling"))
        used = {s[0]: s[1] for s in dry.get("sources") or []}
        sound = (not resp.get("FunctionError") and (dry.get("stocks") or 0) >= 1500 and all(used.get(k) for k in ("tape", "campaign", "inst13f", "own", "etf"))
                 and dry.get("top_buying") and dry.get("top_selling"))
        if not check(sound, "the dry run is sound: %s stocks scored, %s signals would be logged, %s s" % (dry.get("stocks"), dry.get("signals_would_log"), dry.get("run_seconds"))):
            r.log(clean(json.dumps(dry))[:1500])
            r.kv(status="RED")
            sys.exit(1)
        t0 = time.time()
        resp = lam.invoke(FunctionName=FP, InvocationType="RequestResponse", Payload=json.dumps({"trigger": "first-light"}).encode())
        out = json.loads(resp["Payload"].read() or b"{}")
        r.log("first run %.0f s; function error %s; answer %s" % (time.time() - t0, resp.get("FunctionError"), clean(json.dumps(out))[:600]))
        try:
            d = doc("data/smart-money-footprints.json")
            st = doc("data/smart-money-footprints/stocks.json")
            hist = doc("data/smart-money-footprints/history.json")
            nv = doc("data/smart-money-footprints/t/NVDA.json")
            check(not resp.get("FunctionError") and out.get("stocks", 0) >= 1500 and len(st.get("rows") or []) == out.get("stocks") and hist.get("rows"),
                  "published: %s stocks as of %s; %s signals logged; %s stock files" % (out.get("stocks"), d.get("as_of"), out.get("signals"), out.get("stock_files")))
            m = d.get("market") or {}
            r.log("   footprints over $1B: %s" % json.dumps(m.get("footprints")))
            r.log("   13F: %s" % json.dumps({k: v for k, v in (m.get("institutions_13f") or {}).items() if k != "sectors"}))
            r.log("   funds: %s; ETFs: %s" % (json.dumps(m.get("funds_nport")), json.dumps(m.get("etf_flows"))))
            r.log("   insiders: %s" % json.dumps({k: v for k, v in (m.get("insiders") or {}).items() if k != "stakes_by_what"}))
            r.log("   dark pool: %s; COT: %s" % (json.dumps(m.get("dark_pool")), json.dumps(m.get("cot"))[:700]))
            for b in ("buying", "selling", "confluence_buying", "insider_buying", "turned_buying"):
                r.log("   board %s (%d): %s" % (b, len(d["boards"].get(b) or []), ", ".join("%s %+.0f" % (x["t"], x["score"]) for x in (d["boards"].get(b) or [])[:12])))
            r.log("   sectors: %s" % ", ".join("%s %s" % (s["sector"], s["weighted"]) for s in d.get("sectors") or []))
            r.log("   NVDA: %s %s; %s" % (nv.get("score"), nv.get("verdict"), "; ".join("%s %s" % (k, v.get("why")) for k, v in (nv.get("legs") or {}).items())))
            for key in ("data/smart-money-footprints.json", "data/smart-money-footprints/stocks.json", "data/smart-money-footprints/t/NVDA.json", "data/smart-money-footprints/history.json", "data/campaign-scan/tape.json"):
                check(stranger(key) == 200, "a stranger can read %s: 200" % key)
        except Exception as e:  # noqa: BLE001
            check(False, "the published files could not be read: %s %s" % (type(e).__name__, str(e)[:200]))
        r.section("Verdict")
        r.kv(status="RED" if fails else "GREEN")
        if fails:
            r.fail("%d check(s) failed" % len(fails))
            sys.exit(1)
        r.ok("smart money footprints are live")


if __name__ == "__main__":
    main()
