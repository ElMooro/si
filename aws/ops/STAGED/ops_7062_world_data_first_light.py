#!/usr/bin/env python3
"""ops 7062 - FIRST LIGHT of the world-data engine (APPLY).

After deploy-lambdas has created justhodl-world-data with its schedule, this op
  1. checks the function, the code it holds (byte for byte against the repo) and its schedule, and sets a failed run not
     to retry itself;
  2. adds the one schedule to the deployed schedule manifest (nothing else in it is touched; backup in the private bucket);
  3. starts the engine ONCE and waits for its index: it converts the World Bank bank's indicators and the IMF's World
     Economic Outlook into one document each (what it does not reach in its time, its own next run converts);
  4. reads what it wrote: the index, the list, and a sample of documents checked cell by cell against the banks' files.
The engine is started at most once by this op: when its index is already in the bucket it is not started again.
NEVER use this op as a follow-up check of the engine's own runs.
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
NAME = "ops_7062_world_data_first_light"
REGION, LIVE, PRIVATE = "us-east-1", "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED, MANIFEST = "justhodl-world-data", "justhodl-world-data-daily", "config/schedule-manifest.json"
OUT, WB_BANK, IMF_FILE = "data/world-data/", "data/warm/worldbank-full/", "data/warm/imf-full/src/WEO.xml.gz"
OUT_KEY, LIST_KEY = OUT + "index.json", OUT + "list.json"
WAIT_S = 840
MODULES = ("lambda_function.py", "wd_build.py")
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def fn_of(arn):
    return str(arn or "").split(":function:")[-1].split(":")[0]


def entries(m):
    return {(e["kind"], e["name"]): e for sec in ("rules", "schedules") for e in m.get(sec, [])}


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    s3 = boto3.client("s3", region_name=REGION)
    lam = boto3.client("lambda", region_name=REGION)
    lam_once = boto3.client("lambda", region_name=REGION, config=Config(retries={"max_attempts": 0}, read_timeout=240, connect_timeout=20))
    sch = boto3.client("scheduler", region_name=REGION)
    now = datetime.now(timezone.utc)
    fails = []
    with report(NAME) as r:
        def say(text, limit=1700):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1800])
            if not ok:
                fails.append(text)
            return ok

        def stop(text):
            r.fail(clean(text)[:900])
            r.kv(failed_checks=len(fails) + 1)
            raise SystemExit(1)

        def held(key):
            try:
                return s3.head_object(Bucket=LIVE, Key=key)
            except Exception:                    # noqa: BLE001
                return None

        r.heading("7062 - world data: first light, %s" % now.isoformat(timespec="minutes"))

        r.section("1. The function, its code, its schedule")
        try:
            cf = lam.get_function_configuration(FunctionName=FN)
        except Exception as e:                   # noqa: BLE001
            stop("%s is not deployed yet (%s): wait for deploy-lambdas, then run this op again" % (FN, type(e).__name__))
        cfg = json.loads((ROOT / "aws/lambdas" / FN / "config.json").read_text(encoding="utf-8"))
        env = (cf.get("Environment") or {}).get("Variables", {})
        say("%s: %s, %s MB, %s s, state %s, last update %s, code changed %s" % (FN, cf.get("Runtime"), cf.get("MemorySize"), cf.get("Timeout"), cf.get("State"), cf.get("LastUpdateStatus"), str(cf.get("LastModified"))[:19]))
        if cf.get("State") != "Active" or cf.get("LastUpdateStatus") not in (None, "Successful") or cf.get("Runtime") != cfg["runtime"] or cf.get("MemorySize") != cfg["memory"] or cf.get("Timeout") != cfg["timeout"] \
                or cf.get("Handler") != cfg["handler"] or any(env.get(k) != v for k, v in cfg["env"].items()):
            stop("the function is not Active or differs from its config.json: nothing is run")
        with urllib.request.urlopen(lam.get_function(FunctionName=FN)["Code"]["Location"], timeout=60) as resp:
            zf = zipfile.ZipFile(io.BytesIO(resp.read()))
        src = ROOT / "aws/lambdas" / FN / "source"
        same = [m for m in MODULES if m in zf.namelist() and zf.read(m).decode("utf-8") == (src / m).read_text(encoding="utf-8")]
        if not check(len(same) == len(MODULES), "the function holds the repo's %d modules, byte for byte: %s" % (len(MODULES), same)):
            stop("the deployed code is not the repo's: wait for deploy-lambdas, then run this op again. Nothing is run")
        try:
            live = sch.get_schedule(Name=SCHED, GroupName="default")
        except Exception as e:                   # noqa: BLE001
            stop("the schedule %s is missing (%s)" % (SCHED, type(e).__name__))
        sc = cfg["eventbridge_scheduler"]
        if live.get("ScheduleExpression") != sc["cron"] or fn_of((live.get("Target") or {}).get("Arn")) != FN or live.get("State") != "ENABLED":
            stop("the live schedule differs from config.json: %s %s -> %s" % (live.get("ScheduleExpression"), live.get("State"), fn_of((live.get("Target") or {}).get("Arn"))))
        try:
            attempts = lam.get_function_event_invoke_config(FunctionName=FN).get("MaximumRetryAttempts")
        except Exception:                        # noqa: BLE001 - none set: Lambda's default is two retries
            attempts = None
        if attempts != 0:
            lam.put_function_event_invoke_config(FunctionName=FN, MaximumRetryAttempts=0, MaximumEventAgeInSeconds=900)
            say("a failed run was set to be retried %s by Lambda itself; now 0: a run that fails waits for the next day" % ("twice (the default)" if attempts is None else attempts))
        r.ok("the function and %s %s (%s, target %s) match config.json; once a day, no self-retry, no request to any provider" % (SCHED, live.get("ScheduleExpression"), live.get("ScheduleExpressionTimezone"), FN))

        r.section("2. The deployed schedule manifest gains this one schedule (nothing else in it is touched)")
        repo_text = (ROOT / MANIFEST).read_text(encoding="utf-8")
        old_text = s3.get_object(Bucket=LIVE, Key=MANIFEST)["Body"].read().decode("utf-8")
        a = entries(json.loads(old_text))
        if ("scheduler", SCHED) in a:
            e = a[("scheduler", SCHED)]
            check(e["expr"] == live.get("ScheduleExpression") and e["state"] == "ENABLED", "the deployed manifest already declares %s %s" % (SCHED, e["expr"]))
        else:
            m = re.search(r'  \{\n   "expr": "[^"\n]*",\n   "group": "default",\n   "kind": "scheduler",\n   "name": "%s",\n.*?\n  \}' % re.escape(SCHED), repo_text, re.S)
            tail = "\n ]\n}\n"
            if not m or not old_text.endswith("  }" + tail):
                stop("the entry was not found in the repo's manifest, or the deployed manifest does not end as expected: nothing is uploaded")
            new_text = old_text[:-len(tail)] + ",\n" + m.group(0) + tail
            b = entries(json.loads(new_text))
            e = b.get(("scheduler", SCHED)) or {}
            if set(b) - set(a) != {("scheduler", SCHED)} or any(a[k] != b[k] for k in a) or e.get("expr") != live.get("ScheduleExpression") or fn_of(e["targets"][0]["arn"]) != FN:
                stop("the patched manifest is not the deployed one plus this schedule: nothing is uploaded")
            stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
            s3.put_object(Bucket=PRIVATE, Key="backups/schedule-manifest/%s/schedule-manifest.json" % stamp, Body=old_text.encode("utf-8"), ServerSideEncryption="AES256")
            s3.put_object(Bucket=LIVE, Key=MANIFEST, Body=new_text.encode("utf-8"), ContentType="application/json", CacheControl="no-cache")
            r.ok("manifest uploaded: %d entries + %s %s; backup backups/schedule-manifest/%s/ in the private bucket" % (len(a), SCHED, e["expr"], stamp))

        def doc_of(key):
            body = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
            return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)

        ran = None
        if held(OUT_KEY):
            r.section("3. The engine is already lit")
            r.ok("%s is in the bucket (written %s): the engine is NOT started again by this op" % (OUT_KEY, held(OUT_KEY)["LastModified"].strftime("%Y-%m-%d %H:%M:%S")))
        else:
            r.section("3. First light: one run")
            ran = datetime.now(timezone.utc)
            resp = lam_once.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
            say("started ONCE by hand at %s UTC (accepted: %s); a run this long is watched by what it writes, not by holding the call open" % (ran.strftime("%H:%M:%S"), resp.get("StatusCode")))
            deadline = time.time() + WAIT_S
            while time.time() < deadline and not held(OUT_KEY):
                time.sleep(15)
            h = held(OUT_KEY)
            if not h:
                stop("no index after %d s: the run did not finish in the time watched. Read its log before anything else; do NOT start it again blindly" % WAIT_S)
            r.ok("its index was written at %s UTC, %.0f s after the start" % (h["LastModified"].strftime("%H:%M:%S"), (h["LastModified"] - ran).total_seconds()))

        r.section("4. What it wrote")
        sys.path.insert(0, str(ROOT / "aws/lambdas" / FN / "source"))
        import wd_build as B
        idx, lst = doc_of(OUT_KEY), doc_of(LIST_KEY)
        c = idx["counts"]
        say("the index: %s" % json.dumps(c))
        say("sources: %s" % json.dumps(idx["sources"])[:700])
        check(idx["schema"] == "world-data.v1" and c["wb"] >= 15000 and c["imf"] >= 40 and len(lst["rows"]) == c["indicators"] == c["wb"] + c["imf"] and idx["list"]["rows"] == c["indicators"],
              "%d indicators have a document: %d of the World Bank's %d (%d have no figure for any economy, %d did not open) and %d of the IMF's" % (
                  c["indicators"], c["wb"], c["wb_in_bank"], c["wb_without_a_figure"], c["wb_unreadable"], c["imf"]))
        if c["wb_left"]:
            say("%d World Bank indicators were not reached in this run's time: the engine's own run at 04:40 UTC converts them; the list already names only what has a document" % c["wb_left"])
        else:
            r.ok("every indicator of the bank was reached in the one run")
        feat = [(it[0], it[1]) for g in idx["featured"] for it in g["items"]]
        check(len(feat) >= 40 and len(idx["places"]) >= 200, "the short list a page opens with has %d indicators in %d groups; %d economies in the World Bank's table" % (len(feat), len(idx["featured"]), len(idx["places"])))
        n, total, token = 0, 0, None
        while True:
            kw = {"Bucket": LIVE, "Prefix": OUT, "MaxKeys": 1000}
            if token:
                kw["ContinuationToken"] = token
            page = s3.list_objects_v2(**kw)
            for o in page.get("Contents", []):
                if o["Key"].startswith(OUT + "wb/") or o["Key"].startswith(OUT + "imf/"):
                    n += 1
                    total += o["Size"]
            token = page.get("NextContinuationToken")
            if not token:
                break
        check(n == c["indicators"], "%d documents are in the bucket, %.2f GB in all (the index names %d)" % (n, total / 1e9, c["indicators"]))
        bank = doc_of(WB_BANK + "_state/state.json")["have"]
        places = idx["places"]
        import random
        rows = {(x[0], x[1]): x for x in lst["rows"]}
        sample = [k for k in feat if k[0] == "wb"][:14] + random.Random(5).sample(sorted(k for k in rows if k[0] == "wb"), 26)
        bad = []
        for _, code in sample:
            stored = doc_of(OUT + rows[("wb", code)][9])
            fresh = B.wb_doc(code, B.wb_table(s3.get_object(Bucket=LIVE, Key="%ssrc/%s.zip" % (WB_BANK, code))["Body"].read()), None, places)
            if fresh is None or any(stored.get(k) != fresh.get(k) for k in ("periods", "rows", "others", "names", "name", "note", "org", "updated", "counts")) or stored["bank"]["sha"] != bank[code]["sha"]:
                bad.append(code)
        check(not bad, "%d World Bank documents, re-cut here from the bank's own files, are equal to what the engine wrote, figure for figure (%d differ %s)" % (len(sample), len(bad), bad[:5]))
        idocs, _, hdr = B.imf_docs(gzip.decompress(s3.get_object(Bucket=LIVE, Key=IMF_FILE)["Body"].read()).decode("utf-8", "replace"))
        ibad = [d["id"] for d in idocs if any(doc_of(OUT + "imf/%s.json" % B.safe(d["id"])).get(k) != d.get(k) for k in ("periods", "rows", "others", "names", "name", "projection_from", "scale"))]
        check(not ibad and len(idocs) == c["imf"], "all %d IMF documents equal the World Economic Outlook file the bank keeps (published %s; %d differ)" % (len(idocs), (hdr.get("publication_date") or "")[:10], len(ibad)))
        us = doc_of(OUT + "imf/GGXWDG_NGDP.json")
        say("United States, general government gross debt %% of GDP: %s; projections from %s" % (list(zip(us["periods"][-8:], us["rows"]["USA"][-8:])), us["projection_from"]))
        res = doc_of(OUT + "wb/FI.RES.TOTL.CD.json")
        top = sorted(((v[-2] if v[-1] is None else v[-1]) or 0, k) for k, v in res["rows"].items())[-5:]
        say("largest reserves in the newest two years (%s): %s" % (res["periods"][-2:], [(k, "%.0f bn" % (v / 1e9)) for v, k in reversed(top)]))
        text = json.dumps(idx) + json.dumps(us)
        check("\x40" not in text and "CONTACT" not in text, "nothing in the index that should not be published")
        try:
            def served(path):
                req = urllib.request.Request(BASE + "/" + path + "?t=%d" % (time.time() * 1000), headers={"User-Agent": UA, "Cache-Control": "no-cache", "Accept-Encoding": "gzip"})
                with urllib.request.urlopen(req, timeout=40) as resp:
                    body = resp.read()
                return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)
            a, b = served(OUT_KEY), served(OUT + "imf/PCPIPCH.json")
            check(a.get("generated_at") == idx["generated_at"] and b.get("id") == "PCPIPCH" and len(b["rows"]) >= 150, "the site hands out the index (%s) and a document (inflation, %d economies)" % (a.get("generated_at"), len(b["rows"])))
        except Exception as exc:                 # noqa: BLE001
            check(False, "the site does not hand out the documents yet: %s" % str(exc)[:160])
        r.kv(failed_checks=len(fails), ran=ran.isoformat(timespec="seconds") if ran else "", indicators=c["indicators"], wb=c["wb"], imf=c["imf"], left=c["wb_left"], gb=round(total / 1e9, 2))
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("world data is in the bucket: %d indicators" % c["indicators"])


if __name__ == "__main__":
    main()
