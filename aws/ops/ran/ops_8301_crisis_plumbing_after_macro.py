"""ops 8301 - Crisis Plumbing Research: refresh after the macro feed, catch-up run, first run of the new visuals engine.

Khalid, 2026-12-16 05:02 UTC: "I think this engine needs your attention and you need to add visuals to help digest the
data easier" (page showed 9 of 62 measurements current and every comparison withheld).

Measured by ops 8300: justhodl-crisis-plumbing fires at 15:42:06 UTC and finishes by 15:42:35, while
justhodl-daily-report-v3's daily acquisition runs 15:31:43 to 15:37-15:43 and writes data/report-measurements.json at
15:37:46-15:42:55. So the packet has compiled the day before's macro rows every day and the page aged them out.

1. Retime the rule justhodl-crisis-plumbing-refresh cron(42 15 * * ? *) -> cron(0 16 * * ? *) (17 minutes after the
   latest write in 12 days). Through scripts/cadence_apply (drift check, private backup, read-back); the bucket copy of
   config/schedule-manifest.json changes for this one entry only (backed up first). Still once a day.
2. Wait for justhodl-crisis-plumbing-visuals to deploy; add its schedule to the bucket copy of the manifest.
3. Catch-up: run justhodl-crisis-plumbing once now (today's macro rows are already written), then the visuals engine,
   and read back what each wrote."""
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "scripts"))
from ops_report import report  # noqa: E402

REGION = "us-east-1"
LIVE, PRIVATE = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
KEY = "config/schedule-manifest.json"
RULE = "justhodl-crisis-plumbing-refresh"
BEFORE = {"expr": "cron(42 15 * * ? *)", "state": "ENABLED"}
AFTER = {"expr": "cron(0 16 * * ? *)", "state": "ENABLED"}
ACTION = {"kind": "rule", "op": "retime", "name": RULE, "bus": "default", "before": BEFORE, "after": AFTER}
PACKET_FN, VIS_FN, SCHED = "justhodl-crisis-plumbing", "justhodl-crisis-plumbing-visuals", "justhodl-crisis-plumbing-visuals-daily"
PACKET, VIS = "data/crisis-plumbing.json", "data/crisis-plumbing-visuals.json"
PUSHED = datetime(2026, 12, 16, 5, 29, 0, tzinfo=timezone.utc)
T0 = time.time()
FAILED = []


def patch_manifest(text, name, before_expr, after_expr):
    """Change the expr of ONE declared entry, byte for byte everywhere else (as ops 6884). -> (new text, status)."""
    doc = json.loads(text)
    hits = [e for sec in ("rules", "schedules") for e in doc.get(sec, []) if e.get("name") == name]
    if len(hits) != 1:
        return text, "entry count %d" % len(hits)
    if hits[0].get("expr") == after_expr:
        return text, "already"
    if hits[0].get("expr") != before_expr:
        return text, "drift: declared %s" % hits[0].get("expr")
    marker = '"name": "%s"' % name
    at = text.find(marker)
    if at < 0 or text.find(marker, at + 1) >= 0:
        return text, "entry text not unique"
    start = text.rfind("{", 0, at)
    old = '"expr": "%s"' % before_expr
    pos = text.find(old, start, at)
    if pos < 0:
        return text, "expr text not found in the entry"
    new_text = text[:pos] + '"expr": "%s"' % after_expr + text[pos + len(old):]
    back = json.loads(new_text)
    others = lambda d: [e for sec in ("rules", "schedules") for e in d.get(sec, []) if e.get("name") != name]  # noqa: E731
    if others(back) != others(doc):
        return text, "patch would change more than the one expr"
    return new_text, "patched"


def wait_doc(s3, key, since, limit):
    while time.time() - T0 < limit:
        try:
            h = s3.head_object(Bucket=LIVE, Key=key)
            if h["LastModified"].timestamp() > since:
                return json.loads(s3.get_object(Bucket=LIVE, Key=key)["Body"].read())
        except Exception:  # noqa: BLE001
            pass
        time.sleep(15)
    return None


def logs_of(r, fn, since):
    try:
        ev = boto3.client("logs", region_name=REGION).filter_log_events(logGroupName="/aws/lambda/" + fn, startTime=int(since * 1000) - 5000)["events"]
        for e in ev[-25:]:
            msg = e["message"].strip()
            if msg and not msg.startswith(("START", "END")):
                r.log("log %s: %s" % (fn, msg[:300]))
    except Exception as e:  # noqa: BLE001
        r.log("logs not read: %s" % str(e)[:80])


def main():
    import cadence_apply as ca
    cfg = Config(retries={"max_attempts": 8, "mode": "standard"}, connect_timeout=10, read_timeout=120)
    ev, sch, s3, lam = (boto3.client(n, region_name=REGION, config=cfg) for n in ("events", "scheduler", "s3", "lambda"))
    with report("ops_8301_crisis_plumbing_after_macro") as r:
        r.section("1. Refresh after the macro feed")
        stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        store = ca.Store(s3, PRIVATE, "backups/crisis-plumbing-after-macro-2026-12-16/%s" % stamp)
        res = ca.apply_actions([ACTION], ev, None, store, dry_run=False, log=r.log)
        r.log("rule %s: %s -> %s : %s" % (RULE, BEFORE["expr"], AFTER["expr"], json.dumps(res)))
        status = res[0]["status"] if res else "none"
        live = ev.describe_rule(Name=RULE)
        tg = ev.list_targets_by_rule(Rule=RULE)["Targets"]
        r.log("read-back: %s | %s | targets %s" % (live.get("ScheduleExpression"), live.get("State"), [ca.fn_name(t.get("Arn")) for t in tg]))
        if status not in ("applied", "already") or live.get("ScheduleExpression") != AFTER["expr"]:
            r.fail("rule not retimed: %s" % status)
            FAILED.append("rule")
        raw = s3.get_object(Bucket=LIVE, Key=KEY)["Body"].read().decode("utf-8")
        new, how = patch_manifest(raw, RULE, BEFORE["expr"], AFTER["expr"])
        if how == "patched":
            s3.put_object(Bucket=PRIVATE, Key="backups/schedule-manifest/%s/schedule-manifest.json" % stamp, Body=raw.encode("utf-8"), ServerSideEncryption="AES256")
            s3.put_object(Bucket=LIVE, Key=KEY, Body=new.encode("utf-8"), ContentType="application/json", CacheControl="no-cache")
            r.ok("bucket manifest declares %s for %s (backup backups/schedule-manifest/%s/)" % (AFTER["expr"], RULE, stamp))
        else:
            r.log("bucket manifest for the rule: %s" % how)

        r.section("2. Visuals engine deployed and scheduled")
        ready = False
        while time.time() - T0 < 30 * 60:
            try:
                c = lam.get_function(FunctionName=VIS_FN)["Configuration"]
                at = datetime.strptime(c["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
                if at > PUSHED and c.get("State") == "Active" and c.get("LastUpdateStatus") in (None, "Successful"):
                    r.log("deployed %s, %s MB, %s s" % (c["LastModified"], c.get("MemorySize"), c.get("Timeout")))
                    ready = True
                    break
            except lam.exceptions.ResourceNotFoundException:
                pass
            time.sleep(30)
        if not ready:
            r.fail("visuals engine not deployed within 30 minutes")
            FAILED.append("deploy")
        try:
            s = sch.get_schedule(Name=SCHED)
            r.log("schedule %s: %s %s" % (SCHED, s.get("ScheduleExpression"), s.get("State")))
        except Exception as e:  # noqa: BLE001
            r.warn("schedule not read: %s" % str(e)[:100])
        try:
            raw = s3.get_object(Bucket=LIVE, Key=KEY)["Body"].read()
            m = json.loads(raw)
            if SCHED in {x.get("name") for x in m.get("schedules") or []}:
                r.ok("bucket manifest already lists %s" % SCHED)
            else:
                stamp2 = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
                s3.put_object(Bucket=PRIVATE, Key="backups/schedule-manifest/%s/schedule-manifest.json" % stamp2, Body=raw, ServerSideEncryption="AES256")
                repo = json.loads((ROOT / KEY).read_text())
                m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
                s3.put_object(Bucket=LIVE, Key=KEY, Body=(json.dumps(m, indent=1) + "\n").encode(), ContentType="application/json", CacheControl="no-cache")
                r.ok("bucket manifest: added %s (backup backups/schedule-manifest/%s/)" % (SCHED, stamp2))
        except Exception as e:  # noqa: BLE001
            r.warn("bucket manifest not updated: %s" % str(e)[:120])

        r.section("3. Catch-up run of the research packet")
        start = time.time()
        lam.invoke(FunctionName=PACKET_FN, InvocationType="Event", Payload=b"{}")
        pk = wait_doc(s3, PACKET, start, 12 * 60)
        logs_of(r, PACKET_FN, start)
        if not pk:
            r.fail("no new packet")
            FAILED.append("packet")
        else:
            ms = pk.get("measurements") or {}
            st = {}
            for v in ms.values():
                q = (v.get("quality") or {}).get("status")
                st[q] = st.get(q, 0) + 1
            r.ok("packet %s: %d measurements, status %s" % (pk.get("generated_at"), len(ms), json.dumps(st, sort_keys=True)))
            for k, v in sorted(ms.items()):
                if (v.get("quality") or {}).get("status") != "fresh":
                    r.log("not fresh %s: %s, date %s" % (k, (v.get("quality") or {}).get("status"), v.get("observation_date")))
            for k, v in (pk.get("comparisons") or {}).items():
                r.log("comparison %s: %s bp, date %s" % (k, v.get("value_decimal"), v.get("observation_date")))

        r.section("4. First run of the visuals engine")
        start = time.time()
        lam.invoke(FunctionName=VIS_FN, InvocationType="Event", Payload=b"{}")
        doc = wait_doc(s3, VIS, start, 50 * 60)
        logs_of(r, VIS_FN, start)
        if not doc:
            r.fail("no visuals document")
            FAILED.append("visuals")
            return
        rd = doc["read"]
        r.ok("visuals %s (%s s): %s" % (doc.get("generated_at"), doc.get("seconds"), rd.get("words")))
        r.kv(state=rd.get("state"), hot=rd.get("hot"), ranked=rd.get("ranked"), median=rd.get("median"), last_as_high=rd.get("last_as_high"))
        r.log("band counts %s; breadth now %s" % (json.dumps(rd.get("counts")), json.dumps(rd.get("breadth_now"))))
        r.log("sources %s" % json.dumps(doc.get("sources"))[:1500])
        r.log("errors %s" % json.dumps(doc.get("errors"))[:1500])
        for x in rd.get("top", []):
            r.log("top: %s %s rank %s (%s, %s)" % (x["id"], x["name"], x["stress"], (x.get("latest") or {}).get("value"), (x.get("latest") or {}).get("date")))
        for x in rd.get("risers", []):
            r.log("riser: %s rank %s, 3m ago %s" % (x["id"], x["stress"], x.get("three_months_ago")))
        for g in rd.get("groups", []):
            r.log("group %s: median %s, %s of %s hot" % (g["name"], g["median"], g["hot"], g["n"]))
        for s in doc.get("spreads", []):
            r.log("spread %s: first %s, latest %s, monthly points %d" % (s["id"], s["first"], json.dumps(s.get("latest")), sum(1 for v in s["level"] if v is not None)))
        short = [(s["id"], s["first"]) for s in doc.get("series", []) if s["first"] > "1997-01"]
        r.log("series starting after 1996: %s" % short)
        r.log("breadth months %d (%s .. %s), recessions %s" % (len(doc["breadth"]), doc["breadth"][0]["m"] if doc["breadth"] else "", doc["breadth"][-1]["m"] if doc["breadth"] else "", doc.get("recessions")))
        b12 = {x["m"]: x for x in doc["breadth"]}
        for m in ("2000-12", "2002-09", "2007-12", "2008-10", "2011-09", "2015-12", "2020-03", "2022-10", "2023-03", "2025-04"):
            if m in b12:
                r.log("breadth %s: hot %s%%, median %s" % (m, b12[m].get("hot"), b12[m].get("median")))
        for key in (VIS,):
            try:
                import urllib.request
                with urllib.request.urlopen("https://%s.s3.amazonaws.com/%s" % (LIVE, key), timeout=30) as resp:
                    r.ok("public %s answers %s (%d bytes)" % (key, resp.status, len(resp.read())))
            except Exception as e:  # noqa: BLE001
                r.warn("public %s: %s" % (key, str(e)[:100]))


if __name__ == "__main__":
    main()
    if FAILED:
        sys.exit(1)
