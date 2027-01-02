#!/usr/bin/env python3
"""ops 7245 - read only, re-runnable: why justhodl-sector-tilt fails since the day of the stand-in deploys.

ops 7139 (2026-12-04 01:21 UTC, twenty minutes after the switch went to "warehouse first" for the whole fleet) named
one engine failing now that did not fail the day before: justhodl-sector-tilt, "Native sector publication failed;
inspect reviewed request evidence". Its store swallows the cause. This op finds it without writing anything:

  1. the engine and its neighbours: what starts them and when they last ran (their own log lines, masked);
  2. the engine's own run, phase by phase, from this checkout against the real bucket - reads are real, every write
     is kept in memory and thrown away - so the phase that fails says its own reason;
  3. the evidence addresses the sector packet stands on, by folder (which provider's originals it names).
Nothing is written to the bucket; no engine is invoked.
"""
from pathlib import Path
import io
import json
import re
import sys
import traceback
from datetime import datetime, timedelta, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7245_sector_tilt_failure_why"
BUCKET = "justhodl-dashboard-live"
ENGINES = ("justhodl-sector-tilt", "justhodl-sector-rotation", "justhodl-sector-flow-state", "justhodl-sector-capital-fusion", "justhodl-daily-report-v3")
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|auth=|key=|secret=|password=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"),
         (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"),
         (re.compile(r"\b[A-Za-z0-9_\-]{40,}\b"), "<long token>"),
         (re.compile(r"\b\d{12}\b"), "<account>")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text.replace("\n", " ").strip()


class Overlay:
    """The real bucket for reads; a write lands in memory (and is read back from there), never in the bucket."""

    def __init__(self, real):
        self.real, self.mem, self.puts = real, {}, []

    def get_object(self, Bucket, Key, **kw):
        if Key in self.mem:
            return {"Body": io.BytesIO(self.mem[Key]), "ETag": '"overlay"'}
        return self.real.get_object(Bucket=Bucket, Key=Key, **kw)

    def put_object(self, Bucket, Key, Body, **kw):
        if kw.get("IfNoneMatch") == "*" and Key not in self.mem:
            try:
                self.real.head_object(Bucket=Bucket, Key=Key)
                exists = True
            except Exception:  # noqa: BLE001
                exists = False
            if exists:
                from botocore.exceptions import ClientError
                raise ClientError({"Error": {"Code": "PreconditionFailed", "Message": "exists"}}, "PutObject")
        self.mem[Key] = Body if isinstance(Body, bytes) else bytes(Body)
        self.puts.append(Key)
        return {"ETag": '"overlay"'}

    def head_object(self, Bucket, Key, **kw):
        if Key in self.mem:
            return {"ContentLength": len(self.mem[Key])}
        return self.real.head_object(Bucket=Bucket, Key=Key, **kw)


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1", config=Config(retries={"max_attempts": 3, "mode": "standard"}))
    logs = boto3.client("logs", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    events = boto3.client("events", region_name="us-east-1")
    sched = boto3.client("scheduler", region_name="us-east-1")
    now = datetime.now(timezone.utc)

    with report(NAME) as r:
        r.heading("ops 7245 - why the sector tilt engine fails (read only)")

        r.section("1. what starts them, and their runs of the last 40 hours")
        for fn in ENGINES:
            try:
                cfg = lam.get_function_configuration(FunctionName=fn)
                arn = cfg["FunctionArn"]
                rules = []
                try:
                    for name in events.list_rule_names_by_target(TargetArn=arn).get("RuleNames") or []:
                        d = events.describe_rule(Name=name)
                        rules.append("%s %s %s" % (name, d.get("State"), d.get("ScheduleExpression") or "event pattern"))
                except Exception as e:  # noqa: BLE001
                    rules.append("rules not read: %s" % type(e).__name__)
                found = []
                try:
                    for page in sched.get_paginator("list_schedules").paginate(NamePrefix=fn.replace("justhodl-", "")[:20]):
                        for s in page.get("Schedules") or []:
                            if (s.get("Target") or {}).get("Arn", "").endswith(fn):
                                found.append("%s %s" % (s.get("Name"), s.get("State")))
                    for page in sched.get_paginator("list_schedules").paginate(NamePrefix=fn[:28]):
                        for s in page.get("Schedules") or []:
                            if (s.get("Target") or {}).get("Arn", "").endswith(fn) and ("%s %s" % (s.get("Name"), s.get("State"))) not in found:
                                found.append("%s %s" % (s.get("Name"), s.get("State")))
                except Exception as e:  # noqa: BLE001
                    found.append("schedules not read: %s" % type(e).__name__)
                r.log("%s: code of %s | rules: %s | schedules: %s" % (fn, str(cfg.get("LastModified"))[:19], rules or "none", found or "none"))
                seen = 0
                pages = logs.get_paginator("filter_log_events").paginate(
                    logGroupName="/aws/lambda/" + fn, startTime=int((now - timedelta(hours=40)).timestamp() * 1000),
                    filterPattern='?"REPORT RequestId" ?ERROR ?Traceback ?"massive-standin" ?failed ?refused ?Unapproved', PaginationConfig={"MaxItems": 400})
                for page in pages:
                    for e in page.get("events") or []:
                        m = e.get("message") or ""
                        at = datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%m-%d %H:%M:%S")
                        if m.startswith("REPORT RequestId"):
                            d = re.search(r"Duration: ([\d.]+) ms", m)
                            r.log("    %s run %s s" % (at, round(float(d.group(1)) / 1000, 1) if d else "?"))
                        else:
                            r.log("    %s %s" % (at, clean(m)[:300]))
                        seen += 1
                        if seen >= 40:
                            break
                    if seen >= 40:
                        break
                if not seen:
                    r.log("    no run in the last 40 hours")
            except Exception as e:  # noqa: BLE001
                r.log("%s not read: %s" % (fn, type(e).__name__))

        r.section("2. the tilt engine's own run, phase by phase (writes kept in memory)")
        sys.path.insert(0, str(ROOT / "aws" / "shared"))
        sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-sector-tilt" / "source"))
        phase, packet = "import", None
        try:
            import sector_tilt_store as T
            db = Overlay(s3)
            phase = "snapshot of " + T.SOURCES[0]
            market = T.snapshot(db, BUCKET, T.SOURCES[0])
            packet = json.loads(T.reader(db, BUCKET)(T.SOURCES[0]))
            r.log("%s: %s B; generated %s; contract %s; keys %s" % (T.SOURCES[0], format(market["bytes"], ","), str(packet.get("generated_at"))[:19], packet.get("contract"), sorted(packet)[:14]))
            legacy = {}
            for key in T.SOURCES[1:]:
                phase = "snapshot of " + key
                try:
                    legacy[key] = T.snapshot(db, BUCKET, key)
                except Exception as exc:  # noqa: BLE001
                    if not T.missing(exc):
                        raise
                    legacy[key] = None
            inputs = {"contract": "sector-tilt-inputs.v1", "market": market, "legacy": legacy, "generated_at": T.now()}
            phase = "compile"
            output = T.compile_output(inputs, T.reader(db, BUCKET))
            r.log("compiled: generated %s, quality %s" % (str(output.get("generated_at"))[:19], clean(json.dumps(output.get("quality")))[:200]))
            phase = "retain and replay"
            ref = T.retain(db, BUCKET, inputs, output)
            phase = "publish"
            T.publish(db, BUCKET, {**output, "replay": ref})
            r.ok("the run goes through from this checkout (%d writes kept in memory, none in the bucket)" % len(db.puts))
        except Exception as e:  # noqa: BLE001
            r.fail("it stops in the phase '%s': %s: %s" % (phase, type(e).__name__, clean(e)[:300]))
            for line in traceback.format_exc().splitlines()[-14:]:
                r.log("    " + clean(line)[:260])

        r.section("3. the originals the sector packet stands on")
        try:
            if packet is None:
                packet = json.loads(s3.get_object(Bucket=BUCKET, Key="data/sector-rotation.json")["Body"].read())
            text = json.dumps(packet.get("replay") or {})
            r.log("the packet's replay block: %s B; keys %s" % (format(len(text), ","), sorted(packet.get("replay") or {})[:12]))
            folders = {}
            for m in re.finditer(r"data/[a-z-]+/[a-z-]+/", json.dumps(packet)):
                folders[m.group(0)] = folders.get(m.group(0), 0) + 1
            r.log("addresses named inside the whole packet, by folder: %s" % json.dumps(folders, sort_keys=True))
            ref = (packet.get("replay") or {}).get("manifest_key")
            if ref:
                man = json.loads(s3.get_object(Bucket=BUCKET, Key=ref)["Body"].read())
                r.log("its run manifest: contract %s, generated %s, keys %s" % (man.get("contract"), str(man.get("generated_at"))[:19], sorted(man)[:12]))
                inner = json.dumps(man)
                for m in sorted(set(re.findall(r"data/[a-z-]+/[a-z-]+/", inner))):
                    r.log("    manifest names %s x%d" % (m, inner.count(m)))
                inp = (man.get("input") or {}).get("key")
                if inp:
                    doc = json.loads(s3.get_object(Bucket=BUCKET, Key=inp)["Body"].read())
                    inner = json.dumps(doc)
                    counts = {m: inner.count(m) for m in sorted(set(re.findall(r"data/[a-z-]+/[a-z-]+/", inner)))}
                    r.log("    its inputs name: %s" % json.dumps(counts))
                    provs = sorted(set(re.findall(r'"provider"\s*:\s*"([a-z_-]+)"', inner)))
                    kinds = sorted(set(re.findall(r'"origin_kind"\s*:\s*"([A-Z_]+)"', inner)))
                    r.log("    providers named in its inputs: %s; origin kinds: %s" % (provs, kinds))
        except Exception as e:  # noqa: BLE001
            r.log("not read: %s %s" % (type(e).__name__, clean(e)[:160]))
        r.section("4. the engine's own record of each request, and what may invoke it")
        try:
            import sector_tilt_store as T2
            prefix = T2.PREFIX + "requests/"
            rows = []
            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
                for o in page.get("Contents") or []:
                    if o["LastModified"] >= now - timedelta(days=4):
                        rows.append(o)
            rows.sort(key=lambda o: o["LastModified"])
            r.log("request records under %s in the last four days: %d" % (prefix, len(rows)))
            for o in rows[-10:]:
                d = json.loads(s3.get_object(Bucket=BUCKET, Key=o["Key"])["Body"].read())
                r.log("    written %s: status %s, phase %s, error %s, started %s, completed %s, generated %s" % (
                    o["LastModified"].strftime("%m-%d %H:%M:%S"), d.get("status"), d.get("phase"), d.get("error"), str(d.get("started_at"))[:19], str(d.get("completed_at"))[:19], str(d.get("generated_at"))[:19]))
        except Exception as e:  # noqa: BLE001
            r.log("request records not read: %s %s" % (type(e).__name__, clean(e)[:160]))
        try:
            pol = json.loads(lam.get_policy(FunctionName="justhodl-sector-tilt")["Policy"])
            for st in pol.get("Statement") or []:
                who = st.get("Principal")
                src = (((st.get("Condition") or {}).get("ArnLike") or {}).get("AWS:SourceArn")) or ""
                r.log("    may invoke: %s from %s" % (clean(json.dumps(who)), clean(str(src).split(":")[-1])))
        except Exception as e:  # noqa: BLE001
            r.log("invoke policy not read: %s" % type(e).__name__)
        try:
            hits = []
            for page in sched.get_paginator("list_schedules").paginate():
                for sc in page.get("Schedules") or []:
                    if (sc.get("Target") or {}).get("Arn", "").endswith(":justhodl-sector-tilt"):
                        hits.append("%s %s (group %s)" % (sc.get("Name"), sc.get("State"), sc.get("GroupName")))
            r.log("    schedules of any name aimed at it: %s" % (hits or "none"))
            for h in hits:
                try:
                    d = sched.get_schedule(Name=h.split(" ")[0], GroupName=h.split("group ")[1].rstrip(")"))
                    r.log("        %s: %s %s" % (d.get("Name"), d.get("ScheduleExpression"), d.get("State")))
                except Exception as e:  # noqa: BLE001
                    r.log("        %s not read: %s" % (h.split(" ")[0], type(e).__name__))
        except Exception as e:  # noqa: BLE001
            r.log("schedules not listed: %s" % type(e).__name__)
        try:
            doc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/sector-tilt.json")["Body"].read())
            r.log("the published tilt document now: generated %s, contract %s" % (str(doc.get("generated_at"))[:19], doc.get("contract")))
        except Exception as e:  # noqa: BLE001
            r.log("published document not read: %s" % type(e).__name__)
        try:
            vers = s3.list_object_versions(Bucket=BUCKET, Prefix="data/sector-rotation.json", MaxKeys=6).get("Versions") or []
            r.log("the sector packet's last copies: %s" % ["%s %s B" % (v["LastModified"].strftime("%m-%d %H:%M:%S"), format(v["Size"], ",")) for v in vers if v["Key"] == "data/sector-rotation.json"][:5])
        except Exception as e:  # noqa: BLE001
            r.log("the sector packet's copies not listed: %s" % type(e).__name__)
        try:
            sw = json.loads(s3.get_object(Bucket=BUCKET, Key="data/warm/polygon-full/_switch.json")["Body"].read())
            r.log("the switch now: %s" % clean(json.dumps(sw))[:260])
        except Exception as e:  # noqa: BLE001
            r.log("switch not read: %s" % type(e).__name__)


if __name__ == "__main__":
    main()
