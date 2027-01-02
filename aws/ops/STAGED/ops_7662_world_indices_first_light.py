#!/usr/bin/env python3
"""ops 7662 - APPLY ONCE: justhodl-world-indices is deployed, its private bank is filled and its first reading checked.

Khalid, 2026-12-12: "Add world indices monitor and under watch you should add one visual that tells me how advanced
indices, emerging markets, front tier markets, hong kong, s korea, japan markets are doing and then one indice that
combines all of them."

  A. what is deployed: the repository's code, the daily schedule
  B. a first run by hand (fills world-indices-bank/ from 1990; the bank stays private)
  C. data/world-indices.json read back: public, US first, weeks since 1995, every group's reading, coverage

No key is logged.
"""
from pathlib import Path
import base64
import gzip
import io
import json
import sys
import time
import urllib.error
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7662_world_indices_first_light"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-world-indices"
OUT = "data/world-indices.json"
FILES = ("lambda_function.py", "wi_core.py", "wi_universe.py")
SCHEDULE = "justhodl-world-indices-daily"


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
    sched = boto3.client("scheduler", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1300])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7662 - world indices: deployed, bank filled, first reading")
        r.section("A. what is deployed")
        differ, cfg = list(FILES), {}
        for _ in range(30):
            try:
                info = lam.get_function(FunctionName=FN)
                with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:      # signed address: never logged
                    z = zipfile.ZipFile(io.BytesIO(resp.read()))
                held = set(z.namelist())
                differ = [n for n in FILES if not (n in held and z.read(n) == (ROOT / "aws/lambdas" / FN / "source" / n).read_bytes())]
                cfg = info["Configuration"]
                if not differ and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
                    r.log("%s: code of %s; %s MB, %s s" % (FN, str(cfg.get("LastModified"))[:19], cfg.get("MemorySize"), cfg.get("Timeout")))
                    break
            except lam.exceptions.ResourceNotFoundException:
                pass
            time.sleep(30)
        if not check(not differ, "deployed code is the repository's" if not differ else "deployed code differs: %s" % differ):
            raise SystemExit(1)
        try:
            sch = sched.get_schedule(Name=SCHEDULE)
            check(sch.get("State") == "ENABLED", "schedule %s: %s %s" % (SCHEDULE, sch.get("ScheduleExpression"), sch.get("State")))
        except Exception as e:  # noqa: BLE001
            check(False, "schedule %s not found: %s" % (SCHEDULE, str(e)[:200]))

        r.section("B. first run (fills the private bank from 1990)")
        t0 = time.time()
        resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}", LogType="Tail")
        body = json.loads(resp["Payload"].read() or b"{}")
        tail = base64.b64decode(resp.get("LogResult", "")).decode("utf-8", "replace")
        r.log("run in %.0f s" % (time.time() - t0))
        for line in tail.splitlines()[-14:]:
            if "key" not in line.lower() and "token" not in line.lower():
                r.log("  log: " + line[:300])
        if resp.get("FunctionError"):
            check(False, "run failed: %s" % json.dumps(body)[:800])
            raise SystemExit(1)
        r.log("answer: %s" % json.dumps(body)[:1500])
        keys = s3.list_objects_v2(Bucket=BUCKET, Prefix="world-indices-bank/", MaxKeys=5).get("Contents") or []
        check(bool(keys), "bank has files")
        if keys:
            check(stranger(keys[0]["Key"]) in (403, 404), "the bank is private (%s answers %s)" % (keys[0]["Key"], stranger(keys[0]["Key"])))

        r.section("C. the reading")
        raw = s3.get_object(Bucket=BUCKET, Key=OUT)["Body"].read()
        doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        check(stranger(OUT) == 200, "%s is public (%d bytes)" % (OUT, len(raw)))
        check(stranger("data/world-indices/history.json") == 200, "history.json is public")
        h = doc.get("head") or {}
        r.log("head: %s" % json.dumps({k: v for k, v in h.items() if k != "groups"}))
        for g in doc.get("groups") or []:
            b = g.get("now") or {}
            r.log("  %s: %s net %s n %s counts %s a200 %s | 13w ago %s | idx 3M %s 1Y %s | from %s | rank %s" % (g["id"], b.get("label"), b.get("net"), b.get("n"), b.get("counts"),
                  b.get("a200"), g.get("net_13w"), (g.get("idx_ch") or {}).get("3M"), (g.get("idx_ch") or {}).get("1Y"), g.get("from"), g.get("rank")))
        mk = doc.get("markets") or []
        check(mk and mk[0].get("iso2") == "US", "the United States first")
        for m in mk:
            r.log("  %s %s %s %s from %s last %s state %s 3M %s" % (m["tier"], m["iso2"], m["name"], m.get("sym"), m.get("from"), m.get("date"), m.get("state"), (m.get("ch") or {}).get("3M")))
        for gid, lst in (doc.get("singles") or {}).items():
            r.log("  single %s: %s" % (gid, ", ".join("%s %s from %s" % (x["sym"], x.get("state"), x.get("from")) for x in lst)))
        weeks = doc.get("weeks") or []
        check(weeks and weeks[0] <= "1995-01-31", "weeks from %s to %s (%d)" % (weeks[0] if weeks else None, weeks[-1] if weeks else None, len(weeks)))
        wh = (doc.get("history") or {}).get("world") or {}
        first = next((w for w, x in zip(weeks, wh.get("net") or []) if x is not None), None)
        r.log("world breadth first week %s" % first)
        for w, n, k in zip(weeks, wh.get("net") or [], wh.get("n") or []):
            if w[5:7] == "01" and int(w[8:10]) <= 7:
                r.log("    %s net %s on %s markets" % (w, n, k))
        check(h.get("world_net") is not None, "world breadth now %s (%s) on %s markets" % (h.get("world_net"), h.get("world_label"), h.get("world_n")))
        r.log("test: %s" % json.dumps(doc.get("test")))
        r.log("flips: %s" % json.dumps((doc.get("flips") or [])[-12:]))
        r.log("left out: %s" % ", ".join(x["name"] for x in (doc.get("coverage") or {}).get("left_out") or []))
        r.log("notes: %s" % json.dumps((doc.get("coverage") or {}).get("notes"))[:2500])
        r.kv(status="RED" if fails else "GREEN")
    if fails:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
