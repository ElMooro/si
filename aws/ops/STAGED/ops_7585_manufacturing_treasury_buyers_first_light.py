#!/usr/bin/env python3
"""ops 7585 - APPLY ONCE: justhodl-manufacturing and justhodl-treasury-buyers are deployed and run once (their first readings).

Khalid, 2026-12-12: "manufacturing and capacity utilization and industrial output should have their own engine ... check if
there is anything you need to add to us treasury auctions and how much treasuries fed is buying every week and overnight
repo market"

  A. what is deployed: each function's code is the repository's, byte for byte; each daily schedule exists
  B. one run by hand of each; the published documents are read back and checked (S&P first, steel week current,
     auctions through November, investor class read, Fed week current)
  C. read only: why the auction desk's full bank stopped at 2026-10-22 (load_full_bank run with its write captured, not made)

A rerun skips a run made within 90 minutes. No key is logged.
"""
from datetime import datetime, timezone, timedelta
from pathlib import Path
import base64
import gzip
import io
import json
import sys
import time
import traceback
import urllib.error
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7585_manufacturing_treasury_buyers_first_light"
BUCKET = "justhodl-dashboard-live"
ENGINES = [
    ("justhodl-manufacturing", "data/manufacturing.json", ("lambda_function.py", "mf_catalog.py"), "justhodl-manufacturing-daily"),
    ("justhodl-treasury-buyers", "data/treasury-buyers.json", ("lambda_function.py", "xlrd/__init__.py", "xlrd/sheet.py"), "justhodl-treasury-buyers-daily"),
]


def block(r, name, obj):
    blob = base64.b64encode(gzip.compress(json.dumps(obj, separators=(",", ":"), default=str).encode("utf-8"), 9)).decode()
    r.lines.append("<!-- FILE %s %d characters" % (name, len(blob)))
    for i in range(0, len(blob), 3000):
        r.lines.append(blob[i:i + 3000])
    r.lines.append("FILE-END -->")
    r.log("handed back %s: %s characters" % (name, format(len(blob), ",")))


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
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=660, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    sched = boto3.client("scheduler", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1300])
            if not ok:
                fails.append(text)
            return ok

        def unpacked(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        r.heading("ops 7585 - manufacturing and Treasury buyers: deployed, and their first readings")
        docs = {}
        for fn, out, files, schedule in ENGINES:
            r.section("A. %s: what is deployed" % fn)
            differ = list(files)
            for _ in range(24):
                try:
                    info = lam.get_function(FunctionName=fn)
                    with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:      # signed address: never logged
                        z = zipfile.ZipFile(io.BytesIO(resp.read()))
                    held = set(z.namelist())
                    differ = [n for n in files if not (n in held and z.read(n) == (ROOT / "aws/lambdas" / fn / "source" / n).read_bytes())]
                    cfg = info["Configuration"]
                    if not differ and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
                        r.log("%s: code of %s; %s MB, %s s" % (fn, str(cfg.get("LastModified"))[:19], cfg.get("MemorySize"), cfg.get("Timeout")))
                        break
                except lam.exceptions.ResourceNotFoundException:
                    pass
                time.sleep(30)
            if not check(not differ, "%s deployed code is the repository's" % fn if not differ else "%s deployed code differs: %s" % (fn, differ)):
                continue
            try:
                sch = sched.get_schedule(Name=schedule)
                check(sch.get("State") == "ENABLED", "schedule %s: %s %s" % (schedule, sch.get("ScheduleExpression"), sch.get("State")))
            except Exception as e:  # noqa: BLE001
                check(False, "schedule %s not found: %s" % (schedule, str(e)[:200]))

            r.section("B. %s: one run by hand" % fn)
            try:
                prev = unpacked(out).get("generated_at") or ""
                age = (datetime.now(timezone.utc) - datetime.fromisoformat(prev.replace("Z", "+00:00"))).total_seconds() / 60
            except Exception:  # noqa: BLE001
                age = 1e9
            code_at = str(cfg.get("LastModified") or "")[:19].replace("T", " ")
            if age < 90 and prev[:19].replace("T", " ") > code_at:
                r.log("the reading was built %.0f minutes ago (%s), after the code (%s): not run again" % (age, prev[:19], code_at))
            else:
                t0 = time.time()
                resp = lam.invoke(FunctionName=fn, InvocationType="RequestResponse", Payload=b"{}", LogType="Tail")
                body = json.loads(resp["Payload"].read() or b"{}")
                tail = base64.b64decode(resp.get("LogResult", "")).decode("utf-8", "replace")
                r.log("ran in %.0f s" % (time.time() - t0))
                for line in tail.splitlines()[-25:]:
                    if "key" not in line.lower() and "token" not in line.lower():
                        r.log("  log: " + line[:300])
                if resp.get("FunctionError"):
                    check(False, "%s run failed: %s" % (fn, json.dumps(body)[:800]))
                    continue
                r.log("answer: %s" % json.dumps(body)[:1200])
            try:
                doc = docs[fn] = unpacked(out)
                check(stranger(out) == 200, "%s is public" % out)
            except Exception as e:  # noqa: BLE001
                check(False, "%s not readable: %s" % (out, str(e)[:200]))

        now = datetime.now(timezone.utc)
        m = docs.get("justhodl-manufacturing")
        if m:
            r.section("B. manufacturing reading")
            r.kv(data_month=m.get("data_month"), forward=m["headline"].get("forward_score"), stage=m["headline"].get("stage"),
                 strength=m["headline"].get("strength_score"), missing=len(m.get("missing") or []))
            for x in m.get("missing") or []:
                r.warn(str(x)[:300])
            check(bool(m.get("output")) and m["output"][0]["name"] == "Total industry", "output table opens with total industry")
            check(m["world"][0]["name"] == "United States", "world table opens with the United States")
            sw = m.get("steel_week")
            if sw:
                age = (now.date() - datetime.fromisoformat(str(sw.get("week"))[:10]).date()).days
                check(age <= 21, "steel week %s (%d days old): %s" % (sw.get("week"), age, json.dumps(sw)[:300]))
            else:
                r.warn("no current steel week shown on this run (AISI page not read or older than 21 days)")
            block(r, "mfg-doc.json", m)
        t = docs.get("justhodl-treasury-buyers")
        if t:
            r.section("B. Treasury buyers reading")
            fr = t.get("freshness") or {}
            r.kv(soma_week=t["fed"].get("as_of"), newest_auction=fr.get("newest_auction"), auctions=fr.get("auctions_banked"),
                 topped_up=fr.get("auctions_topped_up"), ic=(t.get("investor_class") or {}).get("as_of"), gcf=fr.get("gcf_day"),
                 missing=len(t.get("missing") or []))
            for x in t.get("missing") or []:
                r.warn(str(x)[:300])
            check(str(fr.get("newest_auction") or "") >= (now - timedelta(days=14)).date().isoformat(),
                  "auctions reach the last two weeks (newest %s)" % fr.get("newest_auction"))
            check((t.get("investor_class") or {}).get("available") is True, "investor class workbooks read")
            check(str(t["fed"].get("as_of") or "") >= (now - timedelta(days=9)).date().isoformat(), "Fed week current (%s)" % t["fed"].get("as_of"))
            r.log(t["fed"].get("headline") or "")
            block(r, "tb-doc.json", t)

        r.section("C. read only: the auction desk's full bank")
        try:
            sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-auction-desk" / "source"))
            import lambda_function as A
            captured = {}
            A._put_json = lambda key, doc, **kw: captured.setdefault(key, len((doc or {}).get("rows") or {}))
            doc = A.load_full_bank()
            r.kv(error=doc.get("error"), rows=len(doc.get("rows") or {}), last=max(doc.get("rows") or {"none": 1})[:10], would_write=json.dumps(captured))
            if doc.get("error"):
                rows = doc.get("rows") or {}
                newest = max(rows)[:10] if rows else "1996-01-01"
                start = (datetime.fromisoformat(newest) - timedelta(days=10)).date().isoformat()
                got = A.fetch_fd("auctions_query", {"filter": "auction_date:gte:%s" % start, "sort": "-auction_date"}, max_pages=60)
                keys = {"%s|%s" % (x.get("auction_date"), x.get("cusip")) for x in got if isinstance(x, dict)}
                gone = [k for k, v in rows.items() if start <= str(v.get("auction_date") or "") and k not in keys]
                r.log("FiscalData rows since %s: %d; banked keys no longer listed: %d %s" % (start, len(got), len(gone), gone[:8]))
                for k in gone[:4]:
                    v = rows[k]
                    r.log("  %s: %s" % (k, {f: v.get(f) for f in ("auction_date", "issue_date", "security_type", "security_term", "cusip", "reopening", "record_date")}))
                    alt = [x for x in got if x.get("cusip") == v.get("cusip")]
                    r.log("  same CUSIP listed now: %s" % [{f: x.get(f) for f in ("auction_date", "issue_date", "security_term", "reopening")} for x in alt][:4])
        except Exception:  # noqa: BLE001
            r.warn("auction desk probe: " + traceback.format_exc()[-1200:])
        r.kv(status="RED" if fails else "GREEN")
    if fails:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
