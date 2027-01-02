#!/usr/bin/env python3
"""ops 7629 - APPLY ONCE: justhodl-surprise-index is deployed, its private calendar bank is filled, and its first
reading is checked.

Khalid, 2026-12-12: "Keep working on features and ideas from bloomberg or top platforms or your own to keep improving
my platform." Economic surprise indices (actual against consensus, by country) are a Bloomberg and Citigroup staple.

  A. what is deployed: the code is the repository's, byte for byte; the daily schedule exists
  B. runs by hand until the bank has every month since 2014 (at most four runs); the bank stays private
  C. data/surprise-index.json is read back and checked: public, the United States first and the world second, lines
     since mid 2015, recent releases listed, the test filled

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
NAME = "ops_7629_surprise_index_first_light"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-surprise-index"
OUT = "data/surprise-index.json"
FILES = ("lambda_function.py", "si_core.py")
SCHEDULE = "justhodl-surprise-index-daily"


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

        r.heading("ops 7629 - surprise index: deployed, bank filled, first reading")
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

        r.section("B. runs by hand until the bank is full")
        body = {}
        for k in range(4):
            t0 = time.time()
            resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=json.dumps({"budget_s": 640}).encode(), LogType="Tail")
            body = json.loads(resp["Payload"].read() or b"{}")
            tail = base64.b64decode(resp.get("LogResult", "")).decode("utf-8", "replace")
            r.log("run %d in %.0f s" % (k + 1, time.time() - t0))
            for line in tail.splitlines()[-14:]:
                if "key" not in line.lower() and "token" not in line.lower() and "apikey" not in line.lower():
                    r.log("  log: " + line[:300])
            if resp.get("FunctionError"):
                check(False, "run failed: %s" % json.dumps(body)[:800])
                raise SystemExit(1)
            r.log("answer: %s" % json.dumps(body)[:1500])
            if (body.get("bank") or {}).get("still_missing") == 0:
                break
        bank = body.get("bank") or {}
        check(bank.get("still_missing") == 0, "bank months %s (%s to %s), still missing %s" % (bank.get("months"), bank.get("first"), bank.get("last"), bank.get("still_missing")))
        keys = s3.list_objects_v2(Bucket=BUCKET, Prefix="surprise-bank/", MaxKeys=5).get("Contents") or []
        if keys:
            check(stranger(keys[0]["Key"]) in (403, 404), "the calendar bank is private (%s answers %s)" % (keys[0]["Key"], stranger(keys[0]["Key"])))

        r.section("C. the reading")
        raw = s3.get_object(Bucket=BUCKET, Key=OUT)["Body"].read()
        doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        check(stranger(OUT) == 200, "%s is public (%d bytes)" % (OUT, len(raw)))
        h = doc.get("head") or {}
        r.log("head: %s" % json.dumps(h))
        r.log("coverage: %s" % json.dumps(doc.get("coverage")))
        board = doc.get("board") or []
        for b in board[:24]:
            r.log("  %s %s: growth %s (%s), 4w %s, 13w %s, inflation %s, releases 2y %s" % (b["code"], b["name"], b.get("growth"), b.get("band"),
                  b.get("growth_4w"), b.get("growth_13w"), b.get("inflation"), b.get("releases_2y")))
        check(len(board) >= 3 and board[0]["code"] == "US" and board[1]["code"] == "WORLD", "the United States first, the world second")
        days = (doc.get("history") or {}).get("days") or []
        check(days and days[0] <= "2015-07-10", "weekly lines from %s to %s (%d points)" % (days[0] if days else None, days[-1] if days else None, len(days)))
        check(h.get("us_growth") is not None, "US growth surprise now %s (%s)" % (h.get("us_growth"), h.get("us_band")))
        check(len(doc.get("recent") or []) > 30, "recent releases listed: %d" % len(doc.get("recent") or []))
        r.log("families: %s" % json.dumps(doc.get("families_us")))
        r.log("test: %s" % json.dumps(doc.get("test")))
        t = doc.get("test") or {}
        check(((t.get("spx_next_13w") or {}).get("weeks") or 0) > 300, "test: S&P 500 weeks %s" % (t.get("spx_next_13w") or {}).get("weeks"))
        r.log("US movers: %s" % json.dumps((doc.get("movers") or {}).get("us"))[:1500])
        r.kv(status="RED" if fails else "GREEN")
    if fails:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
