#!/usr/bin/env python3
"""ops 7267 - APPLY ONCE: justhodl-plumbing-gauges 1.1.0 publishes its first document with twenty-three gauges.

Khalid, 2026-12-06: "now put a chart for every single metric at the top of the page ... also put a chart that
combines all of them ... add DXY, and ice bank of america semi worst from fred , also btp bund", then "also add united
states repo rate, overnight spike ... 4 week treasury secondary market ... german 10 year minus italian 10 year,
Claims on euro-area residents in foreign currency".

The engine was deployed by the commit before this run and the page that reads both versions of the document is live.
The engine's own schedule is 13:50 UTC, so it is run ONCE by hand here - one one-off run, disclosed to the owner:

  A. what is deployed: the engine's code is the repository's, byte for byte, and its description is the new one
  B. the bucket's engine list is brought level with the repository's (previous copy backed up)
  C. the document as it stands is copied aside (the way back)
  D. the plumbing gauges, once
  E. what was published

NEVER re-run as a check (every run of this op runs the engine): ops 7266 (the dry run) and ops 7268 (the live proof)
are the re-runnable ones. No key is read; a signed code address is used and never logged.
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
NAME = "ops_7267_plumbing_gauges_23_first_light"
ACCOUNT = "857687956942"
BUCKET, PRIVATE = "justhodl-dashboard-live", "justhodl-ops-private-%s" % ACCOUNT
DESK, ENGINES, OUT = "justhodl-plumbing-gauges", "data/engine-manifest.json", "data/plumbing-gauges.json"
FILES = ("lambda_function.py", "gauges.py", "gauge_math.py")
NEW = ("repo_spike", "bill4w", "dxy", "ig_ytw", "hy_ytw", "ccc_ytw", "eurohy_ytw", "em_ytw", "btp_bund", "fx_claims")


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    return re.sub(r"\b[A-Za-z0-9_\-]{48,}\b", "<long token>", text).replace("\n", " ")


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=330, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:900])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7267 - the plumbing gauges' first document with twenty-three gauges (apply once)")
        r.section("A. what is deployed")
        try:
            info = lam.get_function(FunctionName=DESK)
            with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:          # signed address: never logged
                z = zipfile.ZipFile(io.BytesIO(resp.read()))
            held = set(z.namelist())
            same = all(n in held and z.read(n).decode("utf-8") == (ROOT / "aws/lambdas" / DESK / "source" / n).read_text(encoding="utf-8") for n in FILES)
            cfg = info["Configuration"]
            r.log("%s: code of %s; state %s; last update %s; %s MB, %s s" % (DESK, str(cfg.get("LastModified"))[:19], cfg.get("State"), cfg.get("LastUpdateStatus"), cfg.get("MemorySize"), cfg.get("Timeout")))
            check(same, "the deployed code is the repository's, byte for byte (%s)" % ", ".join(FILES))
            check(str(cfg.get("Description") or "").startswith("Twenty-three plumbing gauges") and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") == "Successful",
                  "its description is the new one and the function is ready: %s" % str(cfg.get("Description"))[:90])
        except Exception as e:  # noqa: BLE001
            check(False, "%s could not be read: %s" % (DESK, type(e).__name__))
        if fails:
            r.fail("nothing was changed and the engine was not run")
            return

        r.section("B. the bucket's engine list")
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        try:
            body = (ROOT / "engine-manifest.json").read_bytes()
            mine = json.loads(body)["engines"]
            old_raw = s3.get_object(Bucket=BUCKET, Key=ENGINES)["Body"].read()
            old = json.loads(old_raw)["engines"]
            names_of = lambda e: set(e if isinstance(e, dict) else [x.get("engine") for x in e])   # noqa: E731
            gained, lost = sorted(names_of(mine) - names_of(old)), sorted(names_of(old) - names_of(mine))
            if old_raw == body:
                r.log("the bucket's engine list is already the repository's (%d engines)" % len(mine))
            elif len(lost) > 3:
                r.warn("the bucket's engine list names %d engines the repository's does not: left as it is" % len(lost))
            else:
                s3.put_object(Bucket=PRIVATE, Key="backups/engine-manifest/%s/engine-manifest.before.json" % stamp, Body=old_raw, ContentType="application/json")
                s3.put_object(Bucket=BUCKET, Key=ENGINES, Body=body, ContentType="application/json", CacheControl="max-age=900")
                check(s3.get_object(Bucket=BUCKET, Key=ENGINES)["Body"].read() == body, "the bucket's engine list is the repository's: %d engines (was %d); gained %s; no longer named %s" % (
                    len(mine), len(old), gained[:8], lost[:4]))
        except Exception as e:  # noqa: BLE001
            r.warn("the bucket's engine list was not refreshed: %s" % type(e).__name__)

        r.section("C. the document as it stands, copied aside")
        before_raw = s3.get_object(Bucket=BUCKET, Key=OUT)["Body"].read()
        before = json.loads(before_raw)
        aside = "backups/plumbing-gauges/%s/plumbing-gauges.before.json" % stamp
        s3.put_object(Bucket=PRIVATE, Key=aside, Body=before_raw, ContentType="application/json")
        check(s3.head_object(Bucket=PRIVATE, Key=aside)["ContentLength"] == len(before_raw), "the standing document (version %s, %d gauges, generated %s, %s bytes) is kept under s3://%s/%s" % (
            before.get("version"), before.get("n"), before.get("generated_at"), format(len(before_raw), ","), PRIVATE, aside))
        if fails:
            return

        r.section("D. the plumbing gauges, once")
        t0 = time.time()
        resp = lam.invoke(FunctionName=DESK, InvocationType="RequestResponse", Payload=b"{}")
        out = json.loads(resp["Payload"].read() or b"{}")
        r.log("%s ran %.0f s; status %s; function error %s" % (DESK, time.time() - t0, resp.get("StatusCode"), resp.get("FunctionError")))
        r.log("returned: %s" % clean(json.dumps(out))[:1100])
        if not check(not resp.get("FunctionError") and out.get("ok") is True and out.get("n") == 23 and not out.get("inputs_missing") and out.get("version") == "1.1.0",
                     "twenty-three gauges built by version 1.1.0, no input missing"):
            now_raw = s3.get_object(Bucket=BUCKET, Key=OUT)["Body"].read()
            r.warn("the document in the bucket is %s the one that stood before the run" % ("still" if now_raw == before_raw else "NOT"))
            return

        r.section("E. what was published")
        raw = s3.get_object(Bucket=BUCKET, Key=OUT)["Body"].read()
        doc = json.loads(raw)
        h = doc["headline"]
        check(doc["engine"] == DESK and doc["version"] == "1.1.0" and doc["contract"] == "plumbing-gauges.v2" and doc["n"] == 23 and not doc["left_out"],
              "%s: %s bytes (%s packed), engine %s, generated %s" % (OUT, format(len(raw), ","), format(len(gzip.compress(raw, 6)), ","), doc["version"], doc["generated_at"]))
        check(not h["late"], "no gauge reads an input older than its publisher's rhythm allows%s" % ("" if not h["late"] else ": late " + ", ".join(h["late"])))
        g = {x["id"]: x for x in doc["gauges"]}
        check(all(k in g for k in NEW), "the ten new gauges are published")
        was = {x["id"]: x for x in before.get("gauges") or []}
        moved = [k for k in was if k in g and (was[k]["now"]["value"], was[k]["now"]["level"], was[k]["n"]) != (g[k]["now"]["value"], g[k]["now"]["level"], g[k]["n"])]
        r.log("of the %d gauges that stood before, %d read differently now%s" % (len(was), len(moved), "" if not moved else ": " + ", ".join(
            "%s %s %s -> %s %s" % (k, was[k]["now"]["value"], was[k]["now"]["level"], g[k]["now"]["value"], g[k]["now"]["level"]) for k in moved)))
        check(all(k in g for k in was), "every gauge that stood before is still published")
        i = g["rde"]["dates"].index("2019-09-16")
        check(g["rde"]["grade"][i] == 3 and g["dlod_peak"]["record"] == {"value": 275.563, "date": "2008-10-08"} and g["repo_spike"]["record"] == {"value": 312.5, "date": "2019-09-17"}
              and g["bill4w"]["record"]["date"] == "2007-08-20" and g["fx_claims"]["record"] == {"value": 248.854, "date": "2008-12-05"} and g["btp_bund"]["record"]["date"] == "1992-10-15"
              and g["dxy"]["first"] == "1999-01-04" and g["hy_ytw"]["record"]["date"] == "2008-12-12",
              "the known dates read as their publishers have them: reserve scarcity extreme in the week of 16 Sep 2019; the repo rate 312.5 bp over the target on 17 Sep 2019; the four-week bill furthest from the target "
              "on 20 Aug 2007; the Eurosystem's claims highest on 5 Dec 2008; BTP-Bund widest on 15 Oct 1992; high-yield yield highest on 12 Dec 2008")
        c = doc["combined"]
        check(len(c["months"]) == len(c["have"]) and c["have"][-1] == 23 and [c["elevated"][-1], c["high"][-1], c["extreme"][-1]] == [h["counts"]["elevated"], h["counts"]["high"], h["counts"]["extreme"]],
              "the combined view: %d months %s .. %s; its newest month says what the top line says (%s)" % (len(c["months"]), c["months"][0], c["months"][-1], json.dumps(h["counts"])))
        for x in doc["gauges"]:
            n = x["now"]
            r.log("    %-14s %-50s %s: %s %s | %s%s | %d days old" % (x["id"], x["name"][:50], n["date"], n["value"], x["unit"], n["level"].upper(),
                                                                  "" if n["x"] is None else " %sx normal" % n["x"], n["age_days"]))
        r.log("counts %s; above normal: %s" % (json.dumps(h["counts"]), [(a["name"], a["level"]) for a in h["above_normal"]] or "none"))
        r.log("BTP-Bund: %s" % clean(g["btp_bund"]["attribution"])[:300])
        check("\x40" not in raw.decode("utf-8"), "the document carries no address")
        r.kv(failures=len(fails), gauges=doc["n"], worst=h["worst"], bytes=len(raw))


if __name__ == "__main__":
    main()
