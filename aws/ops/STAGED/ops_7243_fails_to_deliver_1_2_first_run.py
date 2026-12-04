#!/usr/bin/env python3
"""ops 7243 - APPLY ONCE: the first run of justhodl-fails-to-deliver 1.2.0 (Treasuries and primary dealers).

Khalid, 2026-12-03: "add also treasuries and primary dealers fails to receive and fails to deliver ... and go back
with all the data to 1996 so we can clearly see what happen during crisis".

1.2.0 (deployed by the commit before this run) adds the dealers document: the New York Fed's weekly fails by class
from July 1990 (banked by ops 7242) joined to the present report the settlement-fails research engine keeps, with how
unusual each week is. The page that draws it is pushed after this run, so the engine is run ONCE by hand - disclosed
to the owner - instead of leaving the new view empty until 14:10 UTC.

NEVER re-run as a check (every run of this op runs the engine). ops 7242 section C and the browser proof (ops 7244) are
the re-runnable ones. No key is read; a signed code address is used and never logged.
"""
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
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-fails-to-deliver" / "source"))
NAME = "ops_7243_fails_to_deliver_1_2_first_run"
BUCKET, FN = "justhodl-dashboard-live", "justhodl-fails-to-deliver"
DEALERS = "data/fails-to-deliver/dealers.json"
FILES = ("ftd_build.py", "lambda_function.py", "dealer_fails.py")


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import dealer_fails as D
    import ftd_build as B
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=330, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:900])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7243 - the first run of the fails-to-deliver engine 1.2.0: Treasuries and primary dealers (apply once)")
        r.section("A. what is deployed")
        info = lam.get_function(FunctionName=FN)
        with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:          # signed address: never logged
            z = zipfile.ZipFile(io.BytesIO(resp.read()))
        names = set(z.namelist())
        same = all(name in names and z.read(name).decode("utf-8") == (ROOT / "aws/lambdas" / FN / "source" / name).read_text(encoding="utf-8") for name in FILES)
        cfg = info["Configuration"]
        r.log("code of %s; state %s; %s MB, %s s" % (str(cfg.get("LastModified"))[:19], cfg.get("State"), cfg.get("MemorySize"), cfg.get("Timeout")))
        if not check(same and B.VERSION == "1.2.0", "the deployed code is the repository's, byte for byte (engine %s, dealers layer %s)" % (B.VERSION, D.VERSION)):
            r.fail("the engine was not run")
            return
        before = json.loads(s3.get_object(Bucket=BUCKET, Key="data/fails-to-deliver.json")["Body"].read())
        try:
            s3.head_object(Bucket=BUCKET, Key=DEALERS)
            r.log("a dealers document is already there")
        except Exception:  # noqa: BLE001
            r.log("no dealers document yet")

        r.section("B. one run")
        t0 = time.time()
        resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
        out = json.loads(resp["Payload"].read() or b"{}")
        r.log("ran %.0f s; status %s; function error %s" % (time.time() - t0, resp.get("StatusCode"), resp.get("FunctionError")))
        r.log("returned: %s" % json.dumps({k: v for k, v in out.items() if k not in ("headline", "boards")})[:900])
        if not check(out.get("ok") is True and not resp.get("FunctionError") and out.get("version") == "1.2.0", "the run completed as 1.2.0"):
            return
        check((out.get("dealers") or {}).get("ok") is True, "the dealers layer was built: %s" % json.dumps(out.get("dealers")))

        r.section("C. the equity desk is as it was")
        desk = json.loads(s3.get_object(Bucket=BUCKET, Key="data/fails-to-deliver.json")["Body"].read())
        h, hb = desk["headline"], before["headline"]
        check(desk["version"] == "1.2.0" and desk["generated_at"] > before["generated_at"], "the desk is the new run's (%s, %s)" % (desk["version"], desk["generated_at"][:19]))
        check(desk["as_of"] == before["as_of"] and (h["securities"], h["shares"], round(h["usd"])) == (hb["securities"], hb["shares"], round(hb["usd"])),
              "the latest settlement date reads as it did: %s, %s securities" % (desk["as_of"], format(h["securities"], ",")))
        check([x["s"] for x in desk["boards"]["largest_usd"][:20]] == [x["s"] for x in before["boards"]["largest_usd"][:20]], "the largest board is unchanged")
        check(sorted(set(before) - set(desk)) == [] and sorted(set(desk) - set(before)) == ["dealers"], "the desk gained one block, 'dealers', and lost none")

        r.section("D. the dealers document")
        raw = s3.get_object(Bucket=BUCKET, Key=DEALERS)["Body"].read()
        doc = json.loads(raw)
        weeks, cols = doc["weeks"], doc["cols"]
        r.log("%s B; engine %s, layer %s; generated %s; as of %s; quality %s" % (format(len(raw), ","), doc.get("version"), doc.get("layer_version"), doc["generated_at"][:19], doc["as_of"], json.dumps(doc["quality"])))
        check(doc["generated_at"] == desk["generated_at"] and desk["dealers"]["ok"] is True and desk["dealers"]["as_of"] == doc["as_of"], "written by this run and named by the desk")
        check(len(weeks) >= 1900 and weeks[0] == "1990-07-04" and all(len(v) == len(weeks) for v in cols.values()), "%d weeks from %s to %s, every column whole" % (len(weeks), weeks[0], weeks[-1]))
        at = weeks.index
        check((cols["treasury.deliver"][at("2008-10-22")], cols["treasury.deliver"][at("2001-09-19")], cols["treasury.deliver"][at("1996-03-06")], cols["mbs.deliver"][at("2010-11-17")]) == (2683588, 1330120, 202765, 1225409),
              "the known weeks read as the New York Fed has them: 2008-10-22 2,683,588; 2001-09-19 1,330,120; 1996-03-06 202,765 (Treasuries not delivered); 2010-11-17 1,225,409 (agency MBS)")
        check(not doc["quality"]["late"], "the newest week (%s) is %s days old: not late" % (doc["as_of"], doc["quality"]["days_old"]))
        r.log("headline: %s" % json.dumps(doc["headline"]))
        for c in doc["classes"]:
            for side in D.SIDES:
                v = c[side]
                r.log("  %-18s %-8s %9s mn | 4 weeks %9s | normal %9s | x%-5s | 5y rank %-4s | %s" % (
                    c["name"], side, format(v["usd_mn"], ","), format(v["average_usd_mn"], ","), format(v["normal_usd_mn"], ","), v["x"], v["rank_5y"], v["level_name"]))
        by = {}
        for a in doc["alarms"]:
            by[a["level"]] = by.get(a["level"], 0) + 1
        r.log("alarm stretches since 1990: %s (1 elevated, 2 high, 3 extreme); episodes %d; daily series %s days" % (
            json.dumps(by, sort_keys=True), len(doc["episodes"]), len((doc.get("daily") or {}).get("dates") or [])))
        check(by.get(3, 0) >= 10 and len(doc["episodes"]) == len(D.EPISODES), "the extreme stretches and every named episode are there")
        check(doc["rules"]["no_alarm_under_usd_mn"] == D.SMALL and doc["rules"]["high_rank_needs_times"] == D.RANK_HIGH_TIMES, "the rules published are the module's")
        check(all(doc.get(k) is False for k in ("calls_eligible", "sizing_eligible", "forecast_qualified")), "a record of what was reported: no call, sizing or forecast flag")
        blob = gzip.compress(json.dumps({"made_by": "justhodl-fails-to-deliver %s (dealer_fails %s), its own run of %s; cut by ops 7243" % (doc.get("version"), doc.get("layer_version"), doc["generated_at"][:19]),
                                         "dealers": doc, "desk_dealers": desk["dealers"]}, separators=(",", ":")).encode(), 9)
        text = base64.b64encode(blob).decode()
        r.lines.append("<!-- DATA dealers-published %d bytes" % len(blob))
        r.lines.extend(text[i:i + 160] for i in range(0, len(text), 160))
        r.lines.append("DATA-END -->")
        r.kv(hand_runs=1, weeks=len(weeks), as_of=doc["as_of"], dealers_bytes=len(raw), highest_level=doc["headline"]["highest_level_name"], problems=len(fails))
        if not fails:
            r.ok("1.2.0 has published: the equity desk as it was, and Treasuries and primary dealers weekly from July 1990")


if __name__ == "__main__":
    main()
