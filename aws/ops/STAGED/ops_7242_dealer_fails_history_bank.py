#!/usr/bin/env python3
"""ops 7242 - APPLY, safe to run again: bank the dealer fails history that no longer changes (July 1990 - March 2013).

Khalid, 2026-12-03: "add also treasuries and primary dealers fails to receive and fails to deliver ... and go back
with all the data to 1996 so we can clearly see what happen during crisis".

The New York Fed's present report starts in April 2013 and its service carries the older series only from January
1998; the eight years before that are in its fails file, which it has withdrawn from its site and which the Internet
Archive keeps as it was served on 2012-10-19. ops 7241 read all of it without writing and found the file equal to the
service on 5,764 of 5,786 figures over the 768 weeks both cover (22 figures in five weeks were revised later).

What this op writes, once, under data/warm/nyfed-research/ (public figures, a public folder):
    dealer-fails/original/pridealers_failsdata-20121019.xls     the file, byte for byte as the archive served it
    dealer-fails/original/pd-older-series.json                  the service's answer, byte for byte
    dealer-fails-history.json                                   the frozen stretch the engine reads (dealer_fails.py)
A second run writes nothing if the banked history is the same; it refuses (and writes nothing) if it differs.

Then the engine in this checkout (1.2.0, not yet deployed) is run as a dry run against the real bucket, read only, so
the whole layer is seen end to end on real data before any deploy. Its dealers document is kept in the report as a
DATA block for the page's tests. No engine is invoked.
"""
from pathlib import Path
import base64
import gzip
import importlib.util
import json
import re
import sys
import time
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7242_dealer_fails_history_bank"
BUCKET = "justhodl-dashboard-live"
SRC = ROOT / "aws" / "lambdas" / "justhodl-fails-to-deliver" / "source"
FOLDER = "data/warm/nyfed-research/"
HISTORY = FOLDER + "dealer-fails-history.json"
FILE_KEY = FOLDER + "dealer-fails/original/pridealers_failsdata-20121019.xls"
SERVICE_KEY = FOLDER + "dealer-fails/original/pd-older-series.json"


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def main():
    from ops_report import report
    G = load("ops_7241")
    R = load("ops_7224")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:900])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7242 - the dealer fails history, July 1990 to March 2013, banked (apply; safe to run again)")
        r.section("A. read and proven")
        D, sheet, service, sources, present, kept_at, raw, body, s3 = G.gather(r.log)
        sources["file"]["kept_at"], sources["service"]["kept_at"] = FILE_KEY, SERVICE_KEY
        doc = D.frozen_history(sheet, service, sources)
        chk = doc["file_against_service"]
        check(chk["differ"] <= 0.01 * chk["cells"], "the file equals the service on %s of %s figures over %d common weeks (%s .. %s)" % (
            format(chk["equal"], ","), format(chk["cells"], ","), chk["weeks"], chk["first"], chk["last"]))
        now = datetime.now(timezone.utc).isoformat()
        doc.update(banked_at=now, banked_by="ops 7242", note="Federal Reserve Bank of New York, FR 2004 settlement fails, millions of dollars, cumulative by week. "
                   "This stretch no longer changes: the file is read before %s, the service from then to the week before %s." % (D.SERVICE_FROM, D.PRESENT_FROM))

        r.section("B. the bank")
        try:
            was = json.loads(s3.get_object(Bucket=BUCKET, Key=HISTORY)["Body"].read())
        except Exception as e:  # noqa: BLE001
            was = None
            r.log("nothing banked yet (%s)" % type(e).__name__)
        if was is None:
            s3.put_object(Bucket=BUCKET, Key=FILE_KEY, Body=raw, ContentType="application/vnd.ms-excel", CacheControl="max-age=86400")
            s3.put_object(Bucket=BUCKET, Key=SERVICE_KEY, Body=body, ContentType="application/json", CacheControl="max-age=86400")
            s3.put_object(Bucket=BUCKET, Key=HISTORY, Body=json.dumps(doc, separators=(",", ":")).encode(), ContentType="application/json", CacheControl="no-cache")
            r.ok("written: the file (%s B), the service's answer (%s B), the history (%d weeks)" % (format(len(raw), ","), format(len(body), ","), len(doc["weeks"])))
        elif was.get("weeks") == doc["weeks"] and was.get("values") == doc["values"]:
            r.ok("already banked on %s and the same, week for week: nothing written" % str(was.get("banked_at"))[:19])
        else:
            check(False, "a different history is banked (%s weeks, banked %s): nothing written" % (len(was.get("weeks") or []), str(was.get("banked_at"))[:19]))
        back = json.loads(s3.get_object(Bucket=BUCKET, Key=HISTORY)["Body"].read())
        read = D.read_history(back)
        check(len(read) == 1187 and min(read) == "1990-07-04" and max(read) == "2013-03-27" and back["values"] == doc["values"],
              "read back: %d weeks %s .. %s, the figures written" % (len(read), min(read), max(read)))
        for key in (FILE_KEY, SERVICE_KEY, HISTORY):
            h = s3.head_object(Bucket=BUCKET, Key=key)
            r.log("  %s: %s B, written %s" % (key, format(h["ContentLength"], ","), h["LastModified"].isoformat()[:19]))

        r.section("C. the engine of this checkout on the real bucket (dry run, read only)")
        sys.path.insert(0, str(SRC))
        spec = importlib.util.spec_from_file_location("ftd_engine", str(SRC / "lambda_function.py"))
        L = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(L)
        import boto3
        from botocore.config import Config
        db = R.ReadOnly(boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=40, retries={"max_attempts": 4, "mode": "standard"})))
        L.s3 = db
        L.print = lambda *a, **k: None
        kept = {}
        encode = L._encode

        def keep(value):
            if isinstance(value, dict) and value.get("layer") == "dealer-fails":
                kept["dealers"] = value
            elif isinstance(value, dict) and value.get("boards"):
                kept["desk"] = value
            return encode(value)
        L._encode = keep
        t0 = time.time()
        out = L.lambda_handler({"dry_run": True}, None)
        r.log("ran %.1f s, %d objects read, nothing written; engine version %s" % (time.time() - t0, db.gets, out.get("version")))
        dl = out.get("dealers") or {}
        check(dl.get("ok") is True and dl.get("weeks", 0) >= 1900, "the dealers layer is built: %s" % json.dumps(dl))
        doc2 = kept.get("dealers") or {}
        if doc2:
            r.log("dealers document: %s B; as of %s; quality %s" % (format(dl.get("bytes") or 0, ","), doc2["as_of"], json.dumps(doc2["quality"])))
            r.log("headline: %s" % json.dumps(doc2["headline"]))
            for c in doc2["classes"]:
                for side in ("deliver", "receive"):
                    v = c[side]
                    r.log("  %-18s %-8s %9s mn | 4 weeks %9s | normal %9s | x%-5s | 5y rank %-4s | %s%s" % (
                        c["name"], side, format(v["usd_mn"], ","), format(v["average_usd_mn"], ","), format(v["normal_usd_mn"], ","), v["x"], v["rank_5y"], v["level_name"],
                        " | highest since %s" % v["not_this_high_since"] if (v["pct_5y"] or 0) >= 90 else ""))
            by = {}
            for a in doc2["alarms"]:
                by[a["level"]] = by.get(a["level"], 0) + 1
            r.log("alarm stretches since 1990: %s (1 elevated, 2 high, 3 extreme)" % json.dumps(by, sort_keys=True))
            for e in doc2["episodes"]:
                s = e["series"].get("treasury.deliver") or {}
                r.log("  %-48s Treasuries to deliver: top %9s mn (%s), %sx normal, level %s, alarm %s .. %s" % (
                    e["name"][:48], format(s.get("top_usd_mn") or 0, ","), s.get("top_week"), s.get("x"), s.get("level"), s.get("alarm_from"), s.get("alarm_to")))
            check(doc2["weeks"][0] == "1990-07-04" and doc2["cols"]["treasury.deliver"][doc2["weeks"].index("2008-10-22")] == 2683588,
                  "the history starts in July 1990 and the week of 2008-10-22 reads 2,683,588 millions of Treasuries not delivered")
            desk = kept.get("desk") or {}
            check((desk.get("dealers") or {}).get("ok") is True, "the desk names the dealers document: %s" % json.dumps({k: (desk.get("dealers") or {}).get(k) for k in ("key", "as_of", "weeks", "late")}))
            blob = gzip.compress(json.dumps({"dealers": doc2, "desk_dealers": desk.get("dealers")}, separators=(",", ":")).encode(), 9)
            text = base64.b64encode(blob).decode()
            r.lines.append("<!-- DATA dealers-document %d bytes" % len(blob))
            r.lines.extend(text[i:i + 160] for i in range(0, len(text), 160))
            r.lines.append("DATA-END -->")
        r.kv(weeks_banked=len(back.get("weeks") or []), figures_equal=chk["equal"], figures_checked=chk["cells"], dealers_ok=dl.get("ok"), problems=len(fails))
        if not fails:
            r.ok("the history is banked and the layer builds on real data")


if __name__ == "__main__":
    main()
