#!/usr/bin/env python3
"""ops 7311 - APPLY ONCE: the China money and credit bank is deployed and runs once (its first fill).

Khalid, 2026-12-06 21:50 CT: "Continue with these: What I'd add, in order" - 3. China money and credit (a repair).

  A. what is deployed: justhodl-china-money's code is the repository's, byte for byte; its daily schedule exists
  B. the bucket's engine list is brought level with the repository's (previous copy backed up)
  C. justhodl-china-money 1.0.0, ONCE by hand (disclosed to the owner): the first fill - about 67 requests to the
     People's Bank's public site, one a second, asked as ourselves. Then: the reading is published, the panel and the
     state are kept, the tables as published are kept OUTSIDE the published folder and a stranger is refused them

NEVER re-run as a check (every run of this op runs the bank): ops 7310 (the dry run) and ops 7312 (own runs and the
page in a browser) are the re-runnable ones. No key is read; a signed code address is used and never logged.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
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
NAME = "ops_7311_china_money_bank_first_light"
ACCOUNT = "857687956942"
BUCKET, PRIVATE = "justhodl-dashboard-live", "justhodl-ops-private-%s" % ACCOUNT
FN, OUT = "justhodl-china-money", "data/china-money.json"
PANEL, STATE, CLOSED = "data/warm/china-money/panel.json.gz", "data/warm/china-money/_state.json.gz", "china-money-bank/original/"
ENGINES = "data/engine-manifest.json"
FILES = ("lambda_function.py", "pboc_tables.py", "china_money.py")
SCHEDULE = "justhodl-china-money-daily"
ISIN, FIGI = re.compile(r"\b[A-Z]{2}[A-Z0-9]{9}\d\b"), re.compile(r"\bBBG[A-Z0-9]{9}\b")


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"\b\d{12}\b", "<account>", text)
    text = ISIN.sub("<isin>", FIGI.sub("<figi>", text))
    return re.sub(r"\b[A-Za-z0-9_\-]{48,}\b", "<long token>", text).replace("\n", " ")


def stranger(key):
    """What someone with no credentials gets for a key of the bucket: the HTTP status."""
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
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1100])
            if not ok:
                fails.append(text)
            return ok

        def unpacked(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        r.heading("ops 7311 - the China money and credit bank: deployed, and its first fill (apply once)")
        r.section("A. what is deployed")
        try:
            info = lam.get_function(FunctionName=FN)
            with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:          # signed address: never logged
                z = zipfile.ZipFile(io.BytesIO(resp.read()))
            held = set(z.namelist())
            same = all(n in held and z.read(n) == (ROOT / "aws/lambdas" / FN / "source" / n).read_bytes() for n in FILES)
            cfg = info["Configuration"]
            r.log("%s: code of %s; state %s; %s MB, %s s; handler %s" % (FN, str(cfg.get("LastModified"))[:19], cfg.get("State"), cfg.get("MemorySize"), cfg.get("Timeout"), cfg.get("Handler")))
            check(same and cfg.get("Timeout") == 600, "the deployed code is the repository's, byte for byte (%s)" % ", ".join(FILES))
        except Exception as e:  # noqa: BLE001
            check(False, "%s could not be read: %s" % (FN, type(e).__name__))
        try:
            sch = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name=SCHEDULE)
            check(sch.get("State") == "ENABLED" and sch.get("ScheduleExpression") == "cron(10 11 * * ? *)" and sch.get("Target", {}).get("Arn", "").endswith(":function:" + FN),
                  "its schedule %s: %s %s, %s" % (SCHEDULE, sch.get("ScheduleExpression"), sch.get("ScheduleExpressionTimezone"), sch.get("State")))
        except Exception as e:  # noqa: BLE001
            r.warn("the schedule %s could not be read from here (%s): ops 7312 reads the bank's own run instead" % (SCHEDULE, type(e).__name__))
        if fails:
            r.fail("nothing was changed and the bank was not run")
            raise SystemExit(1)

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
            elif lost or gained != [FN]:
                r.warn("the two lists differ by more than this engine (gained %s, no longer named %s): left as it is" % (gained[:6], lost[:6]))
            else:
                s3.put_object(Bucket=PRIVATE, Key="backups/engine-manifest/%s/engine-manifest.before.json" % stamp, Body=old_raw, ContentType="application/json")
                s3.put_object(Bucket=BUCKET, Key=ENGINES, Body=body, ContentType="application/json", CacheControl="max-age=900")
                check(s3.get_object(Bucket=BUCKET, Key=ENGINES)["Body"].read() == body, "the bucket's engine list is the repository's: %d engines, this one added (previous copy backed up privately under %s)" % (len(mine), stamp))
        except Exception as e:  # noqa: BLE001
            r.warn("the bucket's engine list was not refreshed: %s" % type(e).__name__)

        r.section("C. the first fill, once")
        before = sorted(k["Key"] for k in s3.list_objects_v2(Bucket=BUCKET, Prefix="data/warm/china-money/").get("Contents", []))
        r.log("before: %d objects under the bank's folder; a stranger gets %s for the reading" % (len(before), stranger(OUT)))
        t0 = time.time()
        resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
        out = json.loads(resp["Payload"].read() or b"{}")
        r.log("%s ran %.0f s; status %s; function error %s" % (FN, time.time() - t0, resp.get("StatusCode"), resp.get("FunctionError")))
        r.log("its answer: requests %s, refused %s, stopped %s, month %s, %s months behind, objects written %s; problems %s" % (
            out.get("requests"), out.get("refused"), out.get("stopped"), out.get("month"), out.get("months_behind"), out.get("objects_written"), clean(json.dumps(out.get("problems"), ensure_ascii=False))[:500]))
        if check(not resp.get("FunctionError") and out.get("ok") is True and out.get("version") == "1.0.0" and not out.get("years_still_to_fetch"),
                 "the bank filled every year in one run: %s" % clean(json.dumps(out.get("held")))):
            doc = unpacked(OUT)
            fin, imp = doc.get("financing") or {}, doc.get("credit_impulse") or {}
            check(doc.get("schema") == "china-money.v1" and doc.get("ok") and doc.get("month"), "the reading: %s" % clean(doc.get("headline")))
            r.log("   broad money %s trn, %s%% on the year (three months ago %s%%, a year ago %s%%); narrow %s%%; cash %s%%; narrow less broad %s points" % (
                doc["money"]["m2"]["level_trn"], doc["money"]["m2"]["yoy_pct"], doc["money"]["m2"]["yoy_pct_3m_ago"], doc["money"]["m2"]["yoy_pct_12m_ago"],
                doc["money"]["m1"]["yoy_pct"], doc["money"]["m0"]["yoy_pct"], doc.get("m1_less_m2_pp")))
            r.log("   financing %s trn, %s%% on the year (%s); month %s trn; twelve months %s trn (%s%% on the year before); government bonds %s%% of it; the rest growing %s%%" % (
                fin.get("stock_trn"), fin.get("stock_yoy_pct"), fin.get("trend"), fin.get("flow_month_trn"), fin.get("flow_12m_trn"), fin.get("flow_12m_yoy_pct"),
                fin.get("government_bonds_share_of_12m_flow_pct"), fin.get("other_than_government_bonds_yoy_pct")))
            r.log("   credit impulse %s points (three months ago %s, a year ago %s); the bank's growth changed %s points in twelve months" % (
                imp.get("pp"), imp.get("pp_3m_ago"), imp.get("pp_12m_ago"), imp.get("stock_growth_change_12m_pp")))
            held = doc.get("held") or {}
            check(held.get("first_month") == "2016-01" and (held.get("months_of_money") or 0) >= 130 and held.get("months_of_money") == held.get("months_of_financing_stock") == held.get("months_of_financing_flow"),
                  "held from %s: %s months of money, of the financing stock and of its flow" % (held.get("first_month"), held.get("months_of_money")))
            panel, state = unpacked(PANEL), unpacked(STATE)
            check(len(panel["money"]["m2"]) == held.get("months_of_money") and len(state.get("years") or {}) >= 11, "the panel and the state are kept: %d months, %d years (%s complete)" % (
                len(panel["money"]["m2"]), len(state.get("years") or {}), sum(1 for v in state["years"].values() if v.get("complete"))))
            originals = [k["Key"] for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=CLOSED) for k in page.get("Contents", [])]
            check(len(originals) == 3 * len(state["years"]) and all(k.endswith(".htm.gz") for k in originals), "the tables as published are kept outside the published folder: %d files under %s" % (len(originals), CLOSED))
            check(originals and stranger(originals[0]) == 403 and stranger(originals[-1]) == 403, "a stranger is refused them (HTTP %s)" % (stranger(originals[0]) if originals else None))
            check(stranger(OUT) == 200, "a stranger can read the reading, as meant (figures with their source named)")
            body = json.dumps(doc, ensure_ascii=False)
            check("attachDir" in body and not re.search(r"[\w.+-]+\x40[\w-]+\.", body), "the reading names the three tables' addresses and carries no contact of any person; %s bytes" % format(len(body.encode()), ","))

        r.section("Verdict")
        r.kv(problems=len(fails))
        if not fails:
            r.ok("the bank is live and filled. Its own run is daily 11:10 UTC. NEVER re-run this op as a check.")
        else:
            r.fail("%d checks failed" % len(fails))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
