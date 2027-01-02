"""ops 7107 - justhodl-etf-universe 1.1.0: one run, started by hand and disclosed. APPLY, once.

Why: version 1.1.0 reads the second bank's holdings (ten more issuers), gives every line of every fund its asset class
and sums the funds' flows by class. Its own run is at 12:12 UTC tomorrow; this op publishes the documents today.

  1. the function is the repo's 1.1.0 (byte for byte), its schedule is live
  2. what is published now (before)
  3. ONE run, watched by the headline it writes last - unless 1.1.0 has already published, then nothing is run
  4. what it wrote: funds, assets and flows as before; the asset classes; funds' holdings by source

It runs the function for version 1.1.0 only, and only once. Never use it as a follow-up check (ops 7082 is the
read-only one).
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-etf-universe" / "source"))
NAME = "ops_7107_etf_universe_run_1_1_0"
TARGET = "1.1.0"
FN = "justhodl-etf-universe"
MODULES = ("lambda_function.py", "eu_build.py")
LIVE = "justhodl-dashboard-live"
MASK = re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[A-Za-z0-9_\-\.]+", re.I)
ADDR = re.compile(r"[A-Za-z0-9._%+\-]+\x40[A-Za-z0-9.\-]+\.[A-Za-z]{2,}")


def clean(text):
    return ADDR.sub("[address]", MASK.sub(r"\1***", str(text)))


def main():
    import boto3
    from ops_report import report
    import first_light as FL
    import lambda_function as L
    import eu_build as B
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def say(text, limit=1800):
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

        def doc_of(key):
            raw = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        r.heading("7107 - the ETF universe: one run of %s, %s" % (TARGET, datetime.now(timezone.utc).isoformat(timespec="minutes")))
        if B.VERSION != TARGET:
            stop("this op belongs to version %s; the repo holds %s: nothing is run" % (TARGET, B.VERSION))
        FL.prepare(r, say, check, stop, FN, MODULES)

        r.section("What is published now")
        before = doc_of(L.HEAD_KEY)
        b_tot = before["totals"]
        say("version %s, generated %s, as of %s: %d funds (%d current), $%.2ftn of assets; flows 1d %.0f, 5d %.0f, 20d %.0f ($m); holdings by source %s" % (
            before.get("version"), before.get("generated_at"), before.get("as_of"), b_tot["funds"], b_tot["current"], b_tot["aum"] / 1e12, b_tot["w1"] / 1e6, b_tot["w5"] / 1e6, b_tot["w20"] / 1e6,
            (before.get("sources") or {}).get("holdings")))

        ran = None
        if before.get("version") == TARGET and (before.get("lookthrough") or {}).get("classes"):
            r.section("Already published")
            r.ok("version %s has published (generated %s): the function is NOT run again by this op" % (TARGET, before.get("generated_at")))
        else:
            r.section("One run")
            ran, _head = FL.start_once(say, stop, FN, L.HEAD_KEY, 600)
            time.sleep(8)

        r.section("What it wrote")
        head = doc_of(L.HEAD_KEY)
        tot, src = head["totals"], head["sources"]
        say("version %s, generated %s, as of %s, run %s s" % (head.get("version"), head.get("generated_at"), head.get("as_of"), head.get("run_seconds")))
        say("totals: %s" % json.dumps(tot))
        say("holdings by source: %s" % json.dumps(src.get("holdings")))
        check(head.get("version") == TARGET and abs(tot["funds"] - b_tot["funds"]) <= 60 and abs(tot["aum"] - b_tot["aum"]) <= 0.03 * b_tot["aum"],
              "version %s published: %d funds and $%.2ftn of assets (before: %d, $%.2ftn) - the funds and their flows are read as before" % (head.get("version"), tot["funds"], tot["aum"] / 1e12, b_tot["funds"], b_tot["aum"] / 1e12))
        cls = (head.get("lookthrough") or {}).get("classes") or []
        for c in cls:
            say("  %-36s funds hold $%.1fbn; %d funds have 1%% or more in it; flows into it: 1 day $%.2fbn, 5 days $%.2fbn, 20 days $%.2fbn" % (
                c["name"], (c["val"] or 0) / 1e9, c["funds"], (c["lt1"] or 0) / 1e9, (c["lt5"] or 0) / 1e9, (c["lt20"] or 0) / 1e9))
        val = {c["name"]: c["val"] or 0 for c in cls}
        check(val.get("US stocks", 0) > 5e12 and val.get("Treasuries", 0) > 2e11 and val.get("Corporate and other bonds", 0) > 2e11 and val.get("Not told", 0) <= 0.08 * max(1.0, sum(val.values())),
              "every asset class: US stocks $%.2ftn, Treasuries $%.2ftn, corporate and other bonds $%.2ftn; not told %.1f%%" % (
                  val.get("US stocks", 0) / 1e12, val.get("Treasuries", 0) / 1e12, val.get("Corporate and other bonds", 0) / 1e12, 100.0 * val.get("Not told", 0) / max(1.0, sum(val.values()))))
        own = sum(v for k, v in (src.get("holdings") or {}).items() if k not in ("FMP holdings file", "none"))
        own_before = sum(v for k, v in ((before.get("sources") or {}).get("holdings") or {}).items() if k not in ("FMP holdings file", "none"))
        check(own >= own_before, "funds read from their issuers' own files: %d (before: %d)" % (own, own_before))
        for t in ("SPY", "BND", "AGG", "TLT", "MUB", "ARKK", "SMH"):
            try:
                fd = doc_of(L.OUT + "/f/%s.json" % t)
                say("  %-5s holdings from %s as of %s (%d lines): %s" % (t, fd["holdings"]["source"], fd["holdings"]["as_of"], fd["holdings"]["n"], fd.get("mix")))
            except Exception as exc:             # noqa: BLE001
                say("  %s: %s" % (t, type(exc).__name__))
        lt = head["lookthrough"]
        say("most owned by funds: %s" % [(x["t"], x["out"], x["funds"]) for x in lt["most_owned"][:10]])
        check(lt["most_owned"] and lt["most_owned"][0]["out"] <= 70, "the stock most owned by funds is owned %s%%" % lt["most_owned"][0]["out"])

        r.section("The run's own account")
        try:
            ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, filterPattern="REPORT", limit=30).get("events", [])
            for e in ev[-2:]:
                say(e["message"].strip()[:300])
            errs = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, filterPattern='?"Traceback" ?"Task timed out" ?"Runtime exited"', startTime=int((time.time() - 3600) * 1000), limit=5).get("events", [])
            check(not errs, "no error, timeout or memory failure in its log in the last hour: %s" % [e["message"][:160] for e in errs])
        except Exception as exc:                 # noqa: BLE001
            say("log: %s" % type(exc).__name__)
        r.kv(failed_checks=len(fails), ran=ran.isoformat(timespec="seconds") if ran else "", version=head.get("version"), funds=tot["funds"], classes=len(cls))
        if fails:
            raise SystemExit(1)
        r.ok("the universe %s is published: %d funds, %d asset classes" % (TARGET, tot["funds"], len(cls)))


if __name__ == "__main__":
    main()
