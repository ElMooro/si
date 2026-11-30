"""ops 7089 - justhodl-etf-universe: one corrected run, started by hand and disclosed. APPLY, once.

Why: the universe published 44 share classes of BlackRock's index mutual funds as exchange-traded funds (they stand in
iShares' US catalogue beside the ETFs, each entry carrying the whole fund's assets): 484 bn dollars of assets that
are not ETF assets, the S&P 500 index fund six times over. Version 1.0.2 leaves out a share class that ETF Global does
not list. Its own run is at 12:12 UTC tomorrow; this op publishes the corrected documents today.

  1. the function is the repo's 1.0.2 (byte for byte), its schedule is live
  2. what is published now (before)
  3. ONE run, watched by the headline it writes last - unless 1.0.2 has already published, then nothing is run
  4. what it wrote: no share class among the funds, the classes add up to the whole, every flow sum as before
  5. the documents read back through the site; the run's own account

Run again, it does not start the function a second time. Never use it as a follow-up check (ops 7082 is the read-only one).
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-etf-universe" / "source"))
NAME = "ops_7089_etf_universe_one_corrected_run"
FN = "justhodl-etf-universe"
MODULES = ("lambda_function.py", "eu_build.py")
LIVE = "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
MASK = re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[A-Za-z0-9_\-\.]+", re.I)
ADDR = re.compile(r"[A-Za-z0-9._%+\-]+\x40[A-Za-z0-9.\-]+\.[A-Za-z]{2,}")
LEFT = "mutual_fund_share_classes_left_out"


def clean(text):
    return ADDR.sub("[address]", MASK.sub(r"\1***", str(text)))


def site(path):
    try:
        req = urllib.request.Request(BASE + path, headers={"User-Agent": UA, "Accept-Encoding": "gzip", "Cache-Control": "no-cache"})
        with urllib.request.urlopen(req, timeout=40) as resp:
            raw = resp.read()
            if resp.headers.get("Content-Encoding") == "gzip":
                raw = gzip.decompress(raw)
            return resp.status, raw
    except Exception as exc:                    # noqa: BLE001
        return getattr(exc, "code", 0), b""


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

        def table(key):
            doc = doc_of(key)
            return [dict(zip(doc["columns"], row)) for row in doc["rows"]]

        def classes(rows):
            return [f for f in rows if B.share_class(f["t"]) and f["src"] != "etfg"]

        r.heading("7089 - the ETF universe: one corrected run, %s" % datetime.now(timezone.utc).isoformat(timespec="minutes"))
        if B.VERSION != "1.0.2":
            stop("this op belongs to version 1.0.2; the repo holds %s: nothing is run" % B.VERSION)
        FL.prepare(r, say, check, stop, FN, MODULES)

        r.section("What is published now")
        before = doc_of(L.HEAD_KEY)
        b_tot, b_rows = before["totals"], table(L.FUNDS_KEY)
        b_cls = classes(b_rows)
        say("version %s, generated %s, as of %s: %d funds, $%.2ftn of assets; flows 1d %.0f, 5d %.0f, 20d %.0f ($m)" % (
            before.get("version"), before.get("generated_at"), before.get("as_of"), b_tot["funds"], b_tot["aum"] / 1e12, b_tot["w1"] / 1e6, b_tot["w5"] / 1e6, b_tot["w20"] / 1e6))
        say("share classes among the funds: %d, carrying $%.1fbn; with a flow reading: %d" % (
            len(b_cls), sum(f["aum"] or 0 for f in b_cls) / 1e9, sum(1 for f in b_cls if f.get("w1") is not None or f.get("w5") is not None)))

        ran = None
        if before.get("version") == B.VERSION and LEFT in (before.get("sources") or {}):
            r.section("Already corrected")
            r.ok("version %s has published (generated %s): the function is NOT run again by this op" % (B.VERSION, before.get("generated_at")))
        else:
            r.section("One run")
            ran, _head = FL.start_once(say, stop, FN, L.HEAD_KEY, 600)
            time.sleep(8)

        r.section("What it wrote")
        head = doc_of(L.HEAD_KEY)
        tot, src = head["totals"], head["sources"]
        rows = table(L.FUNDS_KEY)
        say("version %s, generated %s, as of %s, run %s s" % (head.get("version"), head.get("generated_at"), head.get("as_of"), head.get("run_seconds")))
        say("totals: %s" % json.dumps(tot))
        say("sources: %s" % json.dumps(src), 2400)
        check(head.get("version") == B.VERSION and head.get("schema") == B.SCHEMA and len(rows) == tot["funds"], "version %s published: %d funds in the headline and in the whole table" % (head.get("version"), len(rows)))
        left = src.get(LEFT) or 0
        check(not classes(rows) and left >= 40, "no share class of a mutual fund is among the funds; %d left out (ETF Global lists none of them)" % left)
        if ran:
            check(abs((b_tot["funds"] - tot["funds"]) - len(b_cls)) <= 25, "funds: %d before, %d now (%d share classes were among them)" % (b_tot["funds"], tot["funds"], len(b_cls)))
            gone = sum(f["aum"] or 0 for f in b_cls)
            check(abs((b_tot["aum"] - tot["aum"]) - gone) <= 0.01 * b_tot["aum"], "assets: $%.2ftn before, $%.2ftn now; the share classes carried $%.1fbn" % (b_tot["aum"] / 1e12, tot["aum"] / 1e12, gone / 1e9))
            for k in ("w1", "w5", "w20"):
                check(abs(tot[k] - b_tot[k]) <= max(5e7, 0.005 * abs(b_tot[k])), "%s: %.0f $m before, %.0f $m now (the share classes carried no flow)" % (k, b_tot[k] / 1e6, tot[k] / 1e6))
        check(tot["funds"] >= 6000 and tot["current"] >= 0.9 * tot["funds"] and 1.2e13 < tot["aum"] < 3e13, "as of %s: %d funds, %d with a current reading, $%.2ftn of assets" % (head["as_of"], tot["funds"], tot["current"], tot["aum"] / 1e12))
        for k in ("aum", "w1", "w5", "w20"):
            s = sum(g[k] or 0 for g in head["by"]["asset_class"])
            check(abs(s - tot[k]) <= max(100.0, 1e-9 * abs(tot[k])) + len(head["by"]["asset_class"]), "%s by asset class sums to the whole: %.0f against %.0f" % (k, s, tot[k]))
        say("largest: %s" % [(x["t"], round((x.get("aum") or 0) / 1e9)) for x in (head["boards"].get("largest") or [])[:14]])
        say("issuers: %s" % [(g["name"], g["n"], round(g["aum"] / 1e9)) for g in head["by"]["issuer"][:8]])
        for name in ("in1", "out1", "in5", "out5"):
            say("%-5s %s" % (name, [(x["t"], round((x.get("w1" if name.endswith("1") else "w5") or 0) / 1e6)) for x in (head["boards"].get(name) or [])[:8]]))
        check(not [x for n in head["boards"] for x in head["boards"][n] if B.share_class(x.get("t"))], "no board carries a share class")

        r.section("Through the site")
        for path, need in (("/data/etf-universe.json", LEFT.encode()), ("/data/etf-universe/funds.json", b'"etf-universe-funds.v1"'), ("/data/etf-universe/f/IVV.json", b'"etf-universe-fund.v1"')):
            st, raw = site(path + "?fl=%d" % int(time.time()))
            check(st == 200 and need in raw, "%s answers %d, %.0f KB, the corrected document" % (path, st, len(raw) / 1024))

        r.section("The run's own account")
        try:
            ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, filterPattern="REPORT", startTime=int((time.time() - 6 * 3600) * 1000), limit=20).get("events", [])
            for e in ev[-3:]:
                say("%s %s" % (datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%H:%M:%S"), e["message"].strip()[:300]))
            errs = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, filterPattern='?"Traceback" ?"Task timed out" ?"Runtime exited"', startTime=int((time.time() - 3600) * 1000), limit=5).get("events", [])
            check(not errs, "no error, timeout or memory failure in its log in the last hour: %s" % [e["message"][:160] for e in errs])
        except Exception as exc:                 # noqa: BLE001
            say("log: %s" % type(exc).__name__)
        r.kv(failed_checks=len(fails), ran=ran.isoformat(timespec="seconds") if ran else "", as_of=head["as_of"], funds=tot["funds"], aum_tn=round(tot["aum"] / 1e12, 2), left_out=left)
        if fails:
            raise SystemExit(1)
        r.ok("the ETF universe is corrected: %s, %d funds, $%.2ftn" % (head["as_of"], tot["funds"], tot["aum"] / 1e12))


if __name__ == "__main__":
    main()
