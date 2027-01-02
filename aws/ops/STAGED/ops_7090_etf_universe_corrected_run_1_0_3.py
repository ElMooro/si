"""ops 7090 - justhodl-etf-universe 1.0.3: one corrected run, started by hand and disclosed. APPLY, once.

Why: the funds that only FMP's file knows were counted at FMP's market value. 1,380 of the 1,456 are tickers FMP
itself marks as not trading (matured notes, closed funds, old tickers of renamed funds, bonds of companies marked as
funds), and they carried 2.29 tn dollars that are no fund's assets: notes of a bank stood among the largest funds.
State Street's catalogue prints a trademark sign after two tickers, so gold stood twice. Version 1.0.3 makes no
estimate for a ticker FMP says does not trade and reads a ticker as an exchange writes it. Its own run is at
12:12 UTC tomorrow; this op publishes the corrected documents today.

  1. the function is the repo's 1.0.3 (byte for byte), its schedule is live
  2. what is published now (before)
  3. ONE run, watched by the headline it writes last - unless 1.0.3 has already published, then nothing is run
  4. what it wrote: what left the table and what it carried; the classes add up to the whole; the largest funds
  5. the documents read back through the site; the run's own account

It runs the function for version 1.0.3 only, and only once. Never use it as a follow-up check (ops 7082 is the
read-only one).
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
NAME = "ops_7090_etf_universe_corrected_run_1_0_3"
TARGET = "1.0.3"
FN = "justhodl-etf-universe"
MODULES = ("lambda_function.py", "eu_build.py")
LIVE = "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
MASK = re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[A-Za-z0-9_\-\.]+", re.I)
ADDR = re.compile(r"[A-Za-z0-9._%+\-]+\x40[A-Za-z0-9.\-]+\.[A-Za-z]{2,}")
LEFT = "not_trading_left_out"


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

        r.heading("7090 - the ETF universe: the corrected run of %s, %s" % (TARGET, datetime.now(timezone.utc).isoformat(timespec="minutes")))
        if B.VERSION != TARGET:
            stop("this op belongs to version %s; the repo holds %s: nothing is run" % (TARGET, B.VERSION))
        FL.prepare(r, say, check, stop, FN, MODULES)

        r.section("What is published now")
        before = doc_of(L.HEAD_KEY)
        b_tot, b_rows = before["totals"], table(L.FUNDS_KEY)
        say("version %s, generated %s, as of %s: %d funds, $%.2ftn of assets; flows 1d %.0f, 5d %.0f, 20d %.0f ($m)" % (
            before.get("version"), before.get("generated_at"), before.get("as_of"), b_tot["funds"], b_tot["aum"] / 1e12, b_tot["w1"] / 1e6, b_tot["w5"] / 1e6, b_tot["w20"] / 1e6))
        say("estimated from FMP's file: %s funds, $%.2ftn" % (before["sources"]["funds"].get("fmp"), (before["sources"]["aum_usd"].get("fmp") or 0) / 1e12))

        ran = None
        if before.get("version") == TARGET and LEFT in (before.get("sources") or {}):
            r.section("Already corrected")
            r.ok("version %s has published (generated %s): the function is NOT run again by this op" % (TARGET, before.get("generated_at")))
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
        check(head.get("version") == TARGET and head.get("schema") == B.SCHEMA and len(rows) == tot["funds"], "version %s published: %d funds in the headline and in the whole table" % (head.get("version"), len(rows)))
        left = src.get(LEFT) or 0
        now_t = {f["t"] for f in rows}
        odd = sorted(t for t in now_t if not re.fullmatch(r"[A-Z0-9]{1,6}([.\-][A-Z0-9]{1,3})?", str(t)))
        check(left >= 1000 and not odd, "%d tickers that only FMP's file knows and FMP says do not trade were left out; every ticker in the table is a ticker (%d are not)" % (left, len(odd)))
        check(src.get("mutual_fund_share_classes_left_out", 0) >= 40 and not [f for f in rows if B.share_class(f["t"]) and f["src"] != "etfg"], "no mutual fund's share class is among the funds (%s left out)" % src.get("mutual_fund_share_classes_left_out"))
        est = sorted((f for f in rows if f["src"] == "fmp"), key=lambda f: -(f["aum"] or 0))
        say("estimated from FMP's file now: %d funds, $%.1fbn; the largest %s" % (len(est), sum(f["aum"] or 0 for f in est) / 1e9, [(f["t"], round((f["aum"] or 0) / 1e9, 1)) for f in est[:14]]))
        if ran:
            gone = [f for f in b_rows if f["t"] not in now_t]
            g_aum = sum(f["aum"] or 0 for f in gone if f["current"])
            say("left the table: %d funds that carried $%.2ftn; the largest %s" % (len(gone), g_aum / 1e12, [(f["t"], str(f.get("name"))[:26], round((f["aum"] or 0) / 1e9)) for f in sorted(gone, key=lambda f: -(f["aum"] or 0))[:16]]), 2600)
            check(abs((b_tot["aum"] - tot["aum"]) - g_aum) <= 0.01 * b_tot["aum"], "assets: $%.2ftn before, $%.2ftn now; what left carried $%.2ftn" % (b_tot["aum"] / 1e12, tot["aum"] / 1e12, g_aum / 1e12))
            for k in ("w1", "w5", "w20"):
                g = sum(f.get(k) or 0 for f in gone if f["current"])
                check(abs(tot[k] - (b_tot[k] - g)) <= max(3e8, 0.02 * abs(b_tot[k])), "%s: %.0f $m before, %.0f $m now; what left carried %.0f $m" % (k, b_tot[k] / 1e6, tot[k] / 1e6, g / 1e6))
        # ETF Global alone lists some 5,450 funds; the 6,000 this bound once asked for counted the tickers that no longer trade
        check(tot["funds"] >= 5000 and tot["current"] >= 0.9 * tot["funds"] and 1.2e13 < tot["aum"] < 2e13, "as of %s: %d funds, %d with a current reading, $%.2ftn of assets" % (head["as_of"], tot["funds"], tot["current"], tot["aum"] / 1e12))
        for k in ("aum", "w1", "w5", "w20"):
            s = sum(g[k] or 0 for g in head["by"]["asset_class"])
            check(abs(s - tot[k]) <= max(100.0, 1e-9 * abs(tot[k])) + len(head["by"]["asset_class"]), "%s by asset class sums to the whole: %.0f against %.0f" % (k, s, tot[k]))
        say("largest: %s" % [(x["t"], round((x.get("aum") or 0) / 1e9)) for x in (head["boards"].get("largest") or [])[:14]])
        say("issuers: %s" % [(g["name"], g["n"], round(g["aum"] / 1e9)) for g in head["by"]["issuer"][:8]])
        for name in ("in1", "out1", "in5", "out5"):
            say("%-5s %s" % (name, [(x["t"], round((x.get("w1" if name.endswith("1") else "w5") or 0) / 1e6)) for x in (head["boards"].get(name) or [])[:8]]))
        big = sorted(rows, key=lambda f: -(f["aum"] or 0))[:40]
        say("the largest funds: %s" % [(f["t"], round((f["aum"] or 0) / 1e9), f["src"]) for f in big], 2600)
        check(not [f for f in big if f["src"] == "fmp"] and len({f["t"] for f in big}) == 40, "none of the forty largest funds is an estimate from FMP's file, and none stands twice")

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
        r.kv(failed_checks=len(fails), ran=ran.isoformat(timespec="seconds") if ran else "", as_of=head["as_of"], funds=tot["funds"], aum_tn=round(tot["aum"] / 1e12, 2), not_trading_left_out=left)
        if fails:
            raise SystemExit(1)
        r.ok("the ETF universe is corrected: %s, %d funds, $%.2ftn" % (head["as_of"], tot["funds"], tot["aum"] / 1e12))


if __name__ == "__main__":
    main()
