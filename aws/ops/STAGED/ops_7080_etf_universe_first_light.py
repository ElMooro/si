"""ops 7080 - first light of justhodl-etf-universe. APPLY, once:

  1. the function is the repo's, its schedule is live, Lambda's own retry is 0, the deployed schedule manifest gains it
  2. ONE run of the function, started by hand and watched by the headline document it writes last
  3. what it wrote: the headline, the two whole tables, a fund's and a stock's own documents; the classes add up to
     the whole; holdings carry no identifier; the documents read back through the site

Run again, it does not start the function a second time: it reports what is there. Never use it as a follow-up check
(ops 7082 is the read-only one).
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
NAME = "ops_7080_etf_universe_first_light"
FN = "justhodl-etf-universe"
MODULES = ("lambda_function.py", "eu_build.py")
LIVE = "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
MASK = re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[A-Za-z0-9_\-\.]+", re.I)
ADDR = re.compile(r"[A-Za-z0-9._%+\-]+\x40[A-Za-z0-9.\-]+\.[A-Za-z]{2,}")
FUNDS = ("SPY", "IVV", "QQQ", "VOO", "TLT", "IBIT", "SOXL", "ARKK", "JEPI", "TQQQ")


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

        def held(key):
            try:
                return s3.head_object(Bucket=LIVE, Key=key)
            except Exception:                    # noqa: BLE001
                return None

        def doc_of(key):
            raw = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        r.heading("7080 - the ETF universe (every fund's flows and holdings): first light, %s" % datetime.now(timezone.utc).isoformat(timespec="minutes"))
        FL.prepare(r, say, check, stop, FN, MODULES)

        ran = None
        if held(L.HEAD_KEY):
            r.section("The engine is already lit")
            r.ok("%s is in the bucket (written %s): the function is NOT run again by this op" % (L.HEAD_KEY, held(L.HEAD_KEY)["LastModified"].strftime("%Y-%m-%d %H:%M:%S")))
        else:
            r.section("First light: one run")
            ran, _head = FL.start_once(say, stop, FN, L.HEAD_KEY, 880)
            time.sleep(8)

        r.section("What it wrote")
        head = doc_of(L.HEAD_KEY)
        tot, src = head["totals"], head["sources"]
        say("version %s, generated %s, as of %s, run %s s" % (head.get("version"), head.get("generated_at"), head.get("as_of"), head.get("run_seconds")))
        say("totals: %s" % json.dumps(tot))
        say("sources: %s" % json.dumps(src), 2400)
        check(head.get("schema") == B.SCHEMA and tot["funds"] >= 6000 and tot["current"] >= 0.9 * tot["funds"] and 1.2e13 < tot["aum"] < 3e13,
              "as of %s: %d funds, %d with a current reading, $%.2ftn of assets" % (head["as_of"], tot["funds"], tot["current"], tot["aum"] / 1e12))
        check((src["funds"].get("issuer") or 0) >= 300 and (src["funds"].get("etfg") or 0) >= 3000, "read from: issuers' own figures %s funds ($%.2ftn), ETF Global %s funds, estimated from FMP %s" % (
            src["funds"].get("issuer"), (src["aum_usd"].get("issuer") or 0) / 1e12, src["funds"].get("etfg"), src["funds"].get("fmp")))
        for k in ("aum", "w1", "w5", "w20"):
            s = sum(g[k] or 0 for g in head["by"]["asset_class"])
            check(abs(s - tot[k]) <= max(100.0, 1e-9 * abs(tot[k])) + len(head["by"]["asset_class"]), "%s by asset class sums to the whole: %.0f against %.0f" % (k, s, tot[k]))
        for name in ("in1", "out1", "in5", "out5", "in20", "out20", "in5_pct", "out5_pct", "runs_in", "runs_out", "largest"):
            rows = head["boards"].get(name) or []
            say("%-9s %s" % (name, [(x["t"], round((x.get("w5") or 0) / 1e6), x.get("p5"), x.get("run"), x.get("src"), x.get("note")) for x in rows[:6]]))
        check(all(len(head["boards"].get(n) or []) >= 20 for n in ("in1", "out1", "in5", "out5", "in20", "out20", "largest")) and all(-100 <= (x.get("p5") or 0) <= 100 for n in ("in5_pct", "out5_pct") for x in head["boards"][n]),
              "every board has its rows, and a flow's share of assets stays between -100% and 100%")
        lt = head["lookthrough"]
        say("look-through bought %s" % [(x["t"], round(x["lt5"] / 1e6)) for x in lt["bought"][:10]])
        say("look-through sold %s" % [(x["t"], round(x["lt5"] / 1e6)) for x in lt["sold"][:10]])
        check(len(lt["bought"]) >= 20 and len(lt["sold"]) >= 20 and all((x.get("out") or 0) <= 100 for x in lt["most_owned"]), "look-through boards are filled, and no stock is owned more than whole")
        funds, stocks = doc_of(L.FUNDS_KEY), doc_of(L.STOCKS_KEY)
        fx = {c: i for i, c in enumerate(funds["columns"])}
        check(len(funds["rows"]) == tot["funds"] and len(stocks["rows"]) >= 6000 and "note" in fx, "the whole tables: %d funds, %d securities held by a fund" % (len(funds["rows"]), len(stocks["rows"])))
        noted = [(row[fx["t"]], row[fx["note"]]) for row in funds["rows"] if row[fx["note"]]]
        say("funds with a recent note: %d; e.g. %s" % (len(noted), noted[:8]))
        n_f = sum(1 for _ in s3.get_paginator("list_objects_v2").paginate(Bucket=LIVE, Prefix=L.OUT + "/f/").search("Contents[]") if _)
        n_s = sum(1 for _ in s3.get_paginator("list_objects_v2").paginate(Bucket=LIVE, Prefix=L.OUT + "/s/").search("Contents[]") if _)
        check(n_f >= 6000 and n_s >= 6000, "%d fund documents and %d stock documents are in the bucket" % (n_f, n_s))

        r.section("Funds, one by one")
        bad = 0
        for t in FUNDS:
            if not held(L.OUT + "/f/%s.json" % t):
                say("%s: no document" % t)
                continue
            f = doc_of(L.OUT + "/f/%s.json" % t)
            say("%s: aum $%.1fbn, 1d %s, 5d %s, 20d %s ($m), run %s, as of %s, source %s, %d days, holdings %s from %s as of %s; notes %s" % (
                t, (f.get("aum") or 0) / 1e9, *[None if f.get(k) is None else round(f[k] / 1e6) for k in ("w1", "w5", "w20")], f.get("run"), f.get("as_of"), f.get("src"), len(f["series"]),
                f["holdings"]["n"], f["holdings"]["source"], f["holdings"]["as_of"], f.get("notes")))
        keys = [o["Key"] for o in s3.list_objects_v2(Bucket=LIVE, Prefix=L.OUT + "/f/", MaxKeys=1000).get("Contents", [])][::3]
        for k in keys:
            for row in doc_of(k)["holdings"]["rows"]:
                if B.id_shaped(row[0]) or any(B.id_shaped(w) for w in str(row[1] or "").split()):
                    bad += 1
        check(not bad, "%d fund documents read: no identifier stands in a ticker's place or in a name (%d found)" % (len(keys), bad))
        ivv, aapl = doc_of(L.OUT + "/f/IVV.json"), doc_of(L.OUT + "/s/AAPL.json")
        check(ivv["holdings"]["n"] >= 400 and len(ivv["series"]) >= 21 and aapl["n_funds"] >= 500 and (aapl["pct_of_shares_out"] or 0) > 5,
              "IVV opens with %d holdings and %d days; AAPL is held by %d funds (%.2f%% of its shares): %s" % (ivv["holdings"]["n"], len(ivv["series"]), aapl["n_funds"], aapl["pct_of_shares_out"] or 0, [x[0] for x in aapl["funds"][:6]]))

        r.section("Through the site")
        for path, need in (("/data/etf-universe.json", b'"schema":"%s"' % B.SCHEMA.encode()), ("/data/etf-universe/funds.json", b'"etf-universe-funds.v1"'), ("/data/etf-universe/stocks.json", b'"etf-universe-stocks.v1"'),
                           ("/data/etf-universe/f/IVV.json", b'"etf-universe-fund.v1"'), ("/data/etf-universe/s/AAPL.json", b'"etf-universe-stock.v1"')):
            st, raw = site(path + "?fl=%d" % int(time.time()))
            check(st == 200 and need in raw, "%s answers %d, %.0f KB, the document expected" % (path, st, len(raw) / 1024))

        r.section("The run's own account")
        try:
            ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, filterPattern="REPORT", limit=20).get("events", [])
            for e in ev[-3:]:
                say(e["message"].strip()[:300])
            errs = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, filterPattern='?"Traceback" ?"Task timed out" ?"Runtime exited"', limit=5).get("events", [])
            check(not errs, "no error, timeout or memory failure in its log: %s" % [e["message"][:160] for e in errs])
        except Exception as exc:                 # noqa: BLE001
            say("log: %s" % type(exc).__name__)
        r.kv(failed_checks=len(fails), ran=ran.isoformat(timespec="seconds") if ran else "", as_of=head["as_of"], funds=tot["funds"], stocks=len(stocks["rows"]), from_issuers=src["funds"].get("issuer"))
        if fails:
            raise SystemExit(1)
        r.ok("the ETF universe is lit: %s, %d funds, %d securities held by a fund" % (head["as_of"], tot["funds"], len(stocks["rows"])))


if __name__ == "__main__":
    main()
