"""ops 7078 - first light of justhodl-institutions. APPLY, once:

  1. the function is the repo's, its schedule is live, Lambda's own retry is 0, the deployed schedule manifest gains it
  2. the older quarters are read ON THE RUNNER with the engine's own code and kept in the warehouse
     (data/warm/institutions/periods/<quarter>.json.gz - per ticker: holders, shares, dollars; no identifier), so the
     function's first run finds them on file and every ticker opens with its quarters
  3. ONE run of the function, started by hand and watched by what it writes
  4. what it wrote, held against FMP's reading of the same filings, and read back through the site

Run again, it does not start the function a second time: it reports what is there. Never use it as a follow-up check
(ops 7079 is the read-only one).
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import hashlib
import json
import re
import statistics
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-institutions" / "source"))
NAME = "ops_7078_institutions_first_light"
FN = "justhodl-institutions"
MODULES = ("lambda_function.py", "inst_build.py")
LIVE = "justhodl-dashboard-live"
HEAD_KEY = "data/institutions.json"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
MASK = re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[A-Za-z0-9_\-\.]+", re.I)
ADDR = re.compile(r"[A-Za-z0-9._%+\-]+\x40[A-Za-z0-9.\-]+\.[A-Za-z]{2,}")
NAMES = ["AAPL", "MSFT", "NVDA", "XOM", "JPM", "TSLA", "SPY", "PLTR", "COST", "KO"]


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
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    ssm = boto3.client("ssm", region_name="us-east-1")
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

        r.heading("7078 - institutions (every 13F filer): first light, %s" % datetime.now(timezone.utc).isoformat(timespec="minutes"))
        FL.prepare(r, say, check, stop, FN, MODULES)

        ran = None
        if held(HEAD_KEY):
            r.section("The engine is already lit")
            r.ok("%s is in the bucket (written %s): the function is NOT run again by this op" % (HEAD_KEY, held(HEAD_KEY)["LastModified"].strftime("%Y-%m-%d %H:%M:%S")))
        else:
            r.section("The older quarters, read on the runner and kept")
            windows = L.list_windows()
            older = [w for w in reversed(windows[:-2]) if not w["end"].startswith("9999")][:L.HISTORY_QUARTERS]
            say("13F windows in the warehouse: %d; the newest two are the function's own; older to read: %s" % (len(windows), [w["name"] for w in older]))
            by_cusip = None
            for w in older:
                q = L.expected_quarter(w["name"])
                key = L.WARM + "periods/%s.json.gz" % q
                if held(key):
                    say("%s is on file already" % q)
                    continue
                if by_cusip is None:
                    by_cusip = L.reference()[0]
                t0 = time.time()
                try:
                    doc = L.history_quarter(w, by_cusip)
                except Exception as exc:         # noqa: BLE001
                    say("%s: not read (%s %s)" % (w["name"], type(exc).__name__, str(exc)[:120]))
                    continue
                if not doc or doc["period"] != q:
                    say("%s: gave %s, expected %s: not kept" % (w["name"], doc and doc["period"], q))
                    continue
                body = L.encode("x.gz", doc)
                s3.put_object(Bucket=LIVE, Key=key, Body=body, ContentType="application/json", ContentEncoding="gzip", CacheControl="max-age=300")
                say("%s kept: %d filers, %d tickers, $%.1ftn, %.0f KB (%.0f s)" % (q, doc["filers"], len(doc["tickers"]), sum(v[2] or 0 for v in doc["tickers"].values()) / 1e12, len(body) / 1024, time.time() - t0))
            n_q = len([o for o in s3.list_objects_v2(Bucket=LIVE, Prefix=L.WARM + "periods/").get("Contents", [])])
            check(n_q >= 8, "%d older quarters are on file for the function's first run" % n_q)

            r.section("First light: one run")
            ran, _head = FL.start_once(say, stop, FN, HEAD_KEY, 870)
            time.sleep(8)

        r.section("What it wrote")
        head = doc_of(HEAD_KEY)
        q, tot = head["quality"], head["totals"]
        say("version %s, generated %s, quarter %s against %s, run %s s" % (head.get("version"), head.get("generated_at"), head.get("period"), head.get("prior"), head.get("run_seconds")))
        say("quality: %s" % json.dumps(q))
        say("totals: %s" % json.dumps(tot))
        say("quarters: %s" % [(x["period"], x["filers"], x["complete"], x["tickers"]) for x in head["quarters"]])
        check(head.get("schema") == "institutions.v1" and q["managers"] >= 7000 and q["managers_in_both"] >= 6000 and (q["named_share_pct"] or 0) >= 98.0,
              "%s against %s: %d managers, %d in both quarters, %.2f%% of the dollars named by ticker" % (head["period"], head["prior"], q["managers"], q["managers_in_both"], q["named_share_pct"] or 0))
        check(3e13 < tot["value_usd"] < 1.2e14 and 0.6 < tot["bought_usd"] / max(tot["sold_usd"], 1) < 1.9, "held $%.2ftn; bought $%.2ftn, sold $%.2ftn; new listings $%.2ftn and delistings $%.2ftn apart" % (
            tot["value_usd"] / 1e12, tot["bought_usd"] / 1e12, tot["sold_usd"] / 1e12, tot["new_listings_value_usd"] / 1e12, tot["gone_value_usd"] / 1e12))
        check(len(head["quarters"]) >= 8, "%d quarters on file, %s to %s" % (len(head["quarters"]), head["quarters"][0]["period"], head["quarters"][-1]["period"]))
        stocks, managers = doc_of("data/institutions/stocks.json"), doc_of("data/institutions/managers.json")
        check(len(stocks["rows"]) >= 12000 and len(managers["rows"]) >= 7000 and stocks["period"] == head["period"], "the whole tables: %d tickers, %d managers (%d with a page)" % (len(stocks["rows"]), len(managers["rows"]), managers.get("paged") or 0))
        n_t = sum(1 for _ in s3.get_paginator("list_objects_v2").paginate(Bucket=LIVE, Prefix="data/institutions/t/").search("Contents[]") if _)
        n_m = sum(1 for _ in s3.get_paginator("list_objects_v2").paginate(Bucket=LIVE, Prefix="data/institutions/m/").search("Contents[]") if _)
        check(n_t >= 12000 and n_m >= 2500, "%d ticker documents and %d manager documents are in the bucket" % (n_t, n_m))

        r.section("Against FMP's reading of the same filings")
        key = None
        try:
            key = ssm.get_parameter(Name="/justhodl/fmp/api-key", WithDecryption=True)["Parameter"]["Value"]
        except Exception as exc:                 # noqa: BLE001
            say("no FMP key: %s" % type(exc).__name__)
        y, qn = int(head["period"][:4]), (int(head["period"][5:7]) + 2) // 3
        dh, ds = [], []
        for t in NAMES:
            d = doc_of("data/institutions/t/%s.json" % t)
            s = d["summary"]
            line = "%s: %d holders, %.3fbn shares, new %d, closed %d, added %d, cut %d, net $%.2fbn, %d quarters" % (t, s["holders"], s["shares"] / 1e9, s["new"], s["closed"], s["added"], s["cut"], (s["net_usd"] or 0) / 1e9, len(d["quarters"]))
            if key:
                try:
                    url = "https://financialmodelingprep.com/stable/institutional-ownership/symbol-positions-summary?symbol=%s&year=%d&quarter=%d&apikey=%s" % (t, y, qn, key)
                    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"}), timeout=30) as resp:
                        f = (json.loads(resp.read()) or [None])[0]
                except Exception:                # noqa: BLE001 - the address holds the key: never printed
                    f = None
                if f and f.get("numberOf13Fshares"):
                    dh.append(abs(s["holders"] / f["investorsHolding"] - 1))
                    ds.append(abs(s["shares"] / f["numberOf13Fshares"] - 1))
                    line += " | FMP %s holders, %.3fbn shares" % (f["investorsHolding"], f["numberOf13Fshares"] / 1e9)
                time.sleep(0.25)
            say(line)
        if ds:
            check(statistics.median(ds) < 0.02 and max(ds) < 0.05 and statistics.median(dh) < 0.10, "on %d names shares differ from FMP's by a median of %.1f%% (largest %.1f%%), holders by %.1f%%" % (
                len(ds), 100 * statistics.median(ds), 100 * max(ds), 100 * statistics.median(dh)))
        aapl = doc_of("data/institutions/t/AAPL.json")
        check(len(aapl["quarters"]) >= 8 and len(aapl["holders"]) == 25, "AAPL opens with %d quarters and its 25 largest holders: %s" % (len(aapl["quarters"]), [(h[1][:22], round(h[2] / 1e6)) for h in aapl["holders"][:4]]))
        say("AAPL quarters (holders): %s" % [(x[0], x[1]) for x in aapl["quarters"]])

        r.section("Through the site")
        for path, need in (("/data/institutions.json", b'"schema":"institutions.v1"'), ("/data/institutions/stocks.json", b'"institutions-stocks.v1"'), ("/data/institutions/managers.json", b'"institutions-managers.v1"'),
                           ("/data/institutions/t/AAPL.json", b'"ticker":"AAPL"'), ("/data/institutions/m/1067983.json", b'"institutions-manager.v1"')):
            st, raw = site(path + "?fl=%d" % int(time.time()))
            check(st == 200 and need in raw, "%s answers %d, %.0f KB, the document expected" % (path, st, len(raw) / 1024))
        st, raw = site("/data/warm/institutions/periods/%s.json.gz" % head["period"])
        say("the quarter file through the site: %d (%d bytes) - it holds tickers and counts only" % (st, len(raw)))

        r.section("The run's own account")
        try:
            ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, filterPattern="REPORT", limit=20).get("events", [])
            for e in ev[-3:]:
                say(e["message"].strip()[:300])
            errs = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, filterPattern='?"Traceback" ?"Task timed out" ?"Runtime exited"', limit=5).get("events", [])
            check(not errs, "no error, timeout or memory failure in its log: %s" % [e["message"][:160] for e in errs])
        except Exception as exc:                 # noqa: BLE001
            say("log: %s" % type(exc).__name__)
        st = doc_of(L.STATE_KEY)
        say("state: period %s, fingerprint set %s, quarters read or on file %d, documents marked %d, unfolded %s" % (st.get("period"), bool(st.get("fingerprint")), len(st.get("history") or {}), len(st.get("hashes") or {}), st.get("unfolded")))
        r.kv(failed_checks=len(fails), ran=ran.isoformat(timespec="seconds") if ran else "", period=head["period"], managers=q["managers"], tickers=n_t, quarters=len(head["quarters"]),
             head_sha=hashlib.sha256(json.dumps(head["totals"], sort_keys=True).encode()).hexdigest()[:12])
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("institutions is lit: %s, %d managers, %d tickers" % (head["period"], q["managers"], n_t))


if __name__ == "__main__":
    main()
