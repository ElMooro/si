"""ops 7079 - first light of justhodl-etf-bank. APPLY, once:

  1. the function is the repo's, its schedule is live, Lambda's own retry is 0, the deployed schedule manifest gains it
  2. ONE run of the function, started by hand and watched by the manifest it writes last
  3. what it wrote: a ledger an issuer (date, NAV, shares outstanding, net assets by fund), the holdings kept, and the
     same fund-days held against ETF Global's file in the warehouse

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

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-etf-bank" / "source"))
NAME = "ops_7079_etf_bank_first_light"
FN = "justhodl-etf-bank"
MODULES = ("lambda_function.py", "eb_parse.py")
LIVE = "justhodl-dashboard-live"
SOURCES = ("ishares", "ssga", "invesco", "proshares", "direxion", "fmp")
ETFG = "data/warm/polygon-bank/etf-global-fund-flows-by-date/"
MASK = re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[A-Za-z0-9_\-\.]+", re.I)
ADDR = re.compile(r"[A-Za-z0-9._%+\-]+\x40[A-Za-z0-9.\-]+\.[A-Za-z]{2,}")
IDENT = ("cusip", "isin", "sedol", "figi")
SPOT = ("IVV", "QQQ", "SPY", "TQQQ", "SOXL", "IWM", "XLK", "RSP")


def clean(text):
    return ADDR.sub("[address]", MASK.sub(r"\1***", str(text)))


def main():
    import boto3
    from ops_report import report
    import first_light as FL
    import lambda_function as L
    import eb_parse as E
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

        r.heading("7079 - the ETF bank (issuers' own fund data): first light, %s" % datetime.now(timezone.utc).isoformat(timespec="minutes"))
        FL.prepare(r, say, check, stop, FN, MODULES)

        ran = None
        if held(L.MANIFEST):
            r.section("The bank is already lit")
            r.ok("%s is in the bucket (written %s): the function is NOT run again by this op" % (L.MANIFEST, held(L.MANIFEST)["LastModified"].strftime("%Y-%m-%d %H:%M:%S")))
        else:
            r.section("First light: one run")
            ran, _head = FL.start_once(say, stop, FN, L.MANIFEST, 880)
            time.sleep(6)

        r.section("What it wrote")
        man = doc_of(L.MANIFEST)
        say("version %s, generated %s, run %s s, dry %s; universe %s funds as of %s" % (man.get("version"), man.get("generated_at"), man.get("run_seconds"), man.get("dry_run"),
                                                                                    man["universe"]["us_listed_funds"], man["universe"]["as_of"]))
        check(man.get("dry_run") is False, "the manifest is a real run's, not a dry run's")
        ledgers, exact_funds, cover = {}, 0, 0.0
        for src in SOURCES:
            rep = man["sources"].get(src) or {}
            say("%-9s %s" % (src, json.dumps(rep)))
            if not held(L.LEDGER % src):
                check(False, "%s: no ledger in the bucket (%s)" % (src, rep.get("status")))
                continue
            led = doc_of(L.LEDGER % src)
            ledgers[src] = led
            funds = led["funds"]
            days = sorted({f["rows"][0][0] for f in funds.values() if f["rows"]}, reverse=True)
            deep = sum(1 for f in funds.values() if len(f["rows"]) >= 60)
            check(led["columns"] == ["date", "nav", "shares", "net_assets"] and len(funds) >= {"ishares": 400, "ssga": 150, "invesco": 200, "proshares": 150, "direxion": 100, "fmp": 5000}[src] and days,
                  "%s: %d funds, newest day %s, %d funds with 60 days or more, %.0f KB" % (src, len(funds), days[0] if days else None, deep, held(L.LEDGER % src)["ContentLength"] / 1024))
            if src != "fmp":
                exact_funds += len(funds)
                cover += sum((f["rows"][0][3] or 0) for f in funds.values() if f["rows"])
        check(cover > 6e12 and exact_funds >= 1200, "issuers' own figures: $%.2ftn in %d funds" % (cover / 1e12, exact_funds))

        r.section("Against ETF Global's file in the warehouse")
        files = sorted(o["Key"] for o in s3.list_objects_v2(Bucket=LIVE, Prefix=ETFG).get("Contents", []))[-2:]
        etfg = {}
        for k in files:
            rows = doc_of(k)
            rows = rows if isinstance(rows, list) else (rows.get("results") or rows.get("rows") or [])
            for row in rows:
                t, d, sh = row.get("composite_ticker"), row.get("effective_date"), row.get("shares_outstanding")
                if t and d and sh:
                    etfg[(t, str(d)[:10])] = float(sh)
        say("ETF Global rows on file: %d (%s)" % (len(etfg), [k.rsplit("/", 1)[-1] for k in files]))
        for t in SPOT:
            line = []
            for src in SOURCES:
                f = (ledgers.get(src) or {"funds": {}})["funds"].get(t)
                if f and f["rows"]:
                    d, nav, sh, na = f["rows"][0]
                    line.append("%s %s shares %s nav %s (%d days)" % (src, d, format(int(sh or 0), ","), nav, len(f["rows"])))
            newest = max((d for (tt, d) in etfg if tt == t), default=None)
            say("%s: %s | ETF Global %s shares %s" % (t, "; ".join(line) or "not in a ledger", newest, format(int(etfg.get((t, newest), 0)), ",")))
        for src in ("ishares", "invesco", "proshares", "direxion", "ssga"):
            n = near = 0
            for t, f in (ledgers.get(src) or {"funds": {}})["funds"].items():
                for d, _nav, sh, _na in f["rows"][:6]:
                    cands = [etfg.get((t, d))]
                    for k in (-1, 1, -3, 3):
                        try:
                            dd = (datetime.strptime(d, "%Y-%m-%d").toordinal() + k)
                            cands.append(etfg.get((t, datetime.fromordinal(dd).strftime("%Y-%m-%d"))))
                        except ValueError:
                            pass
                    cands = [c for c in cands if c]
                    if not cands or not sh:
                        continue
                    n += 1
                    near += any(abs(sh / c - 1) < 0.005 or abs(round(max(sh, c) / min(sh, c)) - max(sh, c) / min(sh, c)) < 0.02 and max(sh, c) / min(sh, c) > 1.5 for c in cands)
            if n:
                (check if src != "ssga" else (lambda ok, text: say(text)))(near / n > 0.9, "%s: shares agree with ETF Global's within 0.5%% (or a split apart) on %.1f%% of %d fund-days" % (src, 100.0 * near / n, n))

        r.section("Holdings kept")
        keys = [o["Key"] for page in s3.get_paginator("list_objects_v2").paginate(Bucket=LIVE, Prefix=L.ROOT + "holdings/") for o in page.get("Contents", [])]
        by = {}
        bad = 0
        for k in keys[:400]:
            h = doc_of(k)
            by[h.get("source")] = by.get(h.get("source"), 0) + 1
            for row in h.get("rows") or []:
                if any(i in str(c).lower() for c in row for i in IDENT) or E.id_shaped(row.get("t")) or any(E.id_shaped(w) for w in str(row.get("n") or "").split()):
                    bad += 1
            bad += sum(1 for k2 in ((h.get("prev") or {}).get("q") or {}) if any(E.id_shaped(w) for w in str(k2).split()))
        say("%d funds' holdings in the bucket: %s" % (len(keys), by))
        check(len(keys) >= 100 and not bad, "holdings are kept for %d funds; no row carries an identifier column, and none stands in a ticker's place or in a name (%d found)" % (len(keys), bad))
        for t in ("IVV", "SOXL"):
            if held(L.HOLDINGS % t):
                h = doc_of(L.HOLDINGS % t)
                say("%s (%s) as of %s, shares %s, %d rows; first %s" % (t, h.get("source"), h.get("as_of"), h.get("shares"), len(h.get("rows") or []), json.dumps((h.get("rows") or [])[:2])[:400]))

        r.section("The run's own account")
        try:
            ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, filterPattern="REPORT", limit=20).get("events", [])
            for e in ev[-3:]:
                say(e["message"].strip()[:300])
            errs = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, filterPattern='?"Traceback" ?"Task timed out" ?"Runtime exited"', limit=5).get("events", [])
            check(not errs, "no error, timeout or memory failure in its log: %s" % [e["message"][:160] for e in errs])
        except Exception as exc:                 # noqa: BLE001
            say("log: %s" % type(exc).__name__)
        r.kv(failed_checks=len(fails), ran=ran.isoformat(timespec="seconds") if ran else "", funds_exact=exact_funds, covered_tn=round(cover / 1e12, 2), holdings=len(keys))
        if fails:
            raise SystemExit(1)
        r.ok("the ETF bank is lit: %d funds from their issuers ($%.2ftn), %d funds' holdings" % (exact_funds, cover / 1e12, len(keys)))


if __name__ == "__main__":
    main()
