"""ops 7076 - dry run of justhodl-etf-bank on the runner. Read-only, re-runnable: the engine's own code asks the issuers
and builds its ledgers in memory; nothing is written and no function is invoked.

Checks:
  1. every source answered, and how many funds each gave
  2. the issuers' shares outstanding against ETF Global's (the feed that ends with Massive), fund by fund, day by day
  3. a fund's flow from the issuer's own history against ETF Global's flow for the same days
  4. the holdings kept carry no identifier
  5. how much of the US fund market, in dollars, each tier covers
"""
from collections import Counter
from pathlib import Path
import gzip
import json
import re
import resource
import statistics
import sys
import time

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-etf-bank" / "source"))
NAME = "ops_7076_etf_bank_dry_run"
BUCKET = "justhodl-dashboard-live"
MASK = re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[A-Za-z0-9_\-\.]+", re.I)
ADDR = re.compile(r"[A-Za-z0-9._%+\-]+\x40[A-Za-z0-9.\-]+\.[A-Za-z]{2,}")
FLOORS = {"ishares": 400, "ssga": 150, "invesco": 150, "proshares": 100, "direxion": 60, "fmp": 5000}


def clean(text):
    return ADDR.sub("[address]", MASK.sub(r"\1***", str(text)))


def main():
    from ops_report import report
    import lambda_function as L
    s3 = boto3.client("s3", "us-east-1")
    fails = []
    with report(NAME) as r:
        def say(text):
            r.log(clean(text)[:1900])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:900])
            if not ok:
                fails.append(text)

        def body(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw

        r.heading("1. The run (in memory)")
        t0 = time.time()
        out = L.run({"dry_run": True, "keep": True, "workbooks": 40}, None)
        secs = time.time() - t0
        say("universe: %s" % json.dumps(out.get("universe"))[:900])
        for name, rep in (out.get("sources") or {}).items():
            say("%-9s %s" % (name, json.dumps(rep)))
            check(rep["status"] == "ok" and rep["funds_read_now"] >= FLOORS.get(name, 1), "%s: %d funds read, newest day %s (%d funds on it), %d requests, %.1f MB, %.0f s%s" % (
                name, rep["funds_read_now"], rep["newest_day"], rep["funds_on_newest_day"], rep["requests"], rep["bytes_read"] / 1e6, rep["seconds"],
                "" if rep["status"] == "ok" else " - " + rep["status"]))
        say("samples: %s" % json.dumps(out.get("samples"))[:1500])
        say("holdings kept: %s; whole run %.0f s, peak memory %.0f MB" % (out.get("holdings_kept_now"), secs, resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0))
        led = out.get("ledgers") or {}

        r.heading("2. Issuers' shares against ETF Global's")
        eg = {}
        try:
            keys = sorted(o["Key"] for o in s3.list_objects_v2(Bucket=BUCKET, Prefix="data/warm/polygon-bank/etf-global-fund-flows-by-date/").get("Contents", []))
            for k in keys[-2:]:
                rows = json.loads(body(k))
                rows = rows if isinstance(rows, list) else (rows.get("results") or rows.get("rows") or [])
                for x in rows:
                    if x.get("shares_outstanding") is not None:
                        eg[(x.get("composite_ticker"), x.get("effective_date"))] = (float(x["shares_outstanding"]), float(x.get("nav") or 0), float(x.get("fund_flow") or 0))
            say("ETF Global rows on file: %d (%s)" % (len(eg), ", ".join(k.split("/")[-1] for k in keys[-2:])))
        except Exception as exc:                # noqa: BLE001
            say("ETF Global: %s %s" % (type(exc).__name__, exc))
        aum_by_tier = Counter()
        for name, ledger in led.items():
            same = near = n = 0
            worst = []
            for t, f in ledger.items():
                for row in f["rows"][:25]:
                    e = eg.get((t, row[0]))
                    if not e or not e[0]:
                        continue
                    n += 1
                    rel = row[2] / e[0] - 1
                    if abs(rel) <= 1e-4:
                        same += 1
                    if abs(rel) <= 5e-3:
                        near += 1
                    else:
                        worst.append((abs(rel), t, row[0], round(row[2]), round(e[0])))
            worst.sort(reverse=True)
            say("%-9s fund-days compared %d: equal within 0.01%% on %.1f%%, within 0.5%% on %.1f%%; furthest %s" % (name, n, 100.0 * same / max(n, 1), 100.0 * near / max(n, 1),
                [(w[1], w[2], w[3], w[4]) for w in worst[:4]]))
            if name in ("ishares", "invesco", "proshares") and n >= 100:
                check(near / n >= 0.9, "%s: the issuer's shares and ETF Global's agree within 0.5%% on %.1f%% of %d fund-days" % (name, 100.0 * near / n, n))

        r.heading("3. Flows: the issuer's own history against ETF Global's")
        for name in ("ishares", "proshares"):
            ledger = led.get(name) or {}
            diffs, big = [], []
            for t, f in ledger.items():
                rows = f["rows"]
                for i in range(min(len(rows) - 1, 20)):
                    day, nav, sh = rows[i][0], rows[i][1], rows[i][2]
                    e = eg.get((t, day))
                    e0 = eg.get((t, rows[i + 1][0]))
                    if not e or not e0 or day not in (f.get("exact") or []) or rows[i + 1][0] not in (f.get("exact") or []):
                        continue
                    own = (sh - rows[i + 1][2]) * nav
                    if abs(e[2]) >= 5e6 or abs(own) >= 5e6:
                        diffs.append(abs(own - e[2]) / max(abs(e[2]), abs(own)))
                        big.append((abs(own - e[2]), t, day, round(own / 1e6, 1), round(e[2] / 1e6, 1)))
            if diffs:
                big.sort(reverse=True)
                ok_share = sum(1 for d in diffs if d <= 0.05) / len(diffs)
                check(ok_share >= 0.75, "%s: of %d fund-days with a flow above $5 million, the two agree within 5%% on %.1f%% (median gap %.2f%%); furthest %s" % (
                    name, len(diffs), 100 * ok_share, 100 * statistics.median(diffs), [(b[1], b[2], b[3], b[4]) for b in big[:4]]))
            else:
                say("%s: no fund-days to compare (exact days %d)" % (name, sum(len(f.get("exact") or []) for f in ledger.values())))
        for t in ("IVV", "TQQQ", "QQQ", "SPY", "SOXL"):
            line = []
            for name, ledger in led.items():
                f = ledger.get(t)
                if f and f["rows"]:
                    line.append("%s %s nav %s shares %s (%d days, %d exact)" % (name, f["rows"][0][0], f["rows"][0][1], "{:,.0f}".format(f["rows"][0][2]), len(f["rows"]), len(f.get("exact") or [])))
            e = max(((k[1], v) for k, v in eg.items() if k[0] == t), default=None)
            say("%s: %s | ETF Global %s" % (t, "; ".join(line), ("%s shares %s" % (e[0], "{:,.0f}".format(e[1][0]))) if e else None))

        r.heading("4. Holdings kept")
        hold = out.get("holdings") or {}
        by_src = Counter(d["source"] for d in hold.values())
        say("%d funds' holdings in memory: %s" % (len(hold), dict(by_src)))
        blob = json.dumps(hold)
        fields = Counter(k for d in hold.values() for row in d["rows"][:3] for k in row)
        check(hold and not re.search(r'"(cusip|isin|sedol|figi)"', blob, re.I), "no holdings row carries an identifier column; fields kept: %s" % dict(fields))
        for t in ("IVV", "QQQ", "SOXL", "TLT"):
            d = hold.get(t)
            if d:
                say("%s (%s) as of %s, shares %s, %d rows; first %s" % (t, d["source"], d["as_of"], d["shares"], d["n"], json.dumps(d["rows"][:2])[:500]))

        r.heading("5. What each tier covers")
        try:
            import fmp_bank
            cap = {str(p.get("symbol")).upper(): float(p.get("marketCap") or 0) for p in fmp_bank.snapshot("profile") or [] if p.get("isEtf") in (True, "true", "True")}
            total = sum(cap.get(t, 0) for t in (led.get("fmp") or {}))
            exact = set()
            for name in ("ishares", "ssga", "invesco", "proshares", "direxion"):
                got = set(t for t, f in (led.get(name) or {}).items() if f["rows"])
                aum_by_tier[name] = sum(cap.get(t, 0) for t in got)
                exact |= got
            say("US-listed funds by FMP's market value: $%.2ftn in %d funds" % (total / 1e12, len(led.get("fmp") or {})))
            say("issuers' own daily figures: %s" % {k: "$%.2ftn" % (v / 1e12) for k, v in aum_by_tier.items()})
            cov = sum(cap.get(t, 0) for t in exact)
            check(total > 0 and cov / total > 0.35, "issuers' own figures cover $%.2ftn of $%.2ftn (%.1f%%) in %d funds; FMP's lagging shares cover the rest" % (cov / 1e12, total / 1e12, 100 * cov / max(total, 1), len(exact)))
        except Exception as exc:                # noqa: BLE001
            say("coverage: %s %s" % (type(exc).__name__, exc))
        r.kv(failed_checks=len(fails), seconds=round(secs), funds={k: v["funds_read_now"] for k, v in (out.get("sources") or {}).items()})
        if fails:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
