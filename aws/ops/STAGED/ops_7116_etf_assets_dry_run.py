#!/usr/bin/env python3
"""ops 7116 - dry run of justhodl-etf-assets on the runner. Read-only, re-runnable: the engine's own code asks FMP for its
description of every US-listed fund and builds its ledger in memory; nothing is written and no function is invoked.

Khalid, 2026-11-30: "Lets do this first i want all etf coverage and composition and inflows and outflows covered".
After State Street and Invesco (justhodl-etf-bank 1.1.0), about 5,000 funds and $8.4tn still take their flows from ETF
Global through Massive. FMP's description of a fund carries the issuer's own net assets and NAV (ops 7115).

Checks:
  1. FMP answered for the funds at the pace set, inside the function's time, without being told "too many"
  2. the session each reading is dated on is the one whose NAV ETF Global has for that fund
  3. net assets and shares against ETF Global's on that session, by issuer
  4. no identifier is kept; a rounded figure is never a row
  5. how many dollars of the funds still on ETF Global this covers, and what is left (the issuers that round)
  6. (a measure) FMP's asset class against ETF Global's, for the day the profiles are gone
"""
from collections import Counter
from pathlib import Path
import gzip
import json
import os
import re
import resource
import sys
import time

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-etf-assets" / "source"))
NAME = "ops_7116_etf_assets_dry_run"
BUCKET = "justhodl-dashboard-live"
REGION = os.environ.get("AWS_REGION", "us-east-1")
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"), (re.compile(r"\b[0-9a-fA-F]{24,}\b"), "[hex]")]
ALLOWED = {"issuer", "asset_class", "expense_ratio", "inception", "holdings", "domicile", "name", "nav_currency", "aum", "nav", "read_by_fmp", "grain", "fine", "seen"}


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def bn(x):
    return "$%.2ftn" % (x / 1e12) if abs(x) >= 1e12 else "$%.1fbn" % (x / 1e9)


def main():
    from ops_report import report
    import lambda_function as L
    s3 = boto3.client("s3", REGION)
    fails = []
    with report(NAME) as r:
        def say(text, limit=1900):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:900])
            if not ok:
                fails.append(text)

        def get(key, default=None):
            try:
                raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            except Exception:                    # noqa: BLE001
                return default
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        r.heading("7116 - justhodl-etf-assets: every US-listed fund's net assets and description from FMP, a dry run (nothing written)")
        r.section("1. The run (in memory)")
        t0 = time.time()
        out = L.run({"dry_run": True, "keep": True}, None)
        secs = time.time() - t0
        say(json.dumps({k: v for k, v in out.items() if k not in ("ledger", "info", "note")})[:1800])
        ledger, info = out.get("ledger") or {}, out.get("info") or {}
        ok200 = (out.get("answers") or {}).get("status 200", 0)
        say("whole run %.0f s, peak memory %.0f MB; %.1f documents a second; %.1f MB read" % (secs, resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, out.get("asked", 0) / max(1.0, secs), out.get("bytes_read", 0) / 1e6))
        check(out.get("ok") and ok200 >= 0.9 * max(1, out.get("asked", 0)) and out.get("refused_too_many", 0) < 5 and secs < 640,
              "FMP answered for %d of %d funds in %.0f s; told 'too many requests' %d times" % (ok200, out.get("asked", 0), secs, out.get("refused_too_many", 0)))
        rd = out.get("readings") or {}
        say("readings: %s" % rd)
        say("the days FMP read the pages on: %s" % out.get("fmp_read_days"))
        say("the sessions the readings are dated on: %s" % out.get("newest_days"))

        r.section("2. The session a reading is dated on, against the NAV ETF Global has for that fund and day")
        keys = sorted(o["Key"] for o in s3.list_objects_v2(Bucket=BUCKET, Prefix="data/warm/polygon-bank/etf-global-fund-flows-by-date/").get("Contents", []) if o["Key"].endswith(".json.gz"))[-2:]
        eg = {}
        for k in keys:
            rows = get(k) or []
            rows = rows if isinstance(rows, list) else (rows.get("results") or rows.get("rows") or [])
            for x in rows:
                t, d = str(x.get("composite_ticker") or "").upper(), str(x.get("effective_date") or "")[:10]
                if len(d) == 10 and x.get("shares_outstanding") is not None and x.get("nav"):
                    eg.setdefault(t, {})[d] = (float(x["shares_outstanding"]), float(x["nav"]))
        say("ETF Global's files: %s; %d funds" % ([k.rsplit("/", 1)[-1] for k in keys], len(eg)))
        tbl = get("data/etf-universe/funds.json") or {}
        funds = {row[tbl["columns"].index("t")]: dict(zip(tbl["columns"], row)) for row in tbl.get("rows") or []}
        on_day = other_day = no_day = 0
        where = Counter()
        by_iss = {}
        for t, f in ledger.items():
            if not f.get("rows") or t not in eg:
                continue
            day, nav, shares, aum = f["rows"][0]
            e = eg[t]
            fits = [d for d in sorted(e)[-6:] if abs(e[d][1] - nav) <= 0.0051]
            iss = (funds.get(t) or {}).get("issuer") or (info.get(t) or {}).get("issuer") or "not named"
            row = by_iss.setdefault(iss, {"n": 0, "aum": 0.0, "day": 0, "assets_01": 0, "assets_1": 0, "shares_05": 0})
            row["n"] += 1
            row["aum"] += aum
            if day in e:
                if abs(e[day][1] - nav) <= 0.0051:
                    on_day += 1
                    row["day"] += 1
                else:
                    other_day += 1
                    where["ETF Global has that NAV on %s" % ("an earlier day" if fits and fits[-1] < day else "a later day" if fits else "no day")] += 1
                rel_a = aum / (e[day][0] * e[day][1]) - 1
                row["assets_01"] += abs(rel_a) <= 0.001
                row["assets_1"] += abs(rel_a) <= 0.01
                row["shares_05"] += abs(shares / e[day][0] - 1) <= 0.005
            else:
                no_day += 1
        compared = on_day + other_day
        say("readings whose day ETF Global also has: %d; the NAV is that day's on %d (%.1f%%); not: %s; ETF Global has no row that day for %d funds" % (
            compared, on_day, 100.0 * on_day / max(1, compared), dict(where), no_day))
        check(compared >= 2000 and on_day / max(1, compared) >= 0.9, "the session a reading is dated on carries that session's NAV at ETF Global on %.1f%% of %d funds" % (100.0 * on_day / max(1, compared), compared))

        r.section("3. Net assets and shares against ETF Global's on that session, by issuer")
        tot = {"n": 0, "assets_1": 0, "assets_01": 0, "shares_05": 0}
        for name, row in sorted(by_iss.items(), key=lambda kv: -kv[1]["aum"])[:45]:
            say("  %-30s %4d funds %9s: the day's NAV on %d; net assets within 0.1%% on %d, within 1%% on %d; shares within 0.5%% on %d" % (
                str(name)[:30], row["n"], bn(row["aum"]), row["day"], row["assets_01"], row["assets_1"], row["shares_05"]))
        for row in by_iss.values():
            for k in tot:
                tot[k] += row.get(k, 0)
        check(tot["assets_1"] >= 0.9 * compared and tot["shares_05"] >= 0.85 * compared,
              "of %d funds compared, net assets are within 1%% of ETF Global's on %d (within 0.1%% on %d) and shares within 0.5%% on %d" % (compared, tot["assets_1"], tot["assets_01"], tot["shares_05"]))

        r.section("4. What is kept")
        extra = Counter(k for d in info.values() for k in d if k not in ALLOWED)
        blob = json.dumps(info)
        check(not extra and not re.search(r'"(cusip|isin|sedol|figi|lei)"', blob, re.I), "a fund's description holds the named fields only (%s); %d funds described" % (dict(extra) or "none other", len(info)))
        coarse_rows = [t for t, d in info.items() if not d.get("fine") and (ledger.get(t) or {}).get("rows")]
        check(not coarse_rows, "no fund with a rounded figure has a row (%d found)" % len(coarse_rows))
        for t in ("SCHD", "JEPI", "VOO", "FBND", "RDVY", "DFAC", "ARKK", "IBIT"):
            d = info.get(t) or {}
            say("  %-5s %s | rows %s" % (t, {k: d.get(k) for k in ("issuer", "asset_class", "expense_ratio", "holdings", "aum", "nav", "read_by_fmp", "fine")}, (ledger.get(t) or {}).get("rows")))

        r.section("5. What this covers of the funds still on ETF Global")
        issuer_long = set()
        for name in ("ishares", "ssga", "invesco", "proshares", "direxion"):
            led = (get("data/warm/etf-bank/ledger/%s.json.gz" % name) or {}).get("funds") or {}
            issuer_long |= {t for t, f in led.items() if len(f.get("rows") or []) >= 22}
        soon = {t for t, f in funds.items() if f.get("issuer") in ("SSgA", "Invesco")}          # the histories the bank's next run reads (ops 7115)
        whole = sum(f.get("aum") or 0 for f in funds.values())
        left = {t: f for t, f in funds.items() if f.get("src") == "etfg" and t not in issuer_long and t not in soon}
        fine = {t for t in left if (ledger.get(t) or {}).get("rows")}
        coarse = {t for t in left if t in info and not info[t].get("fine") and info[t].get("aum")}
        none = set(left) - fine - coarse
        a = lambda ts: sum(left[t].get("aum") or 0 for t in ts)                                # noqa: E731
        say("every US fund: %d, %s. Still on ETF Global once State Street and Invesco are the issuers': %d funds, %s" % (len(funds), bn(whole), len(left), bn(a(left))))
        say("  FMP carries the issuer's own figure, finely: %d funds, %s (%.1f%% of those dollars)" % (len(fine), bn(a(fine)), 100.0 * a(fine) / max(1.0, a(left))))
        say("  FMP carries a rounded figure:               %d funds, %s" % (len(coarse), bn(a(coarse))))
        say("  FMP has no figure:                          %d funds, %s" % (len(none), bn(a(none))))
        ci = Counter()
        for t in coarse:
            ci[left[t].get("issuer") or "not named"] += left[t].get("aum") or 0
        say("  the rounded figures, by issuer: %s" % [(k, bn(v)) for k, v in ci.most_common(12)])
        ni = Counter()
        for t in none:
            ni[left[t].get("issuer") or "not named"] += left[t].get("aum") or 0
        say("  no figure, by issuer: %s; the largest: %s" % ([(k, bn(v)) for k, v in ni.most_common(8)], [(t, bn(left[t].get("aum") or 0)) for t in sorted(none, key=lambda t: -(left[t].get("aum") or 0))[:10]]))
        check(a(fine) >= 0.35 * a(left), "FMP's copy of the issuers' own figures covers %s of the %s still on ETF Global; %s is rounded at the issuer (%s)" % (
            bn(a(fine)), bn(a(left)), bn(a(coarse)), ", ".join(k for k, _v in ci.most_common(4))))

        r.section("6. FMP's asset class against ETF Global's (a measure)")
        prof_keys = sorted(o["Key"] for o in s3.list_objects_v2(Bucket=BUCKET, Prefix="data/warm/polygon-bank/etf-global-profiles").get("Contents", []))[-3:]
        say("ETF Global's profile files in the warehouse: %s" % [k.rsplit("/", 2)[-2:] for k in prof_keys])
        pairs = Counter()
        cls_col = "asset_class" if "asset_class" in tbl.get("columns", []) else None
        for t, d in info.items():
            f = funds.get(t)
            if f and cls_col and d.get("asset_class"):
                pairs[(str(f.get(cls_col)), str(d["asset_class"]))] += 1
        say("the universe's class (ETF Global's) -> FMP's words, the forty commonest pairs: %s" % [("%s -> %s" % k, n) for k, n in pairs.most_common(40)], 3800)
        say("FMP's words, all: %s" % dict(Counter(d.get("asset_class") for d in info.values()).most_common(40)), 2500)
        say("FMP's issuer names, the commonest: %s" % dict(Counter(d.get("issuer") for d in info.values()).most_common(40)), 2500)
        r.kv(read_only=True, failed=len(fails), asked=out.get("asked"), fine_funds=len(fine), fine_bn=round(a(fine) / 1e9), rounded_bn=round(a(coarse) / 1e9), seconds=round(secs))
        if fails:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
