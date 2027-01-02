#!/usr/bin/env python3
"""ops 7037 - READ-ONLY audit before the Dollar desk's world map (Khalid, 2026-11-29 08:39 ET).

"add the same [world map] to track how is every country worldwide doing against the dollar and gold which one is
pumping, which are dumping, which are holding steady, same for gold. this is should be under my dollar dxy icon and
engine"

Reads only. Nothing is written, invoked or changed. It answers:
  1. which currency pairs against the dollar the price bank holds, how fresh and how deep each is;
  2. which gold and metal series it holds;
  3. what a row of those documents looks like and on which weekdays they print;
  4. which documents and engines about the dollar, currencies and gold already exist, and whether they are alive;
  5. which other currency banks the warehouse has.
"""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7037_dollar_map_audit"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
FMP_PX = "data/warm/fmp/historical-price-eod-full/"
ENGINES = ("dollar-strength-agent justhodl-dollar-radar justhodl-dxy-predict justhodl-dxy-equity-divergence justhodl-fx-decomposition "
           "justhodl-fx-intelligence justhodl-polygon-fx-regime justhodl-gold-equity-rotation justhodl-metals-miners").split()
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name=REGION)
    lam = boto3.client("lambda", region_name=REGION)
    logs = boto3.client("logs", region_name=REGION)
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        def say(text):
            r.log(clean(text)[:1900])

        def listing(prefix, delimiter=None, limit=200000):
            out, folders = [], []
            kw = {"Bucket": LIVE, "Prefix": prefix}
            if delimiter:
                kw["Delimiter"] = delimiter
            for page in s3.get_paginator("list_objects_v2").paginate(**kw):
                out += [(o["Key"], o["Size"], o["LastModified"]) for o in page.get("Contents") or []]
                folders += [p["Prefix"] for p in page.get("CommonPrefixes") or []]
                if len(out) >= limit:
                    break
            return out, folders

        def doc(key):
            body = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
            if key.endswith(".gz") or body[:2] == b"\x1f\x8b":
                body = gzip.decompress(body)
            return json.loads(body)

        def rows_of(d):
            return d if isinstance(d, list) else (d or {}).get("rows") or (d or {}).get("historical") or (d or {}).get("data") or []

        r.heading("7037 - the Dollar desk's world map: what the warehouse holds, %s" % now.isoformat(timespec="minutes"))

        # ------------------------------------------------------------------ 1
        r.section("1. Currency pairs in the price bank")
        objs, _ = listing(FMP_PX)
        names = {k[len(FMP_PX):-len(".json.gz")]: (size, mod) for k, size, mod in objs if k.endswith(".json.gz")}
        six = sorted(n for n in names if re.fullmatch(r"[A-Z]{6}", n))
        usd = [n for n in six if n.startswith("USD") or n.endswith("USD")]
        say("the price bank holds %d series; %d are six capital letters; %d of those have USD on one side" % (len(names), len(six), len(usd)))
        say("six-letter series without USD (first 60 of %d): %s" % (len(six) - len(usd), " ".join([n for n in six if n not in usd][:60])))

        def read_pair(n):
            try:
                rows = [x for x in rows_of(doc(FMP_PX + n + ".json.gz")) if isinstance(x, dict) and x.get("date") and isinstance(x.get("close"), (int, float))]
                rows.sort(key=lambda x: x["date"])
                if not rows:
                    return n, None
                last30 = [datetime.fromisoformat(x["date"][:10]).weekday() for x in rows[-60:]]
                return n, {"n": len(rows), "first": rows[0]["date"][:10], "last": rows[-1]["date"][:10], "close": rows[-1]["close"], "keys": sorted(rows[-1].keys()),
                           "weekdays": dict(Counter(last30)), "prev": rows[-2]["close"] if len(rows) > 1 else None,
                           "zero_days": sum(1 for a, b in zip(rows[-260:], rows[-259:]) if a["close"] == b["close"])}
            except Exception as exc:
                return n, {"error": "%s: %s" % (type(exc).__name__, str(exc)[:80])}

        with ThreadPoolExecutor(max_workers=16) as pool:
            pairs = dict(pool.map(read_pair, usd))
        good = {n: p for n, p in pairs.items() if p and "error" not in p}
        newest = max(p["last"] for p in good.values())
        say("newest close in any pair: %s; read %d pairs, %d empty or unreadable: %s" % (newest, len(good), len(pairs) - len(good), [n for n in pairs if n not in good][:20]))
        fresh_cut = (datetime.fromisoformat(newest) - timedelta(days=5)).date().isoformat()
        ccys = {}
        for n, p in good.items():
            c = n[3:] if n.startswith("USD") else n[:3]
            ccys.setdefault(c, {})["USD" + c if n.startswith("USD") else c + "USD"] = p
        fresh = sorted(c for c, d in ccys.items() if any(p["last"] >= fresh_cut for p in d.values()))
        stale = sorted((c, max(p["last"] for p in d.values())) for c, d in ccys.items() if not any(p["last"] >= fresh_cut for p in d.values()))
        say("currencies with a pair against the dollar: %d; fresh (a close on or after %s): %d; stale: %d" % (len(ccys), fresh_cut, len(fresh), len(stale)))
        say("FRESH: %s" % " ".join(fresh))
        say("STALE (currency, last close): %s" % " ".join("%s:%s" % x for x in stale))
        both = sorted(c for c, d in ccys.items() if len(d) == 2)
        say("currencies held in both directions: %d - %s" % (len(both), " ".join(both)))
        depth = sorted(((min(p["first"] for p in d.values()), c) for c, d in ccys.items() if c in fresh))
        say("history starts (fresh currencies): before 2010: %d, 2010-2019: %d, 2020 or later: %d; the latest starters: %s" % (
            sum(1 for f, _ in depth if f < "2010"), sum(1 for f, _ in depth if "2010" <= f < "2020"), sum(1 for f, _ in depth if f >= "2020"), " ".join("%s:%s" % (c, f) for f, c in depth[-12:])))
        short = sorted((p["n"], n) for n, p in good.items() if (n[3:] if n.startswith("USD") else n[:3]) in fresh and p["n"] < 400)
        say("fresh pairs with under 400 closes: %s" % short[:30])
        flat = sorted(((p["zero_days"], n) for n, p in good.items() if (n[3:] if n.startswith("USD") else n[:3]) in fresh and p["zero_days"] >= 60), reverse=True)
        say("fresh pairs whose close did not change on 60 or more of the last 260 rows (pegs or dead quotes): %s" % [(n, z) for z, n in flat[:60]])
        total = sum(names[n][0] for n in usd)
        say("the %d pairs weigh %.1f MB compressed; the largest: %s" % (len(usd), total / 1e6, sorted(((names[n][0], n) for n in usd), reverse=True)[:5]))
        mods = Counter(names[n][1].strftime("%m-%d %H:%M") for n in usd)
        say("when the pairs were last written (UTC, top 8): %s" % mods.most_common(8))

        # ------------------------------------------------------------------ 2
        r.section("2. Gold and the other metals")
        metal_names = sorted(n for n in names if n.startswith(("XAU", "XAG", "XPT", "XPD")) or n in ("GCUSD", "SIUSD", "PLUSD", "PAUSD", "HGUSD", "MGCUSD"))
        say("series named like a metal: %s" % " ".join(metal_names))
        with ThreadPoolExecutor(max_workers=8) as pool:
            metals = dict(pool.map(read_pair, metal_names[:40]))
        for n, p in metals.items():
            say("  %s: %s" % (n, None if not p else {k: p[k] for k in ("n", "first", "last", "close", "prev", "weekdays", "error") if k in p}))

        # ------------------------------------------------------------------ 3
        r.section("3. What a row looks like, and the weekdays the series print")
        for n in ("EURUSD", "USDJPY", "USDTRY", "USDARS", "USDNGN", "USDAED", "XAUUSD", "GCUSD"):
            p = pairs.get(n) or metals.get(n)
            if p and "error" not in p:
                say("%s: %d closes %s to %s, last %s (before it %s); row keys %s; weekdays of the last 60 rows (0 = Monday) %s" % (
                    n, p["n"], p["first"], p["last"], p["close"], p["prev"], p["keys"], p["weekdays"]))
            else:
                say("%s: %s" % (n, p))
        for n in ("EURUSD", "XAUUSD"):
            try:
                rows = sorted([x for x in rows_of(doc(FMP_PX + n + ".json.gz")) if isinstance(x, dict) and x.get("date")], key=lambda x: x["date"])
                say("%s, its last six rows: %s" % (n, [(x["date"], x.get("close")) for x in rows[-6:]]))
            except Exception as exc:
                say("%s rows: %s" % (n, exc))

        # ------------------------------------------------------------------ 4
        r.section("4. Documents and engines about the dollar, currencies and gold that already exist")
        for prefix in ("data/fx", "data/dollar", "data/dxy", "data/gold", "data/currenc", "data/forex", "data/metals", "data/polygon-fx"):
            got, _ = listing(prefix, limit=400)
            for key, size, mod in got[:40]:
                line = "%s | %d bytes | written %s" % (key, size, mod.strftime("%Y-%m-%d %H:%M"))
                if size <= 3_000_000 and key.endswith((".json", ".json.gz")):
                    try:
                        d = doc(key)
                        if isinstance(d, dict):
                            line += " | keys %s" % list(d.keys())[:28]
                            for stamp in ("generated_at", "as_of", "updated_at", "timestamp", "version", "schema"):
                                if stamp in d and isinstance(d[stamp], (str, int, float)):
                                    line += " | %s=%s" % (stamp, d[stamp])
                    except Exception as exc:
                        line += " | unreadable: %s" % type(exc).__name__
                say(line)
            if len(got) > 40:
                say("  ... %d more under %s" % (len(got) - 40, prefix))
        for fn in ENGINES:
            try:
                cfg = lam.get_function_configuration(FunctionName=fn)
                last = None
                try:
                    streams = logs.describe_log_streams(logGroupName="/aws/lambda/" + fn, orderBy="LastEventTime", descending=True, limit=1).get("logStreams") or []
                    if streams and streams[0].get("lastEventTimestamp"):
                        last = datetime.fromtimestamp(streams[0]["lastEventTimestamp"] / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M")
                except Exception as exc:
                    last = "no log (%s)" % type(exc).__name__
                say("%s: code changed %s, %s MB, %s s, last log line %s | %s" % (fn, str(cfg.get("LastModified"))[:16], cfg.get("MemorySize"), cfg.get("Timeout"), last, (cfg.get("Description") or "")[:120]))
            except Exception as exc:
                say("%s: not a function (%s)" % (fn, type(exc).__name__))

        # ------------------------------------------------------------------ 5
        r.section("5. Other currency banks in the warehouse")
        _, folders = listing("data/warm/", delimiter="/")
        say("folders under data/warm/ (%d): %s" % (len(folders), " ".join(f[len("data/warm/"):-1] for f in folders)))
        for f in folders:
            short_name = f[len("data/warm/"):-1]
            if re.search(r"fx|forex|exr|currenc|h10|gold|metal|lbma", short_name, re.I):
                got, sub = listing(f, delimiter="/", limit=50)
                say("%s: %d objects at the top, folders %s, first objects %s" % (short_name, len(got), [s[len(f):] for s in sub][:20], [(k[len(f):], size) for k, size, _ in got[:6]]))
        for f in ("data/warm/polygon-full/", "data/warm/polygon-bank/", "data/warm/fmp/", "data/warm/fmp-bank/"):
            _, sub = listing(f, delimiter="/")
            hits = [s[len(f):-1] for s in sub if re.search(r"fx|forex|currenc|gold|metal|commod|quote", s, re.I)]
            say("%s folders named for currencies, metals or commodities: %s (of %d folders)" % (f[len("data/warm/"):], hits, len(sub)))
        r.ok("read only: nothing was written, invoked or changed")


if __name__ == "__main__":
    main()
