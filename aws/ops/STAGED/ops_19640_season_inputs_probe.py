"""ops 19640 - read-only look at what a Season engine can stand on (Khalid, 2026-12-30 17:17 UTC: "another engine and page called season
which tracks stocks and etfs seasonality and how much they pump or dump during that season").

How many stocks and funds the strength desk's whole-market table lists by size and trading, how far back FMP's dividend-adjusted closes go
and how fast they come, whether its monthly moves equal the private bank's, and what the day files hold.  Counts only; writes nothing."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import gzip
import json
import statistics as st
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
import boto3  # noqa: E402
from botocore.config import Config  # noqa: E402
from ops_report import report  # noqa: E402
from managed_secret import managed_secret  # noqa: E402

B = "justhodl-dashboard-live"
s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=40))
KEY = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))


def get(key):
    b = s3.get_object(Bucket=B, Key=key)["Body"].read()
    return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)


def fmp(path, **q):
    q["apikey"] = KEY
    t = time.time()
    try:
        with urllib.request.urlopen(urllib.request.Request("https://financialmodelingprep.com/stable/%s?%s" % (path, urllib.parse.urlencode(q)), headers={"User-Agent": "JustHodl/1.0"}), timeout=60) as r:
            raw = r.read()
        return json.loads(raw), time.time() - t, len(raw)
    except Exception as e:  # noqa: BLE001
        return "%s %s" % (type(e).__name__, getattr(e, "code", "")), time.time() - t, 0


def whole(sym):
    rows, secs, size, caps = {}, 0, 0, []
    for a, b in (("1970-01-01", "1989-12-31"), ("1990-01-01", "2007-12-31"), ("2008-01-01", None)):
        d, t, n = fmp("historical-price-eod/dividend-adjusted", symbol=sym, **({"from": a, "to": b} if b else {"from": a}))
        secs += t
        size += n
        d = d if isinstance(d, list) else []
        caps.append(len(d))
        for x in d:
            if x.get("adjClose"):
                rows[x["date"][:10]] = float(x["adjClose"])
    return sym, sorted(rows.items()), secs, size, caps


def months(rows):
    m = {}
    for d, v in rows:
        m[d[:7]] = v
    k = sorted(m)
    return {b: m[b] / m[a] - 1 for a, b in zip(k, k[1:])}


with report("ops_19640_season_inputs_probe") as r:
    w = get("data/strength-wide.json")
    W = [dict(zip(w["cols"], x)) for x in w["rows"]]
    r.kv(strength_as_of=w["as_of"], rows=len(W), kinds=dict(Counter(x["kind"] for x in W)))
    S = [x for x in W if x["kind"] == "stock"] or [x for x in W if str(x["kind"]).lower().startswith("s")]
    E = [x for x in W if x not in S]
    for lo in (3e8, 1e9, 2e9, 1e10):
        r.log("stocks with market value over %.1fB: %d" % (lo / 1e9, sum((x["mcap"] or 0) >= lo for x in S)))
    for lo in (1e6, 5e6, 2e7):
        r.log("funds trading over $%dM a day: %d, geared %d" % (lo / 1e6, sum((x["adv"] or 0) >= lo for x in E), sum((x["adv"] or 0) >= lo and x["cls"] == "leveraged" for x in E)))
    r.log("fund classes " + json.dumps(Counter(x["cls"] for x in E if (x["adv"] or 0) >= 5e6).most_common(30)))
    r.log("members %d; sample keys %s" % (sum(1 for x in S if x["sp"]), {k: type(v).__name__ for k, v in S[0].items()}))
    for sym in ("SPY", "AAPL", "KO", "XLE", "GE", "TLT", "GLD", "UNG", "BRK.B", "BRK-B", "NVDA"):
        s, rows, secs, size, caps = whole(sym)
        r.log("%s: %d days %s to %s, rows a window %s, %.1f s, %d KB" % (s, len(rows), rows[0][0] if rows else None, rows[-1][0] if rows else None, caps, secs, size // 1024))
    for sym in ("^SP500TR", "^GSPC"):
        for a, b in (("1928-01-01", "1949-12-31"), ("1950-01-01", "1969-12-31"), ("1985-01-01", "1999-12-31"), ("2025-01-01", None)):
            d, t, n = fmp("historical-price-eod/light", symbol=sym, **({"from": a, "to": b} if b else {"from": a}))
            r.log("%s %s: %s" % (sym, a, (len(d), d[-1]["date"], d[0]["date"]) if isinstance(d, list) and d else d))
    big = [x["t"] for x in sorted(S, key=lambda x: -(x["mcap"] or 0))[:200:4]] + [x["t"] for x in sorted(E, key=lambda x: -(x["adv"] or 0))[:200:8]]
    t0 = time.time()
    with ThreadPoolExecutor(24) as ex:
        got = list(ex.map(whole, [t.replace(".", "-") for t in big]))
    r.log("%d names, three windows each, 24 at once: %.1f s, %.1f MB, empty %d" % (len(big), time.time() - t0, sum(g[3] for g in got) / 1e6, sum(not g[1] for g in got)))
    r.log("empty: %s" % [g[0] for g in got if not g[1]])
    sep, sfp = get("sharadar-bank/m/sep.json.gz"), get("sharadar-bank/m/sfp.json.gz")
    r.log("private months: %s / %s keys, stocks %d funds %d" % (list(sep)[:6], list(sfp)[:6], len(sep["t"]), len(sfp["t"])))
    same = off = 0
    worst = []
    for s, rows, *_ in got:
        k = s.replace("-", ".")
        p = sep["t"].get(k) or sep["t"].get(s) or sfp["t"].get(k) or sfp["t"].get(s)
        if not p or not rows:
            continue
        ks = sorted(p)
        mine, a = {b: p[b][1] / p[c][1] - 1 for c, b in zip(ks, ks[1:]) if p[c][1] and p[b][1]}, months(rows)
        for m in set(mine) & set(a):
            if m == ks[-1] or m == rows[-1][0][:7]:
                continue
            if abs(mine[m] - a[m]) < 0.003:
                same += 1
            else:
                off += 1
                worst.append((round(abs(mine[m] - a[m]), 3), m))
    r.log("monthly moves equal within 0.3 points: %d, apart %d; largest gaps (no names) %s; by year %s" % (same, off, sorted(worst, reverse=True)[:12], Counter(x[1][:4] for x in worst).most_common(12)))
    ks = Counter(m for p in sep["t"].values() for m in p)
    r.log("private bank first months %s, last %s" % (sorted(ks.items())[:3], sorted(ks.items())[-2:]))
    for kind in ("pm",):
        n = sum(len(p.get("Contents", [])) for p in s3.get_paginator("list_objects_v2").paginate(Bucket=B, Prefix="asset-picker-bank/%s/" % kind))
        r.log("asset picker's closes: %d names" % n)
    ls = s3.list_objects_v2(Bucket=B, Prefix="data/warm/fmp/eod-bulk/2026/2026-1", MaxKeys=1000).get("Contents", [])
    r.log("day files: %d, %s to %s" % (len(ls), ls[0]["Key"][-17:], ls[-1]["Key"][-17:]))
    head = gzip.decompress(s3.get_object(Bucket=B, Key=ls[-1]["Key"])["Body"].read()).decode("utf-8", "replace").split("\n")
    r.log("day file columns %s, rows %d" % (head[0], len(head)))
    h = s3.head_object(Bucket=B, Key="data/seasonality.json")
    d = get("data/seasonality.json")
    r.log("old seasonality.json %s, %d bytes, keys %s" % (h["LastModified"], h["ContentLength"], list(d)[:12]))
    r.log("daily pack of the styles bank: %s" % [(x["Key"][-9:], x["Size"] // 1048576) for x in s3.list_objects_v2(Bucket=B, Prefix="investor-styles-bank/v1/").get("Contents", [])][:40])
