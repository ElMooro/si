"""ops 19504 - read-only: which money flows exist for the stocks and funds of Hottest themes (Khalid, 2026-12-30 16:57 UTC: "also add inflows and
outflows to that stock etfs"). Counts how many theme funds and stocks have a 1-day, 1-week, 1-month, 1-quarter and 1-year reading. Writes nothing."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import gzip
import json
import sys

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared", "aws/lambdas/justhodl-theme-heat/source"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402
from th_catalog import THEMES  # noqa: E402

B = "justhodl-dashboard-live"
s3 = boto3.client("s3", config=Config(max_pool_connections=40))


def get(key):
    try:
        raw = s3.get_object(Bucket=B, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


with report("ops_19504_theme_flows_probe") as r:
    funds = sorted({e for t in THEMES for e in t["etfs"]})
    with ThreadPoolExecutor(32) as pool:
        docs = dict(zip(funds, pool.map(lambda f: get("data/etf-universe/f/%s.json" % f), funds)))
    W = ("w1", "w5", "w20", "w60", "w126", "w252")
    r.log("theme funds %d, with a document %d" % (len(funds), sum(1 for d in docs.values() if d)))
    r.log("readings: " + ", ".join("%s %d" % (w, sum(1 for d in docs.values() if d and d.get(w) is not None)) for w in W))
    r.log("source: %s; as_of: %s; days: %s" % (dict(Counter((d or {}).get("src") for d in docs.values())), Counter((d or {}).get("as_of") for d in docs.values()).most_common(8),
                                             sorted((d or {}).get("days") or 0 for d in docs.values())[::12]))
    ser = {f: [x for x in (d or {}).get("series") or [] if x[1] is not None] for f, d in docs.items()}
    r.log("daily rows kept per fund: %s; first day: %s" % (sorted(len(v) for v in ser.values())[::12], Counter(v[0][0][:7] for v in ser.values() if v).most_common(8)))
    r.log("no 1-year sum: %s" % [(f, (d or {}).get("src"), len(ser[f])) for f, d in docs.items() if not d or d.get("w252") is None][:40])
    for f in ("SPY", "SMH", "XBI", "IBIT", "GLD", "XRT"):
        d = docs.get(f) or get("data/etf-universe/f/%s.json" % f) or {}
        r.log("%s: %s last rows %s" % (f, {k: d.get(k) for k in ("as_of", "src", "aum") + W}, (d.get("series") or [])[-3:]))
    allf = get("data/etf-universe/funds.json")
    F = [dict(zip(allf["columns"], x)) for x in allf["rows"]]
    tot = sum(f["aum"] or 0 for f in F if f["current"])
    r.log("whole universe: %d funds; share of assets with a reading %s" % (len(F), {w: round(100 * sum(f["aum"] or 0 for f in F if f["current"] and f.get(w) is not None) / tot) for w in ("w1", "w5", "w20", "w60")}))
    big = [f["t"] for f in sorted(F, key=lambda f: -(f["aum"] or 0)) if f["current"]][:600]
    with ThreadPoolExecutor(32) as pool:
        BD = dict(zip(big, pool.map(lambda t: get("data/etf-universe/f/%s.json" % t), big)))
    ta = sum((d or {}).get("aum") or 0 for d in BD.values())
    r.log("the 600 largest: share of assets with a reading %s; sources by assets %s" % ({w: round(100 * sum(d["aum"] or 0 for d in BD.values() if d and d.get(w) is not None) / ta) for w in W},
                                                                                      {k: round(100 * sum(d["aum"] or 0 for d in BD.values() if d and d.get("src") == k) / ta) for k in ("issuer", "copy", "etfg", "fmp")}))
    st = get("data/theme-heat/stocks.json")["stocks"]
    names = [x["t"] for x in st]
    with ThreadPoolExecutor(32) as pool:
        S = dict(zip(names, pool.map(lambda t: get("data/etf-universe/s/%s.json" % t), names)))
    r.log("stocks %d with a document %d; non-zero by window %s" % (len(names), sum(1 for d in S.values() if d), [sum(1 for d in S.values() if d and d["flows_usd"][i]) for i in range(6)]))
    for t in ("NVDA", "ULTA", "MOD", "CCJ", "MSTR"):
        r.log("%s %s" % (t, {k: (S.get(t) or {}).get(k) for k in ("n_funds", "pct_of_shares_out", "flows_usd", "generated_at")}))
    rf = get("data/retail-flow.json")
    r.log("retail: as_of %s cols %s tiles %d; first %s" % (rf.get("as_of"), rf.get("row_cols"), len(rf["tiles"]), rf["tiles"][:2]))
    r.log("retail states: %s" % json.dumps(rf.get("state_counts"))[:500])
    r.log("retail keys: %s" % list(rf))
    e = get("data/warm/polygon-full/eod/NVDA.json.gz")
    r.log("bank row: %s keys %s" % (e["rows"][-1], list(e)))
    r.ok("read")
