"""Crypto tools, step 2 (read-only): shapes and first and last days of the banks the new crypto tools read. No figures of paid providers."""
from pathlib import Path
import gzip
import json
import sys
from concurrent.futures import ThreadPoolExecutor

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "STAGED"))
from ops_report import report  # noqa: E402
import importlib.util  # noqa: E402

B = "justhodl-dashboard-live"


def shape(v, depth=0):
    if isinstance(v, dict):
        if len(v) > 40 and depth:
            k = next(iter(v))
            return "{%d keys like %r: %s}" % (len(v), k[:24], shape(v[k], depth + 1))
        if depth >= 4:
            return "{%s}" % ",".join(list(v)[:14])
        return "{" + ", ".join("%s: %s" % (k, shape(x, depth + 1)) for k, x in list(v.items())[:46]) + "}"
    if isinstance(v, list):
        return "[%d x %s .. %s]" % (len(v), json.dumps(v[0])[:60] if not isinstance(v[0], (dict,)) else shape(v[0], depth + 1), json.dumps(v[-1])[:60] if not isinstance(v[-1], dict) else "") if v else "[]"
    if isinstance(v, str):
        return v[:19] if v[:2] == "20" else "s"
    return {bool: "b", int: "i", float: "f"}.get(type(v), "null")


with report("ops_19902_crypto_shapes") as r:
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")

    def load(k):
        raw = s3.get_object(Bucket=B, Key=k)["Body"].read()
        return len(raw), json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

    def ls(p, n=1000):
        out = []
        for pg in s3.get_paginator("list_objects_v2").paginate(Bucket=B, Prefix=p):
            out += [(o["Key"], o["Size"]) for o in pg.get("Contents", [])]
            if len(out) >= n:
                break
        return out
    for k in """data/crypto-etf-flows-history.json data/crypto-cot-history.json data/crypto-options-history.json data/crypto-options-surface-history.json data/crypto-basis-history.json
data/crypto-treasuries-history.json data/crypto-dvol-history.json data/crypto-etf-flows.json data/crypto-treasuries.json data/coinmetrics.json data/crypto-gex-history.json
data/warm/crypto-positioning/BTC.json.gz asset-returns-bank/SPY.json.gz asset-returns-bank/GLD.json.gz asset-returns-bank/QQQ.json.gz data/crypto-deep/BTC.json data/crypto-deep/SOL.json
data/crypto-venues.json data/market-cycle/a/BTC.json data/crypto-funding.json data/stablecoin-flow.json data/onchain-ratios.json data/crypto-etf-flows/history.json data/hyperliquid-perps.json""".split():
        try:
            n, d = load(k)
            r.log("DOC %s | %d KB | %s" % (k, n // 1024, shape(d)[:3000]))
        except Exception as e:  # noqa: BLE001
            r.log("DOC %s | NO %s" % (k, str(e)[:60]))
    for p in ["asset-returns-bank/", "data/warm/coinmetrics/", "data/warm/defillama/", "data/warm/deribit/", "data/warm/fred/", "data/warm/crypto-deep/", "crypto-", "data/crypto", "data/warm/crypto", "data/warm/cftc", "etf-", "data/warm/etf"]:
        x = ls(p, 3000)
        r.log("LS %s %d: %s" % (p, len(x), [(k[len(p):], s // 1024) for k, s in x][:70]))
    ks = [k for k, _ in ls("data/warm/coinmetrics/a/", 3000)]

    def cm(k):
        _, d = load(k)
        m = d.get("m") or {}
        p = m.get("PriceUSD") or m.get("ReferenceRateUSD") or []
        return "%s %s..%s n%d %s" % (k.split("/")[-1].split(".")[0], p[0][0] if p else "-", p[-1][0] if p else "-", len(p), len(m))
    with ThreadPoolExecutor(24) as ex:
        r.log("CM " + "; ".join(ex.map(cm, ks)))
    n, d = load("data/warm/coinmetrics/a/btc.json.gz")
    r.log("BTC " + "; ".join("%s %s %s %s" % (a, b[0], b[-1], len(b)) for a, b in d["m"].items()))
    n, d = load("data/warm/coinmetrics/a/eth.json.gz")
    r.log("ETH " + "; ".join("%s %s %s %s" % (a, b[0], b[-1], len(b)) for a, b in d["m"].items()))
