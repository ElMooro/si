#!/usr/bin/env python3
"""ops 7448 - smart money for every asset (read-only): the shape of every document an all-asset footprint would read (ETFs, metals, energy, crypto, futures positioning, ETF flows, leverage) -
top-level keys, the first rows of each list, sizes and dates - so the reader is written against what is published.
Findings are recorded and the run ends green; exit 1 only when it cannot run at all."""
from pathlib import Path
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7448_smart_money_assets_sample"
BUCKET = "justhodl-dashboard-live"
KEYS = [
    "data/campaign-scan/tape.json", "data/etf-universe/funds.json", "data/etf-universe.json", "data/etf-flows.json", "data/etf-true-flows.json",
    "data/etf-desk.json", "etf-flows/daily.json", "etf-flows/composite.json", "data/etf-census.json",
    "data/crypto-etf-flows.json", "data/crypto-exchange-flows.json", "data/crypto-funding.json", "data/crypto-cot.json", "data/crypto-basis.json",
    "data/whales.json", "data/stablecoin-flow.json", "data/cryptoquant-onchain.json", "data/crypto-options.json", "data/onchain-ratios.json",
    "data/crypto-confluence.json", "data/crypto-intel.json", "crypto-intel.json", "data/crypto-liquidity.json",
    "data/margin-lending.json", "data/leverage-monitor.json", "data/history/finra-margin.json", "data/history/lev-etf-tilt.json",
    "data/gold-equity-rotation.json", "data/commodity-curves.json", "screener/metals-miners.json", "data/cross-asset-flow-state.json",
    "data/money-flow-state.json", "data/exchange-flows.json", "data/cftc-deep-view.json", "data/warm/cftc/latest-summary.json",
    "data/global-flow-desk.json", "data/futures-research.json", "data/treasury-rehypo.json",
]


def shape(o, depth=0, maxk=40):
    if isinstance(o, dict):
        if depth >= 2:
            return "{%d keys: %s}" % (len(o), ",".join(list(map(str, o))[:12]))
        return {str(k): shape(v, depth + 1) for k, v in list(o.items())[:maxk]}
    if isinstance(o, list):
        if not o:
            return "[]"
        first = o[0]
        s = json.dumps(first, default=str)
        return "[%d] first=%s" % (len(o), s[:700])
    s = json.dumps(o, default=str)
    return s[:120]


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    try:
        s3.head_object(Bucket=BUCKET, Key="data/institutions.json")
    except Exception as e:                              # noqa: BLE001
        print("cannot reach the bucket: %s" % e)
        return 1
    with report(NAME) as r:
        r.heading("7448 - smart money for every asset (read-only)")
        for k in KEYS:
            r.section(k)
            try:
                obj = s3.get_object(Bucket=BUCKET, Key=k)
                raw = obj["Body"].read()
                if raw[:2] == b"\x1f\x8b":
                    raw = gzip.decompress(raw)
                doc = json.loads(raw)
            except Exception as e:                      # noqa: BLE001
                r.log("missing or unreadable: %s" % type(e).__name__)
                continue
            r.log("modified %s size %d" % (obj["LastModified"].isoformat()[:16], len(raw)))
            sh = shape(doc)
            txt = json.dumps(sh, default=str, indent=0) if not isinstance(sh, str) else sh
            for k2 in range(0, min(len(txt), 9000), 1500):
                r.log(txt[k2:k2 + 1500].replace("\n", " "))
        r.section("extra: what the tape reads, what 13F and funds cover, every COT market")
        def load(k):
            raw = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
            if raw[:2] == b"\x1f\x8b":
                raw = gzip.decompress(raw)
            return json.loads(raw)
        def tab(doc, ck="columns", rk="rows"):
            cols, rows = doc.get(ck) or doc.get("cols") or [], doc.get(rk) or []
            out = {}
            for row in rows:
                if isinstance(row, list) and cols:
                    d = dict(zip(cols, row))
                elif isinstance(row, dict):
                    d = row
                else:
                    continue
                t = str(d.get("t") or d.get("ticker") or d.get("symbol") or "").upper()
                if t:
                    out[t] = d
            return out, cols
        probe = ["SPY", "QQQ", "IWM", "GLD", "IAU", "SLV", "GDX", "SIL", "CPER", "PPLT", "PALL", "USO", "UNG", "DBA", "DBC", "TLT", "HYG", "LQD", "UUP", "FXE", "IBIT", "FBTC", "ETHA", "BITO", "TQQQ", "SQQQ", "SOXL", "MSTR", "COIN", "X:BTCUSD", "BTC", "ETH"]
        for k in ("data/campaign-scan/tape.json", "data/institutions/stocks.json", "data/fund-owners/stocks.json", "data/etf-universe/stocks.json", "data/etf-universe/funds.json", "data/ownership-feed/stocks.json"):
            try:
                doc = load(k)
                t, cols = tab(doc)
                kinds = {}
                for d in t.values():
                    kinds[str(d.get("kind"))] = kinds.get(str(d.get("kind")), 0) + 1
                r.log("%s: %d rows; cols %s; kinds %s" % (k, len(t), cols[:40], kinds))
                for p in probe:
                    if p in t:
                        r.log("   %s %s" % (p, json.dumps(t[p], default=str)[:400]))
            except Exception as e:      # noqa: BLE001
                r.log("%s unreadable %s" % (k, e))
        try:
            doc = load("data/cot-desk.json")
            ms = doc.get("markets") or []
            r.log("cot-desk keys %s; %d markets" % (list(doc)[:30], len(ms)))
            for m in ms:
                g = m.get("g") or {}
                r.log("   %s | %s | %s | %s | groups %s" % (m.get("t"), m.get("name"), m.get("cls") or m.get("class") or m.get("sector") or m.get("group"), m.get("date"), {k: (v or {}).get("label") or "" for k, v in g.items()}))
            if ms:
                r.log("   first full: %s" % json.dumps(ms[0], default=str)[:2500])
        except Exception as e:          # noqa: BLE001
            r.log("cot-desk unreadable %s" % e)
        r.ok("sample finished")
    return 0


if __name__ == "__main__":
    if main():
        sys.exit(1)
    sys.exit(0)
