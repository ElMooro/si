#!/usr/bin/env python3
"""ops 7449 - smart money for every asset, second look (read-only): ETF classes and focus values, leveraged fund names,
the factor book's ETF short interest, the leverage monitor's layers, crypto funding and positioning details.
Findings are recorded and the run ends green; exit 1 only when it cannot run at all."""
from pathlib import Path
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7449_smart_money_assets_sample2"
BUCKET = "justhodl-dashboard-live"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")

    def load(k):
        raw = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
        if raw[:2] == b"\x1f\x8b":
            raw = gzip.decompress(raw)
        return json.loads(raw)
    try:
        funds = load("data/etf-universe/funds.json")
    except Exception as e:                              # noqa: BLE001
        print("cannot read: %s" % e)
        return 1
    with report(NAME) as r:
        r.heading("7449 - smart money for every asset, second look (read-only)")
        cols = funds["columns"]
        rows = [dict(zip(cols, x)) for x in funds["rows"]]
        r.section("ETF classes")
        agg = {}
        for d in rows:
            k = (d.get("cls"), d.get("cat"))
            a = agg.setdefault(k, [0, 0.0, 0.0])
            a[0] += 1
            a[1] += d.get("aum") or 0
            a[2] += d.get("w20") or 0
        for k, a in sorted(agg.items(), key=lambda kv: -kv[1][1]):
            r.log("%s / %s: %d funds, aum %.1fB, w20 %.2fB" % (k[0], k[1], a[0], a[1] / 1e9, a[2] / 1e9))
        r.section("focus values in Commodities, Currency, Fixed Income and crypto-like funds")
        fa = {}
        for d in rows:
            if d.get("cls") in ("Equity",) and "rypto" not in str(d.get("cat")) + str(d.get("focus")):
                continue
            k = (d.get("cls"), d.get("cat"), d.get("focus"))
            a = fa.setdefault(k, [0, 0.0, []])
            a[0] += 1
            a[1] += d.get("aum") or 0
            a[2].append((d.get("aum") or 0, d.get("t")))
        for k, a in sorted(fa.items(), key=lambda kv: -kv[1][1]):
            top = ",".join(t for _, t in sorted(a[2], reverse=True)[:6])
            r.log("%s | %s | %s: %d funds, aum %.1fB; %s" % (k[0], k[1], k[2], a[0], a[1] / 1e9, top))
        r.section("leveraged funds (largest 60)")
        lev = sorted([d for d in rows if d.get("lev")], key=lambda d: -(d.get("aum") or 0))
        r.log("%d leveraged funds" % len(lev))
        for d in lev[:60]:
            r.log("%s | %s | %s | %s | %s | aum %.2fB w5 %s w20 %s" % (d["t"], d.get("name"), d.get("cls"), d.get("cat"), d.get("focus"), (d.get("aum") or 0) / 1e9, d.get("w5"), d.get("w20")))
        r.section("the factor book's ETFs")
        try:
            import bank_enrich
            bk = bank_enrich.rows(fields=["mcap", "short_interest", "prev_short_interest", "short_pct_float", "dollar_vol_20d"]) or []
            r.log("identity cols: %s" % list(bk[0].keys()) if bk else "empty")
            etfs = [x for x in bk if x.get("is_etf")]
            si = [x for x in etfs if x.get("short_interest")]
            r.log("%d rows, %d ETFs, %d ETFs with short interest" % (len(bk), len(etfs), len(si)))
            for x in bk:
                if x.get("symbol") in ("GLD", "SLV", "IBIT", "TLT", "SPY", "USO", "BTC-USD", "X:BTCUSD"):
                    r.log("   %s" % json.dumps(x, default=str)[:400])
        except Exception as e:                          # noqa: BLE001
            r.log("factor book unreadable: %s: %s" % (type(e).__name__, e))
        r.section("leverage monitor, crypto positioning")
        for k, path in (("data/leverage-monitor.json", ["leverage_monitor"]), ("data/crypto-basis.json", ["btc", "perpetual_funding_context"]),
                        ("data/crypto-cot.json", []), ("data/crypto-exchange-flows.json", ["btc"]), ("data/stablecoin-flow.json", ["aggregate"])):
            try:
                d = load(k)
                for p in path:
                    d = d.get(p) or {}
                t = json.dumps(d, default=str)
                for i in range(0, min(len(t), 6000), 1500):
                    r.log("%s: %s" % (k, t[i:i + 1500]))
            except Exception as e:                      # noqa: BLE001
                r.log("%s unreadable %s" % (k, e))
        r.ok("second look finished")
    return 0


if __name__ == "__main__":
    if main():
        sys.exit(1)
    sys.exit(0)
