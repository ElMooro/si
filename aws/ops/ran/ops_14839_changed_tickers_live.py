#!/usr/bin/env python3
"""ops 14839 - changed tickers live: give the shelf engine FMP's whole list of symbol changes once (it keeps itself from then on), run it,
and read back what the site shows for the watchlist rows that had stopped. Second part, read only: which CryptoQuant series, stopped on
2026-11-23 with the plan, Coin Metrics' free data matches on the days both hold."""
from pathlib import Path
import gzip
import json
import statistics
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(ROOT / "aws/lambdas/justhodl-reference-shelf/source")]
from managed_secret import managed_secret  # noqa: E402
from ops_report import report  # noqa: E402
import rs_build as B  # noqa: E402
BUCKET = "justhodl-dashboard-live"
KEPT = "data/warm/massive-standin/_index/symbol-changes.json.gz"
OUT = "data/ticker-changes.json"
P = "https://justhodl-data-proxy.raafouis.workers.dev"
H = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131 Safari/537.36 jh-ops", "Origin": "https://justhodl.ai", "Referer": "https://justhodl.ai/"}
VEN = ("NASDAQ", "NYSE", "AMEX", "NYSEARCA", "ARCA", "BATS", "CBOE", "OTC")
CM = {"tx_count": "TxCnt", "addresses_active": "AdrActCnt", "market_cap": "CapMrktCurUSD", "realized_cap": "CapRealUSD", "mvrv": "CapMVRVCur", "hashrate": "HashRate",
      "difficulty": "DiffMean", "block_count": "BlkCnt", "block_bytes": "BlkSizeMeanByte", "fees_total": "FeeTotNtv", "fees_total_usd": "FeeTotUSD", "supply_total": "IssTotNtv",
      "blockreward_usd": "RevUSD", "tokens_transferred": "TxTfrValNtv", "exchange_inflow": "FlowInExNtv", "exchange_outflow": "FlowOutExNtv", "exchange_reserve": "SplyExNtv",
      "fees_tx_mean": "FeeMeanNtv", "utxo_count": "UTXOCnt", "nvt": "NVTAdj", "puell": "PuellMulCont"}


def get(u, h=None):
    try:
        with urllib.request.urlopen(urllib.request.Request(u, headers=h or {}), timeout=90) as x:
            return json.loads(x.read())
    except urllib.error.HTTPError as e:
        return {"http": e.code}
    except Exception as e:  # noqa: BLE001
        return {"http": type(e).__name__}


def main():
    s3, lam = boto3.client("s3", region_name="us-east-1"), boto3.client("lambda", region_name="us-east-1")

    def doc(key):
        raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    with report("ops_14839_changed_tickers_live") as r:
        r.heading("ops 14839 - changed tickers live")
        key = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
        ch = get("https://financialmodelingprep.com/stable/symbol-change?invalid=false&limit=10000&apikey=" + key)
        rows = B.merge_changes([], ch if isinstance(ch, list) else [])
        r.log("changes read %d" % len(rows))
        if len(rows) < B.CHANGES_MIN:
            r.fail("the list was not read")
            return 1
        s3.put_object(Bucket=BUCKET, Key=KEPT, Body=gzip.compress(json.dumps(rows, separators=(",", ":")).encode()), ContentType="application/json", ContentEncoding="gzip", CacheControl="no-store")
        began = time.time()
        lam.invoke(FunctionName="justhodl-reference-shelf", InvocationType="Event", Payload=b"{}")
        d = None
        while time.time() - began < 700:
            time.sleep(15)
            try:
                head = s3.head_object(Bucket=BUCKET, Key=OUT)
                if head["LastModified"].timestamp() > began:
                    d = doc(OUT)
                    break
            except Exception:  # noqa: BLE001
                continue
        if not d:
            r.fail("no ticker-changes.json after 700 s")
            return 1
        r.log("renamed %d, newest change %s" % (d["count"], d["newest_change"]))
        ren = d["renamed"]
        r.log("BK %s | PSKY %s | EQR %s" % (ren.get("BK"), ren.get("PSKY"), ren.get("EQR")))
        ids = sorted({x for li in doc("data/tv-watchlists.json").get("lists", []) for x in li.get("symbols") or []})
        mine = [x for x in ids if x.count(":") == 1 and x.split(":")[0] in VEN and x.split(":")[1] in ren]
        r.log("watchlist rows with a changed ticker: %d" % len(mine))
        for s in mine:
            t = s.split(":")[1]
            y = get(P + "/yf-ohlc?symbol=%s&range=max&interval=1d&v=%d" % (t, began), H)
            b = y.get("bars") or []
            j = get(P + "/series?id=" + urllib.parse.quote(s, safe="") + "&nocache=1", H)
            o = j.get("obs") or []
            r.log("%s > %s | chart %d bars to %s, %s, refused %s | series to %s, %s" % (
                s, ren[t]["to"], len(b), time.strftime("%Y-%m-%d", time.gmtime(b[-1]["time"])) if b else y.get("http"), y.get("source"), y.get("tail_refused"),
                o[-1] if o else j.get("http"), json.dumps(j.get("topped_up"))))
        r.section("CryptoQuant beside Coin Metrics")
        cq = doc("data/cryptoquant-series.json")["series"]
        for asset in ("btc", "eth"):
            for k, m in CM.items():
                v = cq.get("%s_%s" % (asset, k))
                if not v:
                    continue
                c = get("https://community-api.coinmetrics.io/v4/timeseries/asset-metrics?" + urllib.parse.urlencode({"assets": asset, "metrics": m, "frequency": "1d", "page_size": 1000, "start_time": "2026-08-01"}))
                have = {x["time"][:10]: float(x[m]) for x in c.get("data") or [] if x.get(m) not in (None, "")}
                pairs = [(have[a] / b) for a, b in list(zip(v["d"], v["v"]))[-60:] if a in have and b]
                if len(pairs) < 20:
                    r.log("%s_%s %s: %s, %d shared days" % (asset, k, m, c.get("http"), len(pairs)))
                    continue
                med = statistics.median(pairs)
                r.log("%s_%s %s: ratio %.6g, typical gap %.3f%%, worst %.3f%%, to %s" % (asset, k, m, med, 100 * statistics.median(abs(p / med - 1) for p in pairs), 100 * max(abs(p / med - 1) for p in pairs), max(have)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
