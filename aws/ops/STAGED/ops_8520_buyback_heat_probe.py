#!/usr/bin/env python3
"""ops 8520 - READ-ONLY probe for the buyback heat maps (Khalid, 2026-12-16: "Buyback accounting research needs a
heatmap").

Looks, changes nothing:
  - FRED: the Fed's financial accounts (Z.1) net issuance of corporate equities by US companies (quarterly and yearly):
    first and last rows, so the heat maps can go back to 1996 and before
  - FMP yearly cash flow and income statements for a handful of S&P 500 companies: how far back they go, which fields
    carry buybacks, stock issued, stock pay and weighted shares, and whether the share counts are on today's shares
    (set beside the SEC filings bank's split-adjusted counts)
  - FMP's stock split history endpoint
No key is logged. Ends green when the probe itself ran; findings are recorded.
"""
from pathlib import Path
import gzip
import json
import sys
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_8520_buyback_heat_probe"
UA = "JustHodl-ops/1.0 (research)"
BUCKET = "justhodl-dashboard-live"
FRED_IDS = ["BOGZ1FA103164103Q", "BOGZ1FA103164103A", "BOGZ1FA793164105Q", "BOGZ1FA893164105Q", "BOGZ1FA893164105A",
            "BOGZ1FA103164103Q".replace("FA", "FU")]
TICKERS = ["AAPL", "MSFT", "JPM", "XOM", "NVDA", "BRK.B", "WMT"]


def get(url, timeout=60):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "*/*"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def main():
    import boto3
    from ops_report import report
    from managed_secret import managed_secret
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        fmp = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
        fred = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
        r.log("keys present: fmp %s, fred %s" % (bool(fmp), bool(fred)))

        r.section("1. FRED Z.1 corporate equities")
        for sid in FRED_IDS:
            try:
                meta = json.loads(get("https://api.stlouisfed.org/fred/series?" + urllib.parse.urlencode(
                    {"series_id": sid, "api_key": fred, "file_type": "json"})))
                s = (meta.get("seriess") or [{}])[0]
                obs = json.loads(get("https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(
                    {"series_id": sid, "api_key": fred, "file_type": "json", "observation_start": "1990-01-01"})))["observations"]
                vals = [(o["date"], o["value"]) for o in obs if o["value"] not in (".", "")]
                pick = [v for v in vals if v[0][:4] in ("1996", "2000", "2007", "2019", "2024", "2025", "2026")]
                r.log("%s: %s | units %s | freq %s | %s rows %s..%s | %s" % (sid, s.get("title"), s.get("units"), s.get("frequency"),
                      len(vals), vals[0][0] if vals else None, vals[-1][0] if vals else None, pick[:20]))
            except Exception as e:  # noqa: BLE001
                r.warn("%s: %s" % (sid, str(e)[:120]))

        r.section("2. FMP yearly statements")
        bank = {}
        for t in TICKERS:
            sec = t.replace(".", "-")
            try:
                raw = s3.get_object(Bucket=BUCKET, Key="data/warm/fundamentals-history/t/%s.json.gz" % sec)["Body"].read()
                d = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
                it = d["items"]
                sh = (it.get("shares_basic") or {}).get("ya") or []
                bank[t] = {y["fy"]: (y["end"], sh[i] if i < len(sh) else None) for i, y in enumerate(d["years"])}
                r.log("%s SEC bank: fy %s..%s, splits %s" % (t, d["years"][0]["fy"], d["years"][-1]["fy"], json.dumps(d.get("splits"))[:300]))
            except Exception as e:  # noqa: BLE001
                r.warn("%s SEC bank not read: %s" % (t, str(e)[:100]))
            for ep in ("cash-flow-statement", "income-statement"):
                try:
                    rows = json.loads(get("https://financialmodelingprep.com/stable/%s?%s" % (ep, urllib.parse.urlencode(
                        {"symbol": t, "period": "annual", "limit": 40, "apikey": fmp}))))
                    if not isinstance(rows, list) or not rows:
                        r.warn("%s %s: %s" % (t, ep, str(rows)[:200]))
                        continue
                    r.log("%s %s: %d rows, %s..%s, fields %s" % (t, ep, len(rows), rows[-1].get("date"), rows[0].get("date"),
                          sorted(k for k in rows[0] if any(w in k.lower() for w in ("stock", "share", "repurch", "dividend", "fiscal", "period", "netincome", "date")))))
                    for row in rows[::-1]:
                        y = (row.get("date") or "")[:4]
                        if y in ("1996", "1999", "2003", "2006", "2008", "2010", "2015", "2020", "2025"):
                            if ep == "cash-flow-statement":
                                r.log("   %s fy %s %s: repurchased %s, issued %s, sbc %s, divs %s" % (t, row.get("fiscalYear"), row.get("date"),
                                      row.get("commonStockRepurchased"), row.get("commonStockIssuance"), row.get("stockBasedCompensation"), row.get("commonDividendsPaid")))
                            else:
                                fy = int(row.get("fiscalYear") or y)
                                b = (bank.get(t) or {}).get(fy)
                                r.log("   %s fy %s %s: weighted %s diluted %s net income %s | SEC bank fy %s %s" % (t, row.get("fiscalYear"), row.get("date"),
                                      row.get("weightedAverageShsOut"), row.get("weightedAverageShsOutDil"), row.get("netIncome"), fy, b))
                except Exception as e:  # noqa: BLE001
                    r.warn("%s %s: %s" % (t, ep, str(e)[:120]))
            for path, q in (("splits", {"symbol": t}), ("stock-split", {"symbol": t})):
                try:
                    rows = json.loads(get("https://financialmodelingprep.com/stable/%s?%s" % (path, urllib.parse.urlencode(dict(q, apikey=fmp)))))
                    r.log("%s %s: %s" % (t, path, json.dumps(rows)[:400]))
                    break
                except Exception as e:  # noqa: BLE001
                    r.warn("%s %s: %s" % (t, path, str(e)[:100]))
        r.ok("probe ran")


if __name__ == "__main__":
    main()
