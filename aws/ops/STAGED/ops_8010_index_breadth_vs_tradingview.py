"""ops 8010 - READ-ONLY: how close JustHodl's index breadth counts (justhodl-index-breadth, ops 8008) sit to TradingView's own
figures for the same ids. One TradingView scanner call per 200 ids (close, change_abs), so TradingView's previous session
value = close - change_abs is compared with JustHodl's latest row (the Polygon bank holds through the previous session).
Writes nothing."""
from pathlib import Path
import importlib.util
import json
import statistics
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
_spec = importlib.util.spec_from_file_location("ops7987", str(ROOT / "aws" / "ops" / "STAGED" / "ops_7987_alias_map_build_warm.py"))
P = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(P)
BUCKET = "justhodl-dashboard-live"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_8010_index_breadth_vs_tradingview") as r:
        summ = json.loads(s3.get_object(Bucket=BUCKET, Key="data/warm/free-lanes/index-breadth.json")["Body"].read())
        ours = {k: v for k, v in (summ.get("ids") or {}).items()}
        ids = sorted(ours)
        tv = {}
        for i in range(0, len(ids), 200):
            body = json.dumps({"symbols": {"tickers": ids[i:i + 200], "query": {"types": []}},
                               "columns": ["close", "change_abs", "description"]}).encode()
            try:
                d = json.loads(P.http("https://scanner.tradingview.com/global/scan", data=body, headers={
                    "Origin": "https://www.tradingview.com", "Referer": "https://www.tradingview.com/", "Content-Type": "application/json"}))
            except Exception as e:  # noqa: BLE001
                r.log("scan failed %s" % type(e).__name__)
                continue
            for row in d.get("data") or []:
                tv[row["s"]] = row["d"]
        r.log("TradingView answered %d of %d ids" % (len(tv), len(ids)))
        gaps, gaps_now, by_win = [], [], {}
        for k in ids:
            row = tv.get(k)
            if not row or row[0] is None:
                r.log("%s TradingView none; ours %s" % (k, ours[k]["value"]))
                continue
            close, chg = float(row[0]), float(row[1] or 0)
            prev = close - chg
            g = ours[k]["value"] - prev
            gaps.append(abs(g))
            gaps_now.append(abs(ours[k]["value"] - close))
            by_win.setdefault(k[-2:], []).append(abs(g))
            r.log("%s ours %.2f (%s) | TradingView prev %.2f now %.2f | gap %.2f | %s" % (k, ours[k]["value"], ours[k]["last"], prev, close, g, row[2]))
        if gaps:
            r.kv(compared=len(gaps), median_gap_pts=round(statistics.median(gaps), 2), p90_gap_pts=round(sorted(gaps)[int(0.9 * (len(gaps) - 1))], 2),
                 median_gap_vs_today=round(statistics.median(gaps_now), 2), within_5_pts=sum(1 for g in gaps if g <= 5))
            for w, gs in sorted(by_win.items()):
                r.log("window %s median gap %.2f over %d ids" % (w, statistics.median(gs), len(gs)))
        r.ok("compared %d ids" % len(gaps))


if __name__ == "__main__":
    main()
