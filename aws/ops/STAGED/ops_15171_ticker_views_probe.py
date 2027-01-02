"""Read only: the shape of every engine document that holds a per-ticker view (field names, types, counts; where NVDA, SPY and XLU sit),
for a page that shows everything JustHodl says about one ticker. Prints shapes only, never a value of licensed data."""
from pathlib import Path
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

KEYS = ["data/pick-models.json", "data/pick-models/stocks.json", "data/pick-models/s/NVDA.json", "data/combined-score.json", "data/combined-score/stocks.json",
        "data/sell-signals.json", "data/sell-rules.json", "data/where-to-hide.json", "data/where-to-hide/all.json", "data/explosive.json", "data/explosive/m/0.json",
        "data/best-trades.json", "data/best-trades/picks/index.json", "data/buy-check.json", "data/tool-verdicts.json", "data/risk-reward.json", "data/risk-reward/picks.json",
        "data/risk-reward/s/NVDA.json", "data/risk-engine.json", "data/risk-engine/s/NVDA.json", "data/exit-plans.json", "data/sell-strategies.json", "data/stock-volatility.json",
        "data/leaders.json", "data/campaign-scan.json", "data/market-cycle.json", "data/boom-signs/stocks.json", "data/fund-style.json", "data/season.json",
        "data/theme-heat/moves.json", "data/insider-clusters.json", "data/asset-picker.json", "data/asset-picker/ideas.json", "data/portfolio-builder.json",
        "data/opportunity-finder/signals.json", "data/regime-board/picks.json", "data/strength-wide.json", "data/risk-on-off.json", "data/decisions.json",
        "data/investor-styles.json", "data/ways-in.json", "data/etf-universe/s/NVDA.json", "data/etf-universe/stocks.json", "data/live-scorecard.json"]
WANT = ("NVDA", "SPY", "XLU")


def shape(o, depth=0):
    if depth > 3:
        return "…"
    if isinstance(o, dict):
        ks = list(o)
        if len(ks) > 25 and all(isinstance(k, str) and k.isupper() and len(k) <= 6 for k in ks[:20]):
            return {"<%d tickers>" % len(ks): shape(o[ks[0]], depth + 1)}
        return {k: shape(o[k], depth + 1) for k in ks[:30]}
    if isinstance(o, list):
        return ["<%d> " % len(o) + json.dumps(shape(o[0], depth + 1))[:400]] if o else []
    return type(o).__name__


def find(o, path="", out=None, depth=0):
    out = [] if out is None else out
    if depth > 6 or len(out) > 12:
        return out
    if isinstance(o, dict):
        for k, v in o.items():
            if k in WANT:
                out.append(path + "/" + k + " -> " + json.dumps(shape(v))[:300])
            elif isinstance(v, (dict, list)):
                find(v, path + "/" + str(k), out, depth + 1)
    elif isinstance(o, list):
        for i, v in enumerate(o[:5000]):
            if isinstance(v, dict) and any(v.get(f) in WANT for f in ("t", "ticker", "symbol", "sym", "T", "id")):
                out.append(path + "[%d] -> keys %s" % (i, list(v)[:25]))
            elif isinstance(v, list) and v and v[0] in WANT:
                out.append(path + "[%d] -> list row len %d" % (i, len(v)))
            elif isinstance(v, (dict, list)) and i < 60:
                find(v, path + "[%d]" % i, out, depth + 1)
    return out


with report("ops_15171_ticker_views_probe") as r:
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    for k in KEYS:
        try:
            raw = s3.get_object(Bucket="justhodl-dashboard-live", Key=k)["Body"].read()
            doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        except Exception as e:  # noqa: BLE001
            r.log("%s: MISSING (%s)" % (k, type(e).__name__))
            continue
        r.log("%s: %d bytes; shape %s" % (k, len(raw), json.dumps(shape(doc))[:1500]))
        for line in find(doc):
            r.log("   at %s" % line)
    r.ok("done")
