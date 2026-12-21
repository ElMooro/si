"""ops 14500 - read-only: what the live scorecard will log from and grade with (Khalid, 2026-12-21 22:02 UTC "Build all three": log
every pick and final decision from today against the S&P 500, so he sees what works on real calls and not only in history tests).

Reads, changes nothing: every document that makes calls (final decisions, regime verdict and board, buy checklist and screener,
combined score, pick models, opportunity finder, theme heat, sell signals, asset picker, portfolio builder, best trades when it
exists), the grading loop's own outputs (signal scorecard, grade summary) and the state of the price banks (last session per
sample symbol, newest grouped session, crypto bank). The documents travel in a gzip DATA block in this report.
Exits 1 only when the bucket cannot be read.
"""
import base64
import gzip
import json
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402

NAME = "ops_14500_live_scorecard_inputs"
BUCKET = "justhodl-dashboard-live"
FULL = ["data/decision-desk.json", "data/regime-verdict.json", "data/buy-check.json", "data/buy-check/screener.json", "data/combined-score.json",
        "data/combined-score/stocks.json", "data/combined-score/trend.json", "data/pick-models.json", "data/pick-models/stocks.json",
        "data/opportunity-finder/signals.json", "data/opportunity-finder.json", "data/theme-heat.json", "data/theme-heat/etfs.json",
        "data/sell-signals.json", "data/asset-picker.json", "data/asset-picker/ideas.json", "data/portfolio-builder.json",
        "data/regime-board.json", "data/regime-board/picks.json", "data/risk-reward/picks.json", "data/signal-alerts.json",
        "data/best-trades.json", "data/signal-scorecard.json", "data/signal-grades/summary.json", "data/engine-alpha.json",
        "data/quant-tools.json", "data/smart-money-reads.json", "data/crisis-score.json"]
SAMPLES = ["SPY", "QQQ", "EFA", "EEM", "TLT", "GLD", "USO", "CPER", "IBIT", "UUP", "HYG", "LQD", "IEF", "TIP", "IHS", "DHC", "NVDA", "BIL", "SPHB"]


def load(raw):
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return json.loads(raw)


def trim(x, depth=0, lst=60):
    """whole rows stay, very long lists keep their first rows so one packet carries every document's shape and its calls."""
    if isinstance(x, dict):
        return {k: trim(v, depth + 1, lst) for k, v in x.items()} if depth < 9 else "<depth>"
    if isinstance(x, list):
        if len(x) > lst:
            return [trim(v, depth + 1, lst) for v in x[:lst]] + ["<%d more>" % (len(x) - lst)]
        return [trim(v, depth + 1, lst) for v in x]
    if isinstance(x, str) and len(x) > 260:
        return x[:260] + "..."
    if isinstance(x, float):
        return round(x, 5)
    return x


with report(NAME) as r:
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    r.heading("Live scorecard inputs (read only)")
    try:
        s3.head_bucket(Bucket=BUCKET)
    except Exception as e:  # noqa: BLE001
        r.fail("bucket not readable: %s" % e)
        sys.exit(1)
    out = {"generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "docs": {}, "bank": {}}

    def one(key):
        try:
            o = s3.get_object(Bucket=BUCKET, Key=key)
            raw = o["Body"].read()
            return {"written": o["LastModified"].isoformat(), "bytes": len(raw), "doc": trim(load(raw), 0, 60 if "scorecard" not in key else 500)}
        except Exception as e:  # noqa: BLE001
            return {"error": str(e)[:160]}

    with ThreadPoolExecutor(max_workers=10) as ex:
        for k, res in zip(FULL, ex.map(one, FULL)):
            out["docs"][k] = res
            r.log("%s %s %s bytes %s" % (k, res.get("written"), res.get("bytes"), res.get("error") or ""))
    r.section("price banks")
    import price_bank as PB
    bank = PB.Bank(s3, BUCKET)
    bank.preload(SAMPLES, ["BTC", "ETH", "SOL"])
    for s in SAMPLES:
        x = bank.equity(s)
        out["bank"][s] = None if x is None or not len(x) else [len(x), PB.session_of(x.t[0]), PB.session_of(x.t[-1]), x.c[-1]]
        r.log("%s %s" % (s, out["bank"][s]))
    for s in ("BTC", "ETH", "SOL"):
        x = bank.crypto(s)
        out["bank"][s + "-USD"] = None if x is None or not len(x) else [len(x), PB.session_of(x.t[0], "crypto"), PB.session_of(x.t[-1], "crypto"), x.c[-1]]
        r.log("%s %s" % (s, out["bank"][s + "-USD"]))
    for pre in ("data/warm/polygon-full/grouped/2026/2026-12-1", "data/warm/polygon-full/grouped/2026/2026-12-2", "data/best-trades/", "data/today/", "data/warm/polygon-full/today"):
        got = s3.list_objects_v2(Bucket=BUCKET, Prefix=pre, MaxKeys=40).get("Contents") or []
        r.log("%s %s" % (pre, [[o["Key"].split("/")[-1], o["LastModified"].isoformat()[:16], o["Size"]] for o in got]))
    try:
        r.log("bucket versioning %s" % s3.get_bucket_versioning(Bucket=BUCKET).get("Status"))
    except Exception as e:  # noqa: BLE001
        r.log("versioning not read: %s" % str(e)[:80])
    raw = gzip.compress(json.dumps(out, default=str, separators=(",", ":")).encode(), 9)
    b64 = base64.b64encode(raw).decode()
    r.lines.append("<!-- DATA 14500-live-inputs.json.gz %d bytes" % len(raw))
    for i in range(0, len(b64), 3000):
        r.lines.append(b64[i:i + 3000])
    r.lines.append("DATA-END -->")
    r.ok("packet %d bytes" % len(raw))
