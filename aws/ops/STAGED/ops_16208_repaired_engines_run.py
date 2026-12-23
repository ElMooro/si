"""The engines repaired from the page audit (Khalid, 2026-12-23 17:39 UTC): each one is run once after its new version is in
place, because several run once a week only, and the figures that were wrong are read back. Read-only apart from the runs.
"""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import gzip
import json
import sys
import time

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

BUCKET = "justhodl-dashboard-live"
COMMITS = ("b940448f", "e19906ca", "3879c14e")
# engine -> (its document, a few words on what must now be right, how to read it)


def n(v):
    return len(v or [])


ENGINES = {
    "signal-halflife": ("signal-halflife", lambda d: {"version": d.get("version"), "not_judged": d.get("not_judged"), "scan": d.get("scan")}),
    "earnings-quality": ("earnings-quality", lambda d: {k: d.get(k) for k in ("version", "coverage", "counts", "n_measured", "summary", "quality")}),
    "inventory-drawdown": ("inventory-drawdown", lambda d: {k: d.get(k) for k in ("version", "coverage", "counts", "n_measured", "summary", "quality")}),
    "buyback-engine": ("buyback-engine", lambda d: {k: d.get(k) for k in ("version", "coverage", "counts", "summary", "quality")}),
    "capex-pulse": ("capex-pulse", lambda d: {k: d.get(k) for k in ("version", "coverage", "counts", "summary", "quality")}),
    "revenue-acceleration": ("revenue-acceleration", lambda d: {k: d.get(k) for k in ("version", "coverage", "counts", "summary", "quality", "n_measured")}),
    "activist-13d": ("activist-13d", lambda d: {"version": d.get("version"), "stats": d.get("stats") or d.get("summary"), "not_scored": n(d.get("stakes_not_scored"))}),
    "bottleneck-boom": ("bottleneck-boom", lambda d: {"version": d.get("version"), "top": [(x.get("ticker"), x.get("rev_growth"), x.get("rev_growth_as_of")) for x in (d.get("companies") or d.get("top") or d.get("board") or [])[:6] if isinstance(x, dict)]}),
    "event-study": ("event-study", lambda d: {"version": d.get("version"), "from": d.get("price_history_from"), "events": {k: v.get("n_events") for k, v in (d.get("studies") or {}).items()}}),
    "live-pulse": ("live-pulse", lambda d: {"version": d.get("version"), "parts": d.get("components")}),
    "commodity-curves": ("commodity-curves", lambda d: {"version": d.get("version"), "gold_ytd": [(x.get("symbol") or x.get("ticker") or x.get("name"), x.get("ret_ytd")) for x in (d.get("etfs") or d.get("commodities") or [])[:4] if isinstance(x, dict)]}),
    "global-tide": ("global-tide", lambda d: {"version": d.get("version"), "vix": [(p.get("name"), p.get("value")) for p in (d.get("pillars") or d.get("components") or []) if isinstance(p, dict)][:10]}),
    "etf-census": ("etf-census", lambda d: {"version": d.get("version"), "splits": (d.get("splits_adjusted") or [])[:8]}),
    "crypto-etf-arb": ("crypto-etf-arb", lambda d: {"version": d.get("version"), "state": d.get("state"), "strength": d.get("signal_strength"), "withheld": n(d.get("withheld"))}),
    "forward-orders": ("forward-orders", lambda d: {k: d.get(k) for k in ("n_with_rpo", "n_scored", "n_not_scored", "contracts_left_out")}),
    "merger-arb": ("merger-arb", lambda d: {"version": d.get("version"), "deals": [(x.get("target") or x.get("ticker"), x.get("unaffected_date"), x.get("downside_to_unaffected_pct"), x.get("est_close_days")) for x in (d.get("deals") or [])[:40] if isinstance(x, dict) and x.get("tier") != "UNVERIFIED"]}),
    "theme-tier-classifier": ("theme-tiers", lambda d: {"excluded": d.get("excluded_tickers")}),
    "ka-metrics": ("ka-config", lambda d: {"names": [(m.get("id"), m.get("name")) for m in d.get("metrics") or [] if m.get("id") in ("WSHOSHO", "WDTGAL", "TOTCI")]}),
    "margin-lending": ("margin-lending", lambda d: {"credit": d.get("consumer_credit") or (d.get("series") or {}).get("consumer_credit") or list(d)[:20]}),
    "magic-formula": ("magic-formula", lambda d: {"version": d.get("version"), "converted": d.get("n_converted_currency"), "left_out": n(d.get("left_out_currency")), "top": [(x.get("ticker"), x.get("earnings_yield_pct"), x.get("reported_currency")) for x in (d.get("top_30") or [])[:10]]}),
    "starmine": ("starmine", lambda d: {"version": d.get("version"), "rows": [(x.get("ticker"), x.get("upgrades"), x.get("downgrades")) for x in (d.get("all") or d.get("top") or d.get("top_longs") or [])[:12] if isinstance(x, dict)]}),
}

with report("ops_16208_repaired_engines_run") as r:
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=920, retries={"max_attempts": 0}, max_pool_connections=16))
    s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=16))
    fails = []

    def read(key):
        raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

    def one(name):
        fn, (doc, pick) = "justhodl-" + name, ENGINES[name]
        t0 = time.time()
        try:
            commit = str(read("data/ops/releases/%s.json" % fn).get("commit") or "")
            resp = lam.invoke(FunctionName=fn, Payload=b"{}")
            out = resp["Payload"].read().decode()[:300]
            if resp.get("FunctionError"):
                return name, False, "stopped with an error: %s" % out
            head = s3.head_object(Bucket=BUCKET, Key="data/%s.json" % doc)
            fresh = head["LastModified"].timestamp() >= t0 - 5
            return name, fresh or doc == "ka-config", "commit %s, %d s, %s: %s" % (
                commit[:8], time.time() - t0, "new document" if fresh else "document not rewritten",
                json.dumps(pick(read("data/%s.json" % doc)), default=str)[:1300])
        except Exception as e:  # noqa: BLE001 - one engine's trouble must not hide the others
            return name, False, "%s: %s" % (type(e).__name__, str(e)[:250])

    with ThreadPoolExecutor(max_workers=6) as ex:
        for name, ok, text in ex.map(one, ENGINES):
            (r.ok if ok else r.fail)("%s: %s" % (name, text))
            if not ok:
                fails.append(name)
    r.kv(engines=len(ENGINES), failed=json.dumps(fails))
