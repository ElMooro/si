"""ops 13200 - read-only: inputs for the one market regime decision (Khalid, 2026-12-19 17:48 UTC: "consolidate all my
engines to be able to come up with one unified decision that takes all the info from various engines and process them and
analyze them to come up with one single decision for ex: risk on , risk off, inflation, deflation etc").

Reads, changes nothing:
  * every regime, risk, cycle, liquidity, credit, crisis and fusion document other engines publish: size, top fields,
    as-of time, and every list inside that looks like a dated history (path, length, first and last date); the documents
    that carry a history are copied whole (under 3 MB each)
  * FRED (the system's key, fredgraph CSV as a fallback): growth, inflation, liquidity, credit, rates and dollar series
    since 1985
  * the warehouse copy of the ICE BofA spreads (FRED's API keeps only recent years of them) through the site's resolver

Writes aws/ops/reports/13200-regime-inputs.json.gz. Exits 1 only when neither the bucket nor FRED can be read.
"""
import csv
import gzip
import io
import json
import re
import sys
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402

NAME = "ops_13200_regime_verdict_inputs"
BUCKET = "justhodl-dashboard-live"
RESOLVER = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = {"User-Agent": "JustHodl-RegimeVerdict/1.0"}
FRED_IDS = [
    # inflation
    "CPIAUCSL", "CPILFESL", "PCEPILFE", "PPIACO", "DCOILWTICO", "T10YIE", "T5YIFR", "MICH", "PCOPPUSDM", "AHETPI",
    "GASREGW", "CUSR0000SAH1",
    # growth
    "INDPRO", "PAYEMS", "UNRATE", "ICSA", "PERMIT", "HOUST", "CFNAI", "RSAFS", "UMCSENT", "NEWORDER", "SAHMREALTIME",
    "USREC", "IPMAN", "TCU",
    # rates
    "T10Y3M", "T10Y2Y", "DGS10", "DGS2", "TB3MS", "DGS3MO", "DFF",
    # liquidity
    "NFCI", "ANFCI", "STLFSI4", "M2SL", "WALCL", "WTREGEN", "RRPONTSYD", "TOTRESNS", "BOGMBASE",
    # credit
    "BAA10Y", "AAA10Y", "DRTSCILM", "BAMLH0A0HYM2", "BAMLC0A0CM",
    # dollar and risk
    "DTWEXBGS", "DTWEXB", "VIXCLS", "VXVCLS",
]
WAREHOUSE_IDS = ["BAMLH0A0HYM2", "BAMLH0A3HYC", "BAMLC0A0CM", "BAMLC0A4CBBB", "BAMLH0A1HYBB"]
PEEK = [
    "data/quant-tools.json", "data/quant-tools/market.json", "data/quant-tools/timing.json",
    "data/quant-tools/history.json", "data/quant-tools/regime.json", "data/quant-tools/spx.json",
    "data/combined-score.json", "data/combined-score/history.json", "data/combined-score/trend.json",
    "data/signal-alerts.json", "data/earnings-growth.json", "data/earnings-growth/history.json",
    "data/beta-leaders.json", "data/beta-leaders/series.json", "data/pick-models.json",
    "data/crisis-composite.json", "data/crisis-composite-history.json", "data/crisis-score.json",
    "data/crisis-scorecard.json", "data/alarm-board.json", "data/defcon.json", "data/canary-warroom.json",
    "data/canary-grid.json", "data/crisis-canaries.json", "data/global-stress.json", "data/systemic-stress.json",
    "data/ciss-stress.json", "data/credit-stress.json", "data/stress-index.json", "data/eurodollar-stress.json",
    "data/plumbing-stress.json", "data/bank-stress.json",
    "data/regime.json", "data/macro-regime.json", "data/risk-regime.json", "data/regime-composite.json",
    "data/regime-composite-history.json", "data/cross-asset-regime.json", "data/regime-map.json",
    "data/regime-board.json", "data/regime-board/history.json", "data/vol-regime.json", "data/factor-regime.json",
    "data/regime-playbook.json", "data/regime-playbook-history.json", "data/regime-read.json",
    "data/global-business-cycle.json", "data/global-business-cycle-history.json",
    "data/global-business-cycle-composite-history.json", "data/us-cycle.json", "data/cycle/features.json",
    "data/cycle-clock.json", "data/global-recession.json", "data/industry-cycle.json",
    "data/macro-nowcast.json", "data/nowcast-desk.json", "data/macro-surprise.json", "data/surprise-index.json",
    "data/global-liquidity.json", "data/liquidity-flow.json", "data/liquidity-inflection.json",
    "data/liquidity-credit-engine.json", "data/fed-liquidity.json", "data/plumbing-gauges.json",
    "data/liquidity-reversal.json", "data/china-liquidity.json",
    "data/jh-fusion.json", "data/verdict.json", "data/engine-fusion.json",
    "data/dollar-desk.json", "data/equity-risk-premium.json", "data/bond-warroom.json", "data/carry-trade.json",
    "data/sentiment.json", "data/aaii-sentiment.json", "data/retail-sentiment.json",
    "data/sector-rotation.json", "data/systematic-flows.json", "data/risk-reward.json",
]
DATE_RE = re.compile(r"^(19|20)\d\d-\d\d(-\d\d)?")


def http(url, timeout=60, tries=3):
    last = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as r:
                return r.read()
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(2 + 3 * k)
    raise last


def fred(sid, key):
    if key:
        try:
            d = json.loads(http("https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(
                {"series_id": sid, "api_key": key, "file_type": "json", "observation_start": "1985-01-01"})))
            pts = []
            for o in d.get("observations", []):
                try:
                    pts.append([o["date"], float(o["value"])])
                except (TypeError, ValueError, KeyError):
                    pass
            if pts:
                return pts, "api"
        except Exception:  # noqa: BLE001
            pass
    try:
        raw = http("https://fred.stlouisfed.org/graph/fredgraph.csv?id=%s&cosd=1985-01-01" % sid)
        pts = []
        for r in list(csv.reader(io.StringIO(raw.decode("utf-8", "replace"))))[1:]:
            try:
                pts.append([r[0], float(r[1])])
            except (IndexError, ValueError):
                pass
        return pts, "csv"
    except Exception as e:  # noqa: BLE001
        return [], "fail:" + type(e).__name__


def warehouse(sid):
    try:
        d = json.loads(http(RESOLVER + "/series?id=" + urllib.parse.quote("FRED:" + sid), 90))
    except Exception as e:  # noqa: BLE001
        return [], "fail:" + type(e).__name__
    out = {}
    for o in d.get("obs") or []:
        try:
            if isinstance(o, (list, tuple)) and len(o) >= 2 and o[1] is not None:
                out[str(o[0])[:10]] = float(o[1])
        except (TypeError, ValueError):
            pass
    return sorted([k, v] for k, v in out.items()), "ok"


def first_date(x):
    if isinstance(x, str) and DATE_RE.match(x):
        return x[:10]
    if isinstance(x, (list, tuple)) and x and isinstance(x[0], str) and DATE_RE.match(x[0]):
        return x[0][:10]
    if isinstance(x, dict):
        for f in ("date", "d", "as_of", "month", "m", "t", "week", "day"):
            v = x.get(f)
            if isinstance(v, str) and DATE_RE.match(v):
                return v[:10]
    return None


def probe(doc, path="", out=None, depth=0):
    """every list (or date-keyed dict) inside doc that looks like a dated history."""
    if out is None:
        out = []
    if depth > 6 or len(out) > 60:
        return out
    if isinstance(doc, list):
        if len(doc) >= 12:
            a, b = first_date(doc[0]), first_date(doc[-1])
            if a and b:
                out.append({"path": path or "/", "n": len(doc), "first": a, "last": b,
                            "sample": json.dumps(doc[-1], default=str)[:300]})
                return out
        for i, v in enumerate(doc[:3]):
            probe(v, "%s[%d]" % (path, i), out, depth + 1)
    elif isinstance(doc, dict):
        ks = list(doc.keys())
        dk = [k for k in ks if isinstance(k, str) and DATE_RE.match(k)]
        if len(dk) >= 12:
            dk.sort()
            out.append({"path": path or "/", "n": len(dk), "first": dk[0][:10], "last": dk[-1][:10],
                        "sample": json.dumps(doc[dk[-1]], default=str)[:300], "date_keyed": True})
            return out
        for k in ks[:80]:
            probe(doc[k], path + "/" + str(k), out, depth + 1)
    return out


def main():
    import boto3
    s3 = boto3.client("s3")
    try:
        from managed_secret import managed_secret
        key = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",)) or ""
    except Exception:  # noqa: BLE001
        key = ""
    out = {"peek": {}, "docs": {}, "fred": {}, "warehouse": {}, "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    with report(NAME) as r:
        r.heading("Regime decision inputs: engine documents, histories, FRED and warehouse series")

        def one(k):
            try:
                o = s3.get_object(Bucket=BUCKET, Key=k)
                raw = o["Body"].read()
                if raw[:2] == b"\x1f\x8b":
                    raw = gzip.decompress(raw)
                doc = json.loads(raw)
                info = {"bytes": len(raw), "modified": o["LastModified"].isoformat()}
                if isinstance(doc, dict):
                    info["keys"] = sorted(doc.keys())[:80]
                    info["as_of"] = doc.get("generated_at") or doc.get("as_of") or doc.get("updated_at") or doc.get("at")
                    info["head"] = {f: json.dumps(doc.get(f), default=str)[:1200] for f in list(doc.keys())[:25]
                                    if not isinstance(doc.get(f), list) or len(doc.get(f)) < 50}
                info["histories"] = probe(doc)
                keep = doc if (info["histories"] and len(raw) < 3_000_000) else None
                return k, info, keep
            except Exception as e:  # noqa: BLE001
                return k, {"error": type(e).__name__ + ": " + str(e)[:120]}, None
        with ThreadPoolExecutor(max_workers=12) as ex:
            for k, info, keep in ex.map(one, PEEK):
                out["peek"][k] = info
                if keep is not None:
                    out["docs"][k] = keep
        ok = [k for k, v in out["peek"].items() if "error" not in v]
        r.kv(docs_read=len(ok), docs_missing=len(PEEK) - len(ok), docs_with_history=len(out["docs"]))
        for k in PEEK:
            v = out["peek"][k]
            if "error" in v:
                r.log("%s: %s" % (k, v["error"][:80]))
            else:
                h = "; ".join("%s n=%d %s..%s" % (x["path"][:40], x["n"], x["first"], x["last"]) for x in v["histories"][:4])
                r.log("%s: %d bytes, as_of %s | %s" % (k, v["bytes"], str(v.get("as_of"))[:19], h[:300]))

        def f1(sid):
            pts, how = fred(sid, key)
            return sid, pts, how
        with ThreadPoolExecutor(max_workers=6) as ex:
            for sid, pts, how in ex.map(f1, FRED_IDS):
                out["fred"][sid] = pts
                r.log("FRED %s: %d obs (%s) %s..%s" % (sid, len(pts), how, pts[0][0] if pts else "-", pts[-1][0] if pts else "-"))
        for sid in WAREHOUSE_IDS:
            pts, how = warehouse(sid)
            out["warehouse"][sid] = pts
            r.log("warehouse %s: %d obs (%s) %s..%s" % (sid, len(pts), how, pts[0][0] if pts else "-", pts[-1][0] if pts else "-"))
        dest = ROOT / "aws" / "ops" / "reports" / "13200-regime-inputs.json.gz"
        dest.write_bytes(gzip.compress(json.dumps(out, separators=(",", ":"), default=str).encode()))
        r.kv(written=str(dest.relative_to(ROOT)), size_mb=round(dest.stat().st_size / 1e6, 2))
        if not ok and not any(out["fred"].values()):
            sys.exit(1)


if __name__ == "__main__":
    main()
