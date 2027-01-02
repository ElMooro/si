"""ops 9600 - read-only: inputs for the opportunity finder (big-upside, small-downside bets).

Khalid, 2026-12-17 05:28 UTC: "Build all of them" (cheap options, historical analog odds, extremes, trend with a
volatility filter, carry, margin of safety, machine learning ensembles tested walk-forward).
Reads what the system already holds: the asset performance bank (177 assets, daily closes), the carry, smart money
and valuation documents, the CFTC bank's market index, and Cboe implied-volatility indexes from Yahoo. Prints shapes and
date spans only. Writes nothing public, nothing private. Exits 1 only if the bucket cannot be read.
"""
import gzip
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402

NAME = "ops_9600_opportunity_finder_inputs_probe"
BUCKET = "justhodl-dashboard-live"
UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124 Safari/537.36"}
VOL_IDX = ["^VIX", "^VXN", "^RVX", "^VXD", "^GVZ", "^OVX", "^VXEEM", "^VXSLV", "^EVZ", "^VXAPL", "^VXAZN", "^VXGOG",
           "^VXGS", "^VXIBM", "^VIX3M", "^VXFXI", "^VXEWZ", "^VXGDX", "^VXXLE", "^VVIX", "^VXTLT", "^SKEW", "^VIX9D"]
DOCS = ["data/carry-trade.json", "data/smart-money-reads.json", "data/smart-money-reads/history.json",
        "data/asset-performance.json", "data/asset-performance/history.json", "data/market-map.json",
        "data/stock-order.json", "data/sentiment.json", "data/fear-greed.json", "data/cot-desk.json",
        "data/equity-risk-premium.json", "data/damodaran.json", "data/gf-value.json", "data/eva.json",
        "data/cost-of-capital.json", "data/signal-halflife.json", "data/factor-book.json", "data/asset-picker.json",
        "data/opportunities.json", "data/dealer-gamma.json", "data/vol-surface.json", "data/options-bank.json",
        "data/put-call.json", "data/cboe-putcall.json"]
KEYWORDS = ["gf", "eva", "dcf", "intrinsic", "valuation", "fair", "damodaran", "option", "gamma", "vol", "put",
            "fear", "greed", "sentiment", "cot", "carry", "picker", "opportun", "halflife", "factor", "backtest", "aaii"]
CFTC_CODES = ["13874A", "209742", "239742", "088691", "084691", "085692", "076651", "075651", "067651", "023651",
              "002602", "001602", "005602", "083731", "073732", "080732", "033661", "057642", "043602", "020601",
              "097741", "099741", "096742", "092741", "090741", "232741", "095741", "102741", "098662", "133741",
              "146021", "044601", "042601"]


def shape(x, depth=0):
    if depth > 2:
        return type(x).__name__
    if isinstance(x, dict):
        return {k: shape(v, depth + 1) for k, v in list(x.items())[:25]}
    if isinstance(x, list):
        return ["len=%d" % len(x)] + ([shape(x[0], depth + 1)] if x else [])
    if isinstance(x, str):
        return x[:40]
    return x


def yahoo(sym):
    u = ("https://query1.finance.yahoo.com/v8/finance/chart/%s?period1=0&period2=%d&interval=1d"
         % (urllib.parse.quote(sym), int(time.time()) + 86400))
    try:
        j = json.loads(urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=60).read())
        r0 = (j.get("chart", {}).get("result") or [{}])[0]
        ts = r0.get("timestamp") or []
        cl = ((r0.get("indicators") or {}).get("quote") or [{}])[0].get("close") or []
        pts = [(t, c) for t, c in zip(ts, cl) if c is not None]
        if not pts:
            return sym, "no bars"
        f = time.strftime("%Y-%m-%d", time.gmtime(pts[0][0]))
        l = time.strftime("%Y-%m-%d", time.gmtime(pts[-1][0]))
        gaps = sorted(b[0] - a[0] for a, b in zip(pts[-300:], pts[-299:]))
        return sym, "%d bars %s..%s last=%.2f median gap %.1f d" % (len(pts), f, l, pts[-1][1], gaps[len(gaps) // 2] / 86400 if gaps else -1)
    except urllib.error.HTTPError as e:
        return sym, "HTTP %s" % e.code
    except Exception as e:  # noqa: BLE001
        return sym, str(e)[:80]


def main():
    import boto3
    s3 = boto3.client("s3")

    def get(key):
        try:
            b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        except Exception as e:  # noqa: BLE001
            return None, str(e)[:60]
        if b[:2] == b"\x1f\x8b":
            b = gzip.decompress(b)
        try:
            return json.loads(b), len(b)
        except ValueError:
            return None, "not json %d" % len(b)

    with report(NAME) as r:
        r.heading("Opportunity finder inputs")
        r.section("Asset performance bank")
        keys, tok = [], None
        while True:
            kw = {"Bucket": BUCKET, "Prefix": "asset-performance-bank/v2/"}
            if tok:
                kw["ContinuationToken"] = tok
            page = s3.list_objects_v2(**kw)
            keys += [o["Key"] for o in page.get("Contents") or []]
            if not page.get("IsTruncated"):
                break
            tok = page["NextContinuationToken"]
        r.log("bank files: %d" % len(keys))

        def one(k):
            doc, n = get(k)
            if not isinstance(doc, dict):
                return k, "unread %s" % n
            rows = doc.get("rows") or []
            if not rows:
                return k, "empty missing=%s" % doc.get("missing")
            return k, "%d rows %s..%s src=%s" % (len(rows), rows[0][0], rows[-1][0], doc.get("src"))
        with ThreadPoolExecutor(16) as ex:
            for k, msg in ex.map(one, keys):
                r.log("%s: %s" % (k.split("/")[-1].replace(".json.gz", ""), msg))

        r.section("Documents")
        for k in DOCS:
            doc, n = get(k)
            if doc is None:
                r.log("%s: %s" % (k, n))
                continue
            r.log("%s: %s bytes; shape %s" % (k, n, json.dumps(shape(doc))[:1500]))

        r.section("data/ keys with matching names")
        found, tok = [], None
        while True:
            kw = {"Bucket": BUCKET, "Prefix": "data/", "Delimiter": "/"}
            if tok:
                kw["ContinuationToken"] = tok
            page = s3.list_objects_v2(**kw)
            for o in page.get("Contents") or []:
                nm = o["Key"][5:].lower()
                if any(w in nm for w in KEYWORDS):
                    found.append("%s (%d)" % (o["Key"], o["Size"]))
            for p in page.get("CommonPrefixes") or []:
                nm = p["Prefix"][5:].lower()
                if any(w in nm for w in KEYWORDS):
                    found.append(p["Prefix"] + " (folder)")
            if not page.get("IsTruncated"):
                break
            tok = page["NextContinuationToken"]
        for f in found:
            r.log(f)

        r.section("CFTC bank markets")
        try:
            import cftc_bank_read as C
            m = C.Bank(s3, BUCKET).markets()
            r.log("markets shape: %s" % json.dumps(shape(m))[:600])
            rows = m.get("markets") if isinstance(m, dict) else m
            for code in CFTC_CODES:
                hit = [x for x in (rows or []) if isinstance(x, dict) and code in json.dumps(x)]
                r.log("%s: %s" % (code, json.dumps(hit[:2])[:400] if hit else "not found"))
        except Exception as e:  # noqa: BLE001
            r.log("cftc markets unread: %s" % str(e)[:120])

        r.section("Cboe implied volatility indexes (Yahoo)")
        with ThreadPoolExecutor(4) as ex:
            for sym, msg in ex.map(yahoo, VOL_IDX):
                r.log("%s: %s" % (sym, msg))
        r.ok("probe done")
    sys.exit(0)


if __name__ == "__main__":
    main()
