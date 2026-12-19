"""ops 12600 - read-only: inputs for the S&P 500 earnings growth desk (Khalid, 2026-12-19 15:37 UTC: "Add an icon under go
that tracks different companies sp500 earnings growth or flat or dump. Also add a historical chart for also add there
whatever tools hedge funds and institutional investors use to track that", then "Also add Dxy as indicator").

Reads, changes nothing:
  * the earnings season engine's private bank (earnings-season-bank/earn/<T>.json.gz: reported and estimated EPS and
    revenue per company since the 1990s, current and former S&P 500 members) and its former-member sectors file
  * data/earnings-season.json (current members' names and sectors) and the bucket keys of the earnings and revision
    documents other engines publish (size and top-level fields only)
  * FMP (the system's key): today's S&P 500 list and its change history, to rebuild members on any past day
  * FRED (the system's key): the six H.10 dollar legs of the ICE dollar index plus the German mark before the euro,
    the 10-year yield, the 3-month bill, corporate profits after tax and GDP, the Fed broad dollar

Writes aws/ops/reports/12600-earnings-growth-inputs.json.gz. Exits 1 only when the bank cannot be read.
"""
import gzip
import json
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

NAME = "ops_12600_earnings_growth_inputs"
BUCKET = "justhodl-dashboard-live"
UA = {"User-Agent": "JustHodl-EarningsGrowth/1.0"}
FRED_IDS = ["DEXUSEU", "DEXJPUS", "DEXUSUK", "DEXCAUS", "DEXSDUS", "DEXSZUS", "DEXGEUS", "DGS10", "TB3MS",
            "CP", "A053RC1Q027SBEA", "GDP", "DTWEXBGS", "DTWEXB"]
PEEK = ["data/earnings-season.json", "data/earnings-beats.json", "data/sector-earnings-diffusion.json",
        "data/eps-revision-velocity.json", "data/estimate-revisions.json", "data/quant-tools/spx.json",
        "data/combined-score/earnings.json", "data/earnings.json", "data/dollar-desk.json"]


def http_json(url, timeout=45, tries=3):
    last = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as r:
                return json.loads(r.read())
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(2 + 3 * k)
    raise last


def get(s3, key):
    raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return json.loads(raw), len(raw)


def main():
    import boto3
    from managed_secret import managed_secret
    s3 = boto3.client("s3")
    fmp = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",)) or ""
    fred = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",)) or ""
    out = {"earn": {}, "sectors": {}, "members": [], "changes": [], "fred": {}, "peek": {}}
    with report(NAME) as r:
        r.heading("Earnings growth desk inputs: earnings bank, S&P 500 list, FRED dollar legs")
        keys = []
        tok = None
        while True:
            kw = {"Bucket": BUCKET, "Prefix": "earnings-season-bank/earn/", "MaxKeys": 1000}
            if tok:
                kw["ContinuationToken"] = tok
            page = s3.list_objects_v2(**kw)
            keys += [o["Key"] for o in page.get("Contents", [])]
            if not page.get("IsTruncated"):
                break
            tok = page.get("NextContinuationToken")
        r.kv(bank_files=len(keys))

        def one(k):
            try:
                doc, _ = get(s3, k)
                rows = [[x.get("date"), x.get("epsActual"), x.get("epsEstimated"), x.get("revenueActual"), x.get("revenueEstimated")]
                        for x in doc.get("rows") or [] if isinstance(x, dict) and x.get("date")]
                return doc.get("t") or k.rsplit("/", 1)[-1][:-8], rows, doc.get("at")
            except Exception:  # noqa: BLE001
                return None, None, None
        ats = {}
        with ThreadPoolExecutor(max_workers=16) as ex:
            for t, rows, at in ex.map(one, keys):
                if t and rows:
                    out["earn"][t] = sorted(rows, key=lambda x: x[0])
                    ats[(at or "")[:10]] = ats.get((at or "")[:10], 0) + 1
        r.kv(tickers_with_rows=len(out["earn"]), bank_at=json.dumps(dict(sorted(ats.items())[-8:])))
        try:
            out["sectors"], _ = get(s3, "earnings-season-bank/sectors.json.gz")
        except Exception as e:  # noqa: BLE001
            r.log("sectors not read: %s" % type(e).__name__)
        for k in PEEK:
            try:
                doc, n = get(s3, k)
                info = {"bytes": n, "keys": sorted(doc.keys())[:60] if isinstance(doc, dict) else type(doc).__name__}
                if k == "data/earnings-season.json":
                    info["companies"] = [{f: c.get(f) for f in ("t", "name", "sector", "mc", "rank")} for c in doc.get("companies") or []]
                    info["seasons"] = doc.get("seasons")
                    info["generated_at"] = doc.get("generated_at")
                elif isinstance(doc, dict):
                    info["generated_at"] = doc.get("generated_at") or doc.get("as_of") or doc.get("at")
                    for f in ("history", "series", "sectors", "summary"):
                        v = doc.get(f)
                        if v is not None:
                            info[f + "_head"] = json.dumps(v, default=str)[:1500]
                out["peek"][k] = info
            except Exception as e:  # noqa: BLE001
                out["peek"][k] = {"error": type(e).__name__}
        r.kv(peeked=json.dumps({k: v.get("bytes", v.get("error")) for k, v in out["peek"].items()}))
        if fmp:
            try:
                cons = http_json("https://financialmodelingprep.com/stable/sp500-constituent?apikey=" + fmp)
                out["members"] = [{"t": x.get("symbol"), "name": x.get("name"), "sector": x.get("sector"),
                                   "sub": x.get("subSector"), "added": x.get("dateFirstAdded")} for x in cons if isinstance(x, dict)]
                hist = http_json("https://financialmodelingprep.com/stable/historical-sp500-constituent?apikey=" + fmp)
                out["changes"] = [{"date": x.get("date"), "addedTicker": x.get("addedTicker"), "removedTicker": x.get("removedTicker"),
                                   "addedSecurity": x.get("addedSecurity"), "removedSecurity": x.get("removedSecurity")}
                                  for x in hist if isinstance(x, dict)]
            except Exception as e:  # noqa: BLE001
                r.log("FMP list not read: %s" % type(e).__name__)
        r.kv(members=len(out["members"]), changes=len(out["changes"]))
        if fred:
            def fr(sid):
                try:
                    d = http_json("https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(
                        {"series_id": sid, "api_key": fred, "file_type": "json", "observation_start": "1970-01-01"}))
                except Exception:  # noqa: BLE001
                    return sid, []
                rows = []
                for o in d.get("observations") or []:
                    try:
                        rows.append([o["date"], float(o["value"])])
                    except (KeyError, TypeError, ValueError):
                        continue
                return sid, rows
            with ThreadPoolExecutor(max_workers=4) as ex:
                for sid, rows in ex.map(fr, FRED_IDS):
                    out["fred"][sid] = rows
        r.kv(fred=json.dumps({k: [len(v), v[0][0] if v else None, v[-1][0] if v else None] for k, v in out["fred"].items()}))
        (ROOT / "aws" / "ops" / "reports" / "12600-earnings-growth-inputs.json.gz").write_bytes(
            gzip.compress(json.dumps(out, separators=(",", ":"), default=str).encode(), 9))
        if not out["earn"]:
            r.fail("earnings bank not read")
            sys.exit(1)
        r.ok("bank %d tickers, %d members, %d changes, %d FRED series" % (len(out["earn"]), len(out["members"]),
                                                                          len(out["changes"]), len(out["fred"])))
    sys.exit(0)


if __name__ == "__main__":
    main()
