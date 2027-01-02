"""ops 11400 - read-only: inputs for the hedge fund picking models study (Khalid, 2026-12-19: "Next batch is hedge funds
and institutional investors tools to pick up stock and etfs and different asset classes").

Reads what the system already banks (no paid source is called except two FMP S&P 500 list calls the asset picker makes daily):
  * asset-picker-bank/{pm,mc,fs}/<T>.json.gz  monthly dividend-adjusted closes + 252-day vol, month-end market values,
    yearly statements with the first day each was usable (every S&P 500 member since 1996, former members included)
  * FMP sp500-constituent + historical-sp500-constituent (point-in-time membership)
  * earnings-season-bank/sectors.json.gz (sector by ticker)
  * risk-engine-bank/v1 and asset-performance-bank/v2: month-end closes of every banked fund, index, metal, coin
  * FRED (data proxy): OECD 10-year and 3-month rates and consumer price inflation by country, US bill rate
  * the asset picker's own published record (data/asset-picker.json, data/asset-picker/record.json) to compare against

Writes aws/ops/reports/11400-pick-stocks.json.gz and 11400-pick-assets.json.gz for the study in the task notes.
Changes nothing in the account. Exits 1 only when nothing could be read.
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

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402

NAME = "ops_11400_pick_models_inputs"
BUCKET = "justhodl-dashboard-live"
PX = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124 Safari/537.36"}
CC = ["US", "DE", "GB", "JP", "CA", "AU", "FR", "IT", "ES", "NL", "SE", "CH", "NZ", "NO", "DK", "BE", "AT", "KR", "IE", "PT"]


def get(u, timeout=90):
    try:
        resp = urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=timeout)
        return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:2000]
    except Exception as e:  # noqa: BLE001
        return 0, str(e).encode()


def s3_json(client, key):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception as e:  # noqa: BLE001
        return None, type(e).__name__
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    try:
        return json.loads(raw), "ok"
    except Exception as e:  # noqa: BLE001
        return None, "json %s" % type(e).__name__


def list_keys(client, prefix):
    keys, tok = [], None
    while True:
        kw = {"Bucket": BUCKET, "Prefix": prefix, "MaxKeys": 1000}
        if tok:
            kw["ContinuationToken"] = tok
        res = client.list_objects_v2(**kw)
        keys += [o["Key"] for o in res.get("Contents") or []]
        if not res.get("IsTruncated"):
            return keys
        tok = res.get("NextContinuationToken")


def month_end_rows(rows):
    """[[YYYY-MM, last close]] from daily [[date, close]]."""
    last = {}
    for r in rows:
        try:
            d, c = str(r[0])[:10], float(r[1])
        except (TypeError, ValueError, IndexError):
            continue
        if c > 0 and len(d) == 10:
            last[d[:7]] = [d, float("%.6g" % c)]
    return [last[k] for k in sorted(last)]


def fred(series):
    for attempt in range(3):
        st, body = get(PX + "/fred?series=%s&obs=20000" % series)
        if st == 200:
            try:
                bars = json.loads(body.decode("utf-8", "replace")).get("bars") or []
                return [[b["date"], b["value"]] for b in bars if b.get("date") and isinstance(b.get("value"), (int, float))], st
            except Exception:  # noqa: BLE001
                return [], "parse"
        time.sleep(2 + attempt * 3)
    return [], st


def main():
    client = boto3.client("s3")
    stocks = {"pm": {}, "mc": {}, "fs": {}}
    assets = {"risk": {}, "ap": {}, "fred": {}}
    with report(NAME) as r:
        r.heading("Picking models study inputs")
        # ---- membership
        try:
            from managed_secret import managed_secret
            fk = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
        except Exception as e:  # noqa: BLE001
            fk = None
            r.log("FMP key: %s" % type(e).__name__)
        for path in ("sp500-constituent", "historical-sp500-constituent"):
            if not fk:
                break
            st, body = get("https://financialmodelingprep.com/stable/%s?apikey=%s" % (path, fk))
            try:
                stocks[path] = json.loads(body)
            except Exception:  # noqa: BLE001
                stocks[path] = []
            r.log("FMP %s: HTTP %s, %d rows" % (path, st, len(stocks[path]) if isinstance(stocks[path], list) else -1))
        sec, st = s3_json(client, "earnings-season-bank/sectors.json.gz")
        stocks["sectors"] = sec if isinstance(sec, dict) else {}
        r.log("sectors: %s" % st)
        # ---- asset picker bank
        for kind in ("pm", "mc", "fs"):
            keys = [k for k in list_keys(client, "asset-picker-bank/%s/" % kind) if k.endswith(".json.gz")]
            r.log("asset-picker-bank/%s: %d files" % (kind, len(keys)))

            def one(k):
                doc, _ = s3_json(client, k)
                return k, doc
            with ThreadPoolExecutor(32) as ex:
                for k, doc in ex.map(one, keys):
                    if not isinstance(doc, dict):
                        continue
                    t = urllib.parse.unquote(k.rsplit("/", 1)[1][:-8])
                    if kind == "pm":
                        stocks["pm"][t] = {"m": doc.get("m") or [], "first": doc.get("first_day"), "last": doc.get("last_day"),
                                           "dead": bool(doc.get("dead"))}
                    elif kind == "mc":
                        stocks["mc"][t] = [[x[0], float("%.5g" % x[1])] for x in doc.get("m") or [] if x and x[1]]
                    else:
                        stocks["fs"][t] = doc.get("years") or []
        # ---- asset picker's own record
        for key in ("data/asset-picker.json", "data/asset-picker/record.json"):
            doc, st = s3_json(client, key)
            stocks[key] = doc
            r.log("%s: %s" % (key, st))
        # ---- fund / index / metal / coin month-end closes
        for prefix, slot in (("risk-engine-bank/v1/", "risk"), ("asset-performance-bank/v2/", "ap")):
            keys = [k for k in list_keys(client, prefix) if k.endswith(".json.gz")]

            def one(k):
                doc, _ = s3_json(client, k)
                return k, doc
            with ThreadPoolExecutor(32) as ex:
                for k, doc in ex.map(one, keys):
                    rows = month_end_rows((doc or {}).get("rows") or [])
                    if len(rows) >= 24:
                        assets[slot][urllib.parse.unquote(k[len(prefix):-8])] = rows
            r.log("%s: %d files, %d with 24+ months" % (prefix, len(keys), len(assets[slot])))
        # ---- FRED: OECD bond yields, short rates, inflation; US bills
        series = ["DTB3", "TB3MS", "GS10", "CPIAUCSL", "BAA", "AAA"]
        for c in CC:
            series += ["IRLTLT01%sM156N" % c, "IR3TIB01%sM156N" % c, "CPALTT01%sM659N" % c]
        for s in series:
            rows, st = fred(s)
            if rows:
                assets["fred"][s] = rows
            r.log("FRED %s: %s, %d rows %s..%s" % (s, st, len(rows), rows[0][0] if rows else "", rows[-1][0] if rows else ""))
            time.sleep(0.3)
        out = ROOT / "aws" / "ops" / "reports"
        b1 = gzip.compress(json.dumps(stocks, separators=(",", ":")).encode(), 9)
        b2 = gzip.compress(json.dumps(assets, separators=(",", ":")).encode(), 9)
        (out / "11400-pick-stocks.json.gz").write_bytes(b1)
        (out / "11400-pick-assets.json.gz").write_bytes(b2)
        r.kv(pm=len(stocks["pm"]), mc=len(stocks["mc"]), fs=len(stocks["fs"]), risk=len(assets["risk"]), ap=len(assets["ap"]),
             fred=len(assets["fred"]), stocks_bytes=len(b1), assets_bytes=len(b2))
        if not stocks["pm"]:
            r.fail("asset-picker-bank could not be read")
            sys.exit(1)
        r.ok("inputs written to aws/ops/reports/11400-pick-*.json.gz")
    sys.exit(0)


if __name__ == "__main__":
    main()
