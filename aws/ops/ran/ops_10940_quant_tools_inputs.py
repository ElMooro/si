"""ops 10940 - read-only: inputs for the eight hedge fund math tools study (Khalid, 2026-12-19: "Test and add all 8" -
time-series momentum, volatility targeting, GARCH, market regimes, Hurst exponent, carry across assets, Kalman trend,
conditional value at risk).

Reads what the system already banks (nothing is fetched from paid sources):
  * risk-engine-bank/v1/<SYM>.json.gz   FMP dividend-adjusted daily closes (funds, coins)
  * asset-performance-bank/v2/<SYM>.json.gz   FMP daily closes (metals, oil, world indexes, dollar index)
  * data/carry-trade/_cache.json.gz     FRED H.10 exchange rates + OECD short rates by currency (carry trade engine)
  * FRED through the data proxy's /fred route: bills, Treasury yields, ICE BofA total return indexes, VIX, spreads

Writes aws/ops/reports/10940-quant-inputs.json.gz (date/value columns, rounded) for the study in the task notes.
Changes nothing in the account. Exits 1 only when nothing could be read.
"""
import gzip
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_10940_quant_tools_inputs"
BUCKET = "justhodl-dashboard-live"
PX = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124 Safari/537.36"}

RISK_BANK = ["SPY", "QQQ", "IWM", "MDY", "DIA", "EFA", "EEM", "EWJ", "FXI", "VT", "TLT", "IEF", "SHY", "BIL", "AGG", "TIP",
             "LQD", "HYG", "EMB", "GLD", "SLV", "USO", "DBC", "UUP", "VNQ", "XLK", "XLF", "XLV", "XLY", "XLI", "XLP", "XLE",
             "XLU", "XLB", "SMH", "KRE", "BTCUSD", "ETHUSD"]
AP_BANK = ["^GSPC", "^NDX", "^RUT", "^DJI", "GCUSD", "SIUSD", "HGUSD", "CLUSD", "BZUSD", "NGUSD", "PLUSD", "DX-Y.NYB",
           "^N225", "^FTSE", "^GDAXI", "^FCHI", "^HSI", "^GSPTSE", "^AXJO", "^BVSP", "^MXX", "^KS11", "^SSMI"]
FRED = ["DTB3", "DGS3MO", "DGS1", "DGS2", "DGS5", "DGS10", "DGS30", "T10Y3M", "T10Y2Y", "VIXCLS", "BAMLH0A0HYM2",
        "BAMLC0A0CM", "BAMLCC0A0CMTRIV", "BAMLHYH0A0HYM2TRIV", "BAMLEMCBPITRIV", "DCOILWTICO", "DTWEXBGS", "USREC",
        "NFCI", "DFF", "TEDRATE", "DEXJPUS", "DEXUSEU", "DEXUSUK", "DEXSZUS", "DEXCAUS", "DEXUSAL"]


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


def rows_of(doc):
    out = []
    for r in (doc or {}).get("rows") or []:
        try:
            d, c = r[0], float(r[1])
        except (TypeError, ValueError, IndexError):
            continue
        if isinstance(d, str) and c > 0:
            out.append([d[:10], float("%.6g" % c)])
    return sorted({r[0]: r for r in out}.values())


def main():
    out = {"bank": {}, "ap": {}, "fred": {}, "carry": {}}
    client = boto3.client("s3")
    with report(NAME) as r:
        r.heading("Quant tools study inputs (banks already in the system + FRED)")
        for s in RISK_BANK:
            doc, st = s3_json(client, "risk-engine-bank/v1/%s.json.gz" % urllib.parse.quote(s, safe=""))
            rows = rows_of(doc)
            if rows:
                out["bank"][s] = rows
            r.log("risk bank %s: %s, %d rows %s..%s" % (s, st, len(rows), rows[0][0] if rows else "", rows[-1][0] if rows else ""))
        for s in AP_BANK:
            doc, st = s3_json(client, "asset-performance-bank/v2/%s.json.gz" % urllib.parse.quote(s, safe=""))
            rows = rows_of(doc)
            if rows:
                out["ap"][s] = rows
            r.log("asset bank %s: %s, %d rows %s..%s" % (s, st, len(rows), rows[0][0] if rows else "", rows[-1][0] if rows else ""))
        cache, st = s3_json(client, "data/carry-trade/_cache.json.gz")
        if isinstance(cache, dict):
            r.log("carry cache keys: %s" % ", ".join(sorted(cache.keys())[:30]))
            inputs = cache.get("inputs") or {}
            r.log("carry cache inputs: %d (%s)" % (len(inputs), ", ".join(sorted(inputs.keys())[:80])))
            for k, v in inputs.items():
                pts = v.get("pts") if isinstance(v, dict) else v
                if isinstance(pts, list) and pts and isinstance(pts[0], (list, tuple)):
                    out["carry"][k] = [[p[0], p[1]] for p in pts if isinstance(p, (list, tuple)) and len(p) >= 2]
                elif isinstance(v, dict):
                    out["carry"][k] = {kk: vv for kk, vv in v.items() if kk != "pts"}
        else:
            r.log("carry cache: %s" % st)
        for s in FRED:
            st, body = 0, b""
            for attempt in range(3):
                st, body = get(PX + "/fred?series=%s&obs=20000" % s)
                if st == 200:
                    break
                time.sleep(2 + attempt * 3)
            n, first, last = 0, "", ""
            if st == 200:
                try:
                    bars = json.loads(body.decode("utf-8", "replace")).get("bars") or []
                    rows = [[b["date"], b["value"]] for b in bars if b.get("date") and isinstance(b.get("value"), (int, float))]
                    out["fred"][s] = rows
                    n = len(rows)
                    if rows:
                        first, last = rows[0][0], rows[-1][0]
                except Exception as e:  # noqa: BLE001
                    r.log("%s: parse error %s" % (s, e))
            r.log("FRED %s: HTTP %s, %d rows %s..%s" % (s, st, n, first, last))
            time.sleep(0.3)
        dest = ROOT / "aws" / "ops" / "reports" / "10940-quant-inputs.json.gz"
        blob = gzip.compress(json.dumps({"note": "Inputs for the quant tools study, read %s." % time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime()),
                                         **out}, separators=(",", ":")).encode(), 9)
        dest.write_bytes(blob)
        r.kv(bank=len(out["bank"]), asset_bank=len(out["ap"]), fred=len(out["fred"]), carry=len(out["carry"]), bytes=len(blob))
        if not (out["bank"] or out["ap"] or out["fred"]):
            r.fail("nothing could be read")
            sys.exit(1)
        r.ok("inputs written to aws/ops/reports/10940-quant-inputs.json.gz")
    sys.exit(0)


if __name__ == "__main__":
    main()
