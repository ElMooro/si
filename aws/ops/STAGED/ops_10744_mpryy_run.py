"""ops 10744 (watchlist task) - waits for watchlist data 3.38.0 to be deployed, starts one run, waits for its output, then reads
every "Manufacturing Production YoY" row back beside TradingView's own value. Prints no keys."""
import gzip
import io
import json
import pathlib
import sys
import time
import urllib.request
import zipfile

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"


def tv(ids):
    out = {}
    body = json.dumps({"symbols": {"tickers": ["ECONOMICS:" + x for x in ids], "query": {"types": []}}, "columns": ["close", "description"]}).encode()
    req = urllib.request.Request("https://scanner.tradingview.com/economics2/scan", data=body, headers={
        "Origin": "https://www.tradingview.com", "Referer": "https://www.tradingview.com/", "Content-Type": "application/json", "User-Agent": "Mozilla/5.0"})
    try:
        with urllib.request.urlopen(req, timeout=40) as resp:
            for row in json.loads(resp.read()).get("data") or []:
                out[row["s"].split(":", 1)[1]] = row["d"]
    except Exception as e:  # noqa: BLE001
        print("scanner", e)
    return out


def main():
    import boto3
    from ops_report import report
    lam, s3 = boto3.client("lambda", region_name="us-east-1"), boto3.client("s3")
    with report("ops_10744_mpryy_run") as r:
        t0 = time.time()
        ready = False
        while time.time() - t0 < 1500:
            f = lam.get_function(FunctionName="justhodl-tradingview")
            code = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(f["Code"]["Location"], timeout=60).read()))
            ready = b"v3.38.0" in code.read("lambda_function.py") and b"OECD_MANUFACTURING" in code.read("yearly_rows.py") and f["Configuration"].get("LastUpdateStatus") == "Successful"
            if ready:
                break
            time.sleep(30)
        if not ready:
            r.fail("3.38.0 not deployed in time")
            sys.exit(1)
        r.log("deployed after %.0fs; starting a run" % (time.time() - t0))
        lam.invoke(FunctionName="justhodl-tradingview", InvocationType="Event", Payload=b"{}")
        t1 = time.time()
        v = None
        while time.time() - t1 < 1500:
            time.sleep(60)
            b = s3.get_object(Bucket=B, Key="data/tradingview.json")["Body"].read()
            v = json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
            if "3.38.0" in str(v.get("version")) or "v3.38.0" in str(v.get("marker")):
                break
        if not v or "3.38.0" not in (str(v.get("version")) + str(v.get("marker"))):
            r.fail("no 3.38.0 output yet")
            sys.exit(1)
        rows = [x for x in v.get("symbols") or [] if str(x.get("symbol", "")).replace("ECONOMICS:", "").endswith("MPRYY")]
        t = tv(sorted({str(x["symbol"]).replace("ECONOMICS:", "") for x in rows}))
        live = price = 0
        for x in sorted(rows, key=lambda z: str(z.get("symbol"))):
            s = str(x["symbol"]).replace("ECONOMICS:", "")
            d = t.get(s) or [None, None]
            if isinstance(x.get("value"), (int, float)):
                live += 1
            if "producer" in str(x.get("definition") or "").lower() or "ppi" in str(x.get("source") or "").lower():
                price += 1
            r.log("MPR|%s|tv %s|vault %s %s %s|%s|%s" % (s, d[0], x.get("value"), x.get("observation_date"), x.get("status"), x.get("source"), str(x.get("definition") or "")[:80]))
        r.kv(rows=len(rows), with_value=live, still_prices=price)
        (r.ok if price == 0 else r.fail)("%d manufacturing production rows, %d with a value, %d still producer prices" % (len(rows), live, price))


if __name__ == "__main__":
    main()
