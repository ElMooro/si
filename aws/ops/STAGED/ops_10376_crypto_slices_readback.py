"""ops 10376 - READ-ONLY.  After symdir free_lanes 2.9 is deployed: read the six crypto market slices
(CRYPTOCAP:OTHERS, TOTALE50, TOTALE100 and their .D shares) back through JustHodl's series service and set them
beside TradingView's current values.  Waits for the deployed code to carry 2.9."""
import io
import json
import pathlib
import re
import sys
import time
import urllib.parse
import urllib.request
import zipfile

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
IDS = ["CRYPTOCAP:OTHERS", "CRYPTOCAP:OTHERS.D", "CRYPTOCAP:TOTALE50", "CRYPTOCAP:TOTALE50.D", "CRYPTOCAP:TOTALE100", "CRYPTOCAP:TOTALE100.D"]
UA = {"User-Agent": "Mozilla/5.0 (JustHodl ops)"}


def main():
    import boto3
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1")
    with report("ops_10376_crypto_slices_readback") as r:
        ok = False
        for _ in range(45):
            try:
                z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(lam.get_function(FunctionName="justhodl-symdir")["Code"]["Location"], timeout=120).read()))
                if re.search(rb"free-lanes\.v2\.(9|1[0-9])", next((z.read(n) for n in z.namelist() if n.endswith("free_lanes.py")), b"")):
                    ok = True
                    break
            except Exception as ex:  # noqa: BLE001
                r.log("check failed: %r" % ex)
            time.sleep(60)
        r.kv(free_lanes_2_9_deployed=ok)
        body = json.dumps({"symbols": {"tickers": IDS, "query": {"types": []}}, "columns": ["close"]}).encode()
        req = urllib.request.Request("https://scanner.tradingview.com/crypto/scan", data=body, headers=dict(UA, **{
            "Origin": "https://www.tradingview.com", "Referer": "https://www.tradingview.com/", "Content-Type": "application/json"}))
        tv = {}
        try:
            with urllib.request.urlopen(req, timeout=60) as h:
                tv = {row["s"]: row["d"][0] for row in json.loads(h.read()).get("data") or []}
        except Exception as ex:  # noqa: BLE001
            r.log("tv scan: %r" % ex)
        answered = 0
        for i in IDS:
            try:
                with urllib.request.urlopen(urllib.request.Request(PROXY + "/series?id=" + urllib.parse.quote(i, safe="") + "&nocache=%d" % time.time(), headers=UA), timeout=120) as h:
                    d = json.loads(h.read())
                rows = d.get("ohlc") or []
                last = rows[-1][4] if rows else None
                gap = (last / tv[i] - 1) * 100 if last and tv.get(i) else None
                answered += 1 if len(rows) >= 20 and d.get("id") == i else 0
                r.log("%-22s rows=%d %s..%s last=%s tv=%s gap=%s%% src=%s" % (i, len(rows), rows[0][0] if rows else "", rows[-1][0] if rows else "",
                                                                       last, tv.get(i), None if gap is None else round(gap, 1), str(d.get("source"))[:60]))
            except Exception as ex:  # noqa: BLE001
                r.log("%s: %r" % (i, ex))
        r.kv(answering=answered)
        r.ok("%d of 6 crypto slices answer" % answered)


if __name__ == "__main__":
    main()
