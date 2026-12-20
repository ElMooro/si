"""ops 10391 (watchlist mapping task, read only): after symdir free_lanes 2.10, read back the TradingView breadth codes
that are other spellings of the exchange breadth engine's counts (named by TradingView's symbol search, ops 10381), and
put each beside TradingView's own close where its scanner gives one."""
import json
import pathlib
import re
import sys
import time
import urllib.parse
import urllib.request
import io
import zipfile

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = {"User-Agent": "Mozilla/5.0 (JustHodl research; +https://justhodl.ai)"}
IDS = ["INDEX:%s%s" % (p, s) for p in ("N", "Q", "A") for s in ("SHU", "SHD", "SHF", "SHR", "VLU", "VLD", "VLR")] + \
      ["INDEX:AVRN", "INDEX:AVRQ", "INDEX:AVRA", "USI:ADV", "USI:DECL", "USI:ADD", "USI:ISSUQ", "USI:ADVDECV.US", "USI:VOLDA",
       "USI:TRIN.NY", "USI:TRIN.NQ"]


def get(u, data=None, headers=None, timeout=70):
    with urllib.request.urlopen(urllib.request.Request(u, data=data, headers=dict(UA, **(headers or {}))), timeout=timeout) as h:
        return h.read()


def main():
    import boto3
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1")
    for _ in range(45):
        try:
            url = lam.get_function(FunctionName="justhodl-symdir")["Code"]["Location"]
            z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(url, timeout=120).read()))
            src = next((z.read(n) for n in z.namelist() if n.endswith("free_lanes.py")), b"")
            if re.search(rb'free-lanes\.v2\.(10|1[1-9])', src):
                break
        except Exception as ex:  # noqa: BLE001
            print("check failed: %r" % ex)
        time.sleep(60)
    time.sleep(30)
    with report("ops_10391_breadth_synonyms_readback") as r:
        tv = {}
        body = json.dumps({"symbols": {"tickers": IDS, "query": {"types": []}}, "columns": ["close", "description"]}).encode()
        for mk in ("global", "america"):
            try:
                d = json.loads(get("https://scanner.tradingview.com/%s/scan" % mk, data=body, headers={
                    "Origin": "https://www.tradingview.com", "Referer": "https://www.tradingview.com/", "Content-Type": "application/json"}))
                for row in d.get("data") or []:
                    tv.setdefault(row["s"], row["d"])
            except Exception:  # noqa: BLE001
                pass
        ok = 0
        for i in IDS:
            try:
                j = json.loads(get(PROXY + "/series?nocache=1&id=" + urllib.parse.quote(i, safe="")))
                rows = j.get("ohlc") or []
                if len(rows) >= 20:
                    ok += 1
                r.log("%-16s %4d rows %s..%s last %s | tv %s | %s" % (i, len(rows), rows[0][0] if rows else None, rows[-1][0] if rows else None,
                                                                rows[-1][4] if rows else None, (tv.get(i) or [None])[0], (j.get("name") or "")[:70]))
            except Exception as ex:  # noqa: BLE001
                r.log("%-16s %r" % (i, ex))
        r.kv(ids=len(IDS), answering=ok)
        r.ok("%d of %d breadth codes answer" % (ok, len(IDS)))


if __name__ == "__main__":
    main()
