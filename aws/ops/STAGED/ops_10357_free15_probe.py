"""ops 10357 - READ-ONLY probe of the 15 blank rows with a free source named in the Dec 20 missing list: SDR crosses
(FX_IDC:XDRBRX ...) under Yahoo's currency spellings, checked against TradingView's forex close; Bitfinex margin longs /
shorts from Bitfinex's public stats API; BitMEX's .BVOL indexes from BitMEX's public API.  Writes nothing."""
import json
import pathlib
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
SDR = {"FX_IDC:XDRBRX": "XDRBRL=X", "FX_IDC:XDRDKX": "XDRDKK=X", "FX_IDC:XDRNOX": "XDRNOK=X", "FX_IDC:AUXXDR": "AUDXDR=X",
       "FX_IDC:SGDXDR": "SGDXDR=X", "FX_IDC:XDRWCU": "XDRUSD=X", "FX_IDC:WCUXDR": "USDXDR=X"}


def main():
    import importlib.util as iu
    from ops_report import report
    s = iu.spec_from_file_location("p", ROOT / "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    P = iu.module_from_spec(s)
    s.loader.exec_module(P)
    with report("ops_10357_free15_probe") as r:
        body = json.dumps({"symbols": {"tickers": list(SDR), "query": {"types": []}}, "columns": ["close", "description"]}).encode()
        tv = {}
        for m in ("forex", "global"):
            try:
                d = json.loads(P.http("https://scanner.tradingview.com/%s/scan" % m, data=body, headers={"Content-Type": "application/json"}, timeout=30))
                for x in d.get("data") or []:
                    if x.get("d") and x["d"][0] is not None:
                        tv.setdefault(x["s"], x["d"])
            except Exception:  # noqa: BLE001
                pass
        for tid, y in SDR.items():
            try:
                cl = P.yahoo_closes(y)
            except Exception:  # noqa: BLE001
                cl = []
            t = tv.get(tid)
            r.log("%-16s %-10s yahoo %d bars last %s | tv %s" % (tid, y, len(cl), cl[-1] if cl else None, t))
            time.sleep(0.8)
        for path in ("stats1/pos.size:1m:tBTCUSD:long/hist?limit=5", "stats1/pos.size:1m:tBTCUSD:short/last",
                     "stats1/pos.size:1m:tMATICF0:USTF0:long/last", "stats1/pos.size:1m:tMATICUST:long/last"):
            try:
                d = json.loads(P.http("https://api-pub.bitfinex.com/v2/" + path, timeout=20))
                r.log("bitfinex %s -> %s" % (path, str(d)[:160]))
            except Exception as e:  # noqa: BLE001
                r.log("bitfinex %s -> %s %s" % (path, type(e).__name__, str(e)[:80]))
        for sym in (".BVOL", ".BVOL24H", ".BVOL7D"):
            for path in ("trade/bucketed?binSize=1d&reverse=true&count=3&symbol=%s" % sym, "instrument?symbol=%s" % sym):
                try:
                    d = json.loads(P.http("https://www.bitmex.com/api/v1/" + path, timeout=20))
                    r.log("bitmex %s -> %s" % (path, str(d)[:200]))
                except Exception as e:  # noqa: BLE001
                    r.log("bitmex %s -> %s %s" % (path, type(e).__name__, str(e)[:80]))
                time.sleep(0.5)
        r.ok("probe done")


if __name__ == "__main__":
    main()
