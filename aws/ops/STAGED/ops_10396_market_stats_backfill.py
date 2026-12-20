"""ops 10396 (watchlist task): after the market-stats bank's slower Bitfinex spacing deploys, run it three times so Cboe's
daily ratios walk back toward Oct 2019 and the Bitfinex longs / shorts bank their first months; then read both back."""
import io
import json
import pathlib
import sys
import time
import urllib.parse
import urllib.request
import zipfile

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=960, connect_timeout=20, retries={"max_attempts": 0}))
    for _ in range(40):
        try:
            env = lam.get_function_configuration(FunctionName="justhodl-market-stats-bank").get("Environment", {}).get("Variables", {})
            if env.get("MS_BFX_PAUSE_S") == "2.2":
                break
        except Exception as ex:  # noqa: BLE001
            print(repr(ex))
        time.sleep(60)
    with report("ops_10396_market_stats_backfill") as r:
        for k in range(3):
            res = lam.invoke(FunctionName="justhodl-market-stats-bank", Payload=b"{}")
            r.log("run %d: %s" % (k + 1, res["Payload"].read()[:600].decode("utf-8", "replace")))
        time.sleep(630)
        for i in ("INDEX:CPCS", "BITFINEX:BTCUSDLONGS", "BITFINEX:BTCUSDSHORTS"):
            try:
                j = json.loads(urllib.request.urlopen(urllib.request.Request(PROXY + "/series?nocache=1&id=" + urllib.parse.quote(i, safe=""),
                                                                              headers={"User-Agent": "JustHodl research"}), timeout=60).read())
                rows = j.get("ohlc") or []
                r.log("%s: %d rows %s..%s" % (i, len(rows), rows[0][0] if rows else None, rows[-1][0] if rows else None))
            except Exception as ex:  # noqa: BLE001
                r.log("%s: %r" % (i, ex))
        r.ok("done")


if __name__ == "__main__":
    main()
