"""ops 7991 - read-only recheck of the three watchlist unemployment rows jh-econ-map.js now sends to the right
country (Georgia, Ivory Coast, Eswatini).  ops 7990's first /series read of each timed out at 60 s (cold World
Bank fetch); read again with a longer wait, then once more, and also through /quote like a watchlist row."""
from pathlib import Path
import importlib.util
import json
import sys
import time
import urllib.parse

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
IDS = ["worldbank:SL.UEM.TOTL.ZS:GE", "worldbank:SL.UEM.TOTL.ZS:CI", "worldbank:SL.UEM.TOTL.ZS:SZ",
       "worldbank:SL.UEM.TOTL.ZS:DE"]


def main():
    from ops_report import report
    spec = importlib.util.spec_from_file_location("p7987", ROOT / "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    P = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(P)
    with report("ops_7991_country_rows_recheck") as r:
        good = 0
        for sid in IDS:
            res = None
            for attempt in range(3):
                try:
                    d = json.loads(P.http(P.PROXY + "/series?id=" + urllib.parse.quote(sid, safe=""), timeout=150))
                    rows = d.get("ohlc") or []
                    res = "id %s, %d rows, last %s = %s, via %s" % (d.get("id"), len(rows), rows[-1][0] if rows else None,
                                                                 rows[-1][4] if rows else None, d.get("via"))
                    if rows and d.get("id") == sid:
                        good += sid.endswith(("GE", "CI", "SZ"))
                    break
                except Exception as e:  # noqa: BLE001
                    res = "fetch %s (try %d)" % (type(e).__name__, attempt + 1)
                    time.sleep(20)
            r.log("series %s: %s" % (sid, res))
            try:
                q = json.loads(P.http(P.PROXY + "/quote?ids=" + urllib.parse.quote(sid, safe=""), timeout=150))
                r.log("quote %s: %s" % (sid, json.dumps(q)[:300]))
            except Exception as e:  # noqa: BLE001
                r.log("quote %s: fetch %s" % (sid, type(e).__name__))
        r.kv(country_rows_charting=good)
        r.ok("recheck done")


if __name__ == "__main__":
    main()
