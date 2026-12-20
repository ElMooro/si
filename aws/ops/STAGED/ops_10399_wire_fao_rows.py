"""ops 10399 (watchlist task): wire ECONOMICS:WWFPI and WWSPI to JustHodl's own FAO engine (lib:fao-food-price-index/FFPI and
SUGAR, found by the ops 10395 library search) through the ops 10370 writer, which backs the alias map up, writes, reads each
row back and drops rows that do not answer.  Also prints FAO's latest figures beside TradingView's for the record."""
import importlib.util as iu
import json
import pathlib
import sys
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"


def main():
    spec = iu.spec_from_file_location("w70", ROOT / "aws/ops/STAGED/ops_10370_wire_econ_matches.py")
    W = iu.module_from_spec(spec)
    spec.loader.exec_module(W)
    for sid in ("lib:fao-food-price-index/FFPI", "lib:fao-food-price-index/SUGAR"):
        try:
            u = PROXY + "/series?nocache=1&id=" + urllib.parse.quote(sid, safe="")
            j = json.loads(urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "JustHodl ops"}), timeout=60).read())
            rows = j.get("ohlc") or []
            print("%s: %d rows, last %s" % (sid, len(rows), rows[-1][:5] if rows else None))
        except Exception as ex:  # noqa: BLE001
            print("%s: %r" % (sid, ex))
    sys.argv = [sys.argv[0], "--picks", str(ROOT / "aws/ops/STAGED/ops_10399_fao_picks.json")]
    W.main()


if __name__ == "__main__":
    main()
