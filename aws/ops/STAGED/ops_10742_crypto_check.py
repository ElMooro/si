"""ops 10742 (watchlist task, read only): do the crypto rows the free-lanes Coin Metrics map now covers (POL price, MATIC supply,
active addresses, average balance) chart through JustHodl's series service, read past any saved answer; and S&P Dow Jones Indices'
free S&P 500 earnings workbook (sales per share for the Multpl rows).  Nothing is written."""
import importlib.util as iu
import json
import pathlib
import sys
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-national-stats" / "source"))
from ops_report import report  # noqa: E402
IDS = ["CRYPTO:POLYGUSD", "GLASSNODE:MATIC_SUPPLY", "INTOTHEBLOCK:MATIC_ACTIVEADDRESSES", "INTOTHEBLOCK:MATIC_AVGBALANCE",
       "OKEX:CVXUSDT", "ECONOMICS:WWFYGDPG", "EURONEXT:ALASN", "OMXHEX:HX302010GI"]


def main():
    s = iu.spec_from_file_location("p", ROOT / "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    P = iu.module_from_spec(s)
    s.loader.exec_module(P)
    with report("ops_10742_crypto_check") as r:
        for t in IDS:
            try:
                req = urllib.request.Request(P.PROXY + "/series?id=" + urllib.parse.quote(t, safe="") + "&nocache=1", headers={"User-Agent": "Mozilla/5.0 (JustHodl ops)"})
                with urllib.request.urlopen(req, timeout=120) as h:
                    d = json.loads(h.read())
                o = d.get("ohlc") or []
                r.log("SER|%s|id=%s|rows=%d|%s..%s|last %s|%s" % (t, d.get("id"), len(o), o[0][0] if o else "", o[-1][0] if o else "", o[-1][4] if o else "", str(d.get("source"))[:100]))
            except Exception as e:  # noqa: BLE001
                r.log("SER|%s|%s" % (t, str(e)[:100]))
        for u in ["https://www.spglobal.com/spdji/en/documents/additional-material/sp-500-eps-est.xlsx"]:
            try:
                with urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) Chrome/126.0"}), timeout=60) as h:
                    raw = h.read()
                import ns_read as NR
                rows = NR.xlsx_rows(raw)
                if isinstance(rows, dict):
                    for k, v in list(rows.items())[:6]:
                        r.log("SPX|sheet %s|%s" % (k, [[str(c)[:14] for c in (x or [])[:10]] for x in (v or [])[:8]]))
                else:
                    r.log("SPX|%s" % [[str(c)[:14] for c in (x or [])[:10]] for x in rows[:40]])
            except Exception as e:  # noqa: BLE001
                r.log("SPX|%s" % str(e)[:150])
        r.ok("done")


if __name__ == "__main__":
    main()
