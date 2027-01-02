"""ops 10379 - READ-ONLY.  Does TradingView's own public symbol search (the one its site uses) give the real
description and data source for the blank watchlist codes?  Tries 40 rows of different kinds, v3 endpoint, two
header sets, one call a second.  Reads descriptions only."""
import json
import pathlib
import sys
import time
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
SAMPLE = ["INDEX:ADDT", "INDEX:ADRC", "INDEX:BCMA", "INDEX:CPC", "INDEX:CPCE", "INDEX:FYDB", "INDEX:MYHI", "INDEX:NSHD", "INDEX:PCSP",
          "INDEX:Y0TH", "INDEX:Z5TH", "USI:PCC", "USI:ATHI.US", "USI:BPI.NQ", "USI:ISSUQ", "USI:QSWN.EU", "ECONOMICS:SGIPYY",
          "ECONOMICS:USMPMI", "ECONOMICS:AELG", "ECONOMICS:CNCIR", "ICE:BAMLHE00EHYIEY", "INTOTHEBLOCK:BTC_LARGETXVOLUMEUSD",
          "GLASSNODE:BTC_SOPR", "FTSE:F4GEM", "SGX:CN1!", "CBOE:BXM", "MSCI:MXWO", "NASDAQ:NQGI", "SP:SPXEW", "TVC:IBEX35",
          "ECONOMICS:KZM0", "ECONOMICS:TWLEI", "INDEX:MAHE", "INDEX:HLUS", "INDEX:PCXO", "USI:PCT.HI.US", "CRYPTOCAP:MATIC.D",
          "INDEX:DTTW", "INDEX:G3LG", "INDEX:UNCD"]


def main():
    from ops_report import report
    import importlib.util as iu
    spec = iu.spec_from_file_location("embedmod", ROOT / "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    A = iu.module_from_spec(spec)
    spec.loader.exec_module(A)
    out = {}
    with report("ops_10379_tv_symbol_search_probe") as r:
        for tid in SAMPLE:
            exch, sym = tid.split(":", 1)
            url = "https://symbol-search.tradingview.com/symbol_search/v3/?" + urllib.parse.urlencode(
                {"text": sym, "exchange": exch, "hl": 0, "lang": "en", "search_type": "undefined", "domain": "production", "sort_by_country": "US"})
            got = None
            for hdr in ({"Origin": "https://www.tradingview.com", "Referer": "https://www.tradingview.com/"}, {}):
                try:
                    req = urllib.request.Request(url, headers=dict({"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36"}, **hdr))
                    with urllib.request.urlopen(req, timeout=30) as h:
                        d = json.loads(h.read())
                    syms = d.get("symbols") if isinstance(d, dict) else d
                    hit = [s for s in syms or [] if str(s.get("symbol", "")).replace("<em>", "").replace("</em>", "").upper() == sym.upper()]
                    got = [{k: (s.get(k) if not isinstance(s.get(k), str) else s.get(k).replace("<em>", "").replace("</em>", "")) for k in
                            ("symbol", "description", "type", "exchange", "source2", "source_id", "provider_id", "country", "typespecs")} for s in (hit or syms or [])[:2]]
                    break
                except Exception as ex:  # noqa: BLE001
                    got = "error %r" % ex
            out[tid] = got
            r.log("%-30s %s" % (tid, json.dumps(got)[:260]))
            time.sleep(1)
        r.kv(tried=len(SAMPLE), answered=sum(1 for v in out.values() if isinstance(v, list) and v))
        A.embed(r, "s79", out)
        r.ok("done")


if __name__ == "__main__":
    main()
