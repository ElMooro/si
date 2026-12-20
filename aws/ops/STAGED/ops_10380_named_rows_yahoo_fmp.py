"""ops 10380 - wire blank watchlist rows whose real instrument is now known from Khalid's own TradingView data
(data/tv-sources.json descriptions, ops 10378) to the same instrument on Yahoo or FMP (his plan, already in the system).
Khalid Dec 20 16:32 UTC: read what those tickers really are from his TradingView data and fill them.

A Yahoo candidate goes in only with 20+ daily bars in a year and a last close within 1.5% of TradingView's own close
(scanner) for the row.  The S&P 500 sector / style rows (SPCFD) go to FMP's code for the same official S&P index
when FMP returns its history (TradingView's scanner gives no close for SPCFD codes).  Read back through the series
service; a row that does not answer is taken back out.  Backs up the alias map first (inside the ops 10370 writer)."""
import json
import pathlib
import sys
import tempfile
import time
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
YAHOO = {   # row: (Yahoo symbol, TradingView's own description)
    "CBOT_MINI:10Y1!": ("10Y=F", "10-Year Yield Futures"), "CBOT_MINI:2YY1!": ("2YY=F", "2-Year Yield Futures"),
    "CBOT_MINI:30Y1!": ("30Y=F", "30-Year Yield Futures"), "CME:SR31!": ("SR3=F", "Three-Month SOFR Futures"),
    "CME_MINI:E71!": ("E7=F", "E-mini Euro FX Futures"), "CME_MINI:J71!": ("J7=F", "E-mini Japanese Yen Futures"),
    "CME_MINI:EMD1!": ("EMD=F", "E-mini S&P MidCap 400 Futures"), "COMEX_MINI:MHG1!": ("MHG=F", "Micro Copper Futures"),
    "CBOT:AW1!": ("AW=F", "Bloomberg Commodity Index Futures"), "ICEUS:DX1!": ("DX=F", "US Dollar Index Futures"),
    "CME:NDA1!": ("NDA=F", "Nasdaq-100 Annual Dividend Index Futures"), "CME:RDA1!": ("RDA=F", "Russell 2000 Annual Dividend Index Futures"),
    "CBOE:IBHY1!": ("IBHY=F", "Cboe iBoxx iShares High Yield Corporate Bond Index Futures"),
    "CBOT:YIT1!": ("YIT=F", "2-Year Eris SOFR Swap Futures"), "ICEUS:MME1!": ("MME=F", "MSCI Emerging Markets Index Futures"),
    "ICEUS:AWN1!": ("AWN=F", "MSCI ACWI ex-US NTR Index Futures"), "ICEUS:MRG1!": ("MRG=F", "MSCI USA Growth Index Futures"),
    "ICEUS:MGE1!": ("MGE=F", "MSCI Europe Growth Index Futures"), "CBOT:QCW1!": ("QCW=F", "Chicago SRW Wheat-Corn ICS Futures"),
    "AQUIS:IEMO.GB": ("IEMO.L", "iShares Edge MSCI Europe Momentum Factor UCITS ETF"),
    "AQUIS:IUMO.GB": ("IUMO.L", "iShares Edge MSCI USA Momentum Factor UCITS ETF"),
    "XETR:WMSF": ("WMSF.DE", "Amundi MSCI World Momentum UCITS ETF"), "XETR:HDXM": ("HDXM.DE", "Hashdex Crypto Momentum Factor ETP"),
    "NSE:CNXSMALLCAP": ("^CNXSC", "Nifty SmallCap 100 Index"), "OMXCOP:MAERSK_B": ("MAERSK-B.CO", "A.P. Moller - Maersk B"),
    "KRAKEN:ETHBTC": ("ETH-BTC", "Ethereum / Bitcoin"), "HOSE:VN30": ("^VN30", "VN30 Index"), "TSE:TOPIX": ("^TOPX", "TOPIX Index"),
    "ADX:IHC": ("IHC.AD", "International Holding Company PJSC"), "SIX:LYCNB.EUR": ("LYCNB.SW", "Amundi EUR Corporate Bond ex Financials ESG"),
}
FMP = {     # SPCFD row: (FMP code of the same official S&P index, description)
    "SPCFD:S5CONS": ("^SP500-30", "S&P 500 Consumer Staples"), "SPCFD:S5HLTH": ("^SP500-35", "S&P 500 Health Care"),
    "SPCFD:S5INDU": ("^SP500-20", "S&P 500 Industrials"), "SPCFD:S5MATR": ("^SP500-15", "S&P 500 Materials"),
    "SPCFD:S5UTIL": ("^SP500-55", "S&P 500 Utilities"), "SPCFD:SPF": ("^SP500-40", "S&P 500 Financials"),
    "SPCFD:SPN": ("^GSPE", "S&P 500 Energy"),
}


def load(name, rel):
    import importlib.util as iu
    s = iu.spec_from_file_location(name, ROOT / rel)
    m = iu.module_from_spec(s)
    s.loader.exec_module(m)
    return m


def main():
    from ops_report import report
    P = load("p", "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    W = load("w70", "aws/ops/STAGED/ops_10370_wire_econ_matches.py")
    picks = {}
    with report("ops_10380_named_rows_yahoo_fmp") as r:
        tv = {}
        ids = list(YAHOO)
        body = json.dumps({"symbols": {"tickers": ids, "query": {"types": []}}, "columns": ["close", "description"]}).encode()
        for mk in ("global", "futures", "america", "crypto", "uk", "germany", "india", "vietnam", "japan", "korea", "denmark", "uae", "switzerland"):
            try:
                d = json.loads(P.http("https://scanner.tradingview.com/%s/scan" % mk, data=body, headers={
                    "Origin": "https://www.tradingview.com", "Referer": "https://www.tradingview.com/", "Content-Type": "application/json"}))
                for row in d.get("data") or []:
                    tv.setdefault(row["s"], row["d"])
            except Exception:  # noqa: BLE001
                pass
            time.sleep(0.5)
        r.kv(rows=len(YAHOO) + len(FMP), tv_closes=len(tv))
        for tid, (sym, desc) in YAHOO.items():
            try:
                bars = json.loads(P.http(P.PROXY + "/yf-ohlc?" + urllib.parse.urlencode({"symbol": sym, "range": "1y", "interval": "1d", "nowarehouse": "1"}), timeout=60)).get("bars") or []
            except Exception as ex:  # noqa: BLE001
                r.log("%-20s %-12s fetch %r" % (tid, sym, ex))
                continue
            closes = [float(b["close"]) for b in bars if b.get("close") is not None]
            tvc = (tv.get(tid) or [None])[0]
            gap = abs(closes[-1] / tvc - 1) if closes and tvc else None
            ok = len(closes) >= 20 and gap is not None and gap <= 0.015
            r.log("%s %-20s %-12s bars=%d last=%s tv=%s gap=%s" % ("PICK" if ok else "skip", tid, sym, len(closes), closes[-1] if closes else None, tvc,
                                                               None if gap is None else round(gap * 100, 2)))
            if ok:
                picks[tid] = {"kind": "yahoo", "symbol": sym, "name": desc,
                              "why": "same instrument on Yahoo, named from TradingView's own description; last close within %.2f%% of TradingView's (ops 10380)" % (gap * 100)}
        for tid, (sym, desc) in FMP.items():
            picks[tid] = {"kind": "fmp", "symbol": sym, "name": desc, "why": "the same official S&P index under FMP's code, named from TradingView's own description (ops 10380)"}
        r.kv(picks=len(picks))
        tf = pathlib.Path(tempfile.gettempdir()) / "ops_10380_picks.json"
        tf.write_text(json.dumps(picks))
    sys.argv = [sys.argv[0], "--picks", str(tf)]
    W.main()


if __name__ == "__main__":
    main()
