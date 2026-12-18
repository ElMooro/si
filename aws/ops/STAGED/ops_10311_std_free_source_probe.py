"""ops 10311 - look for a free source for the 9 standard names that still don't fill after ops 10304
(TOPIX, URANIUM, BCOMINDEX, VX1!, SR31!, DX1!, FGBL1!, V2X fail; MERVAL stops at Oct 16).  Read-only.

Their TradingView ids go through the tv-bars bank, whose feed stopped in October and which answers TooManyRequests, and
FMP/Yahoo under the first code had nothing.  This tries other Yahoo codes for the same instrument through JustHodl's data
proxy (free), and two exchanges' own free files (STOXX VSTOXX history, Cboe VIX futures settlements).  Prints only
status, row count and first/last date for each.

Khalid, 2026-12-17: "Fix and map everything so they cam show on my watchlist and they are easily findable".
"""
from datetime import datetime, timezone
from pathlib import Path
import json
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = {"User-Agent": "Mozilla/5.0 (JustHodl personal research)"}
YAHOO = {
    "TOPIX": ["^TOPX", "998405.T", "^TPX", "TOPX.T"],
    "URANIUM": ["UX=F", "UXA=F"],
    "BCOMINDEX": ["^BCOM", "^BCOMTR", "^BCOMSP"],
    "VX1!": ["VX=F", "^VXF"],
    "SR31!": ["SR3=F", "SR1=F"],
    "DX1!": ["DX=F"],
    "FGBL1!": ["FGBL=F", "GBL=F", "BUND=F"],
    "V2X": ["^V2TX", "V2TX.DE", "^VSTOXX"],
    "MERVAL": ["^MERV", "M.BA", "^MERVAL"],
}
FILES = [
    ("V2X stoxx file", "https://www.stoxx.com/document/Indices/Current/HistoricalData/h_v2tx.txt"),
    ("V2X stoxx file 2", "https://www.stoxx.com/document/Indices/Current/HistoricalData/h_3v2tx.txt"),
    ("VX cboe futures list", "https://www.cboe.com/us/futures/market_statistics/historical_data/"),
    ("VX cboe settlement", "https://cdn.cboe.com/data/us/futures/market_statistics/historical_data/VX/VX_2027-01-20.csv"),
    ("VX cboe settlement 2", "https://cdn.cboe.com/data/us/futures/market_statistics/historical_data/VX/VX_2026-12-16.csv"),
    ("TOPIX jpx", "https://www.jpx.co.jp/english/markets/indices/topix/index.html"),
]


def raw(url, timeout=40):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as h:
            return h.status, h.read()
    except urllib.error.HTTPError as e:
        return e.code, b""
    except Exception as e:  # noqa: BLE001
        return type(e).__name__, b""


def main():
    from ops_report import report
    with report("ops_10311_std_free_source_probe") as r:
        for name, codes in YAHOO.items():
            for y in codes:
                st, b = raw(PROXY + "/yf-ohlc?" + urllib.parse.urlencode(
                    {"symbol": y, "range": "max", "interval": "1d", "nowarehouse": "1"}))
                time.sleep(1.0)
                try:
                    bars = json.loads(b or b"{}").get("bars") or []
                except ValueError:
                    bars = []
                days = [datetime.fromtimestamp(int(x["time"]), timezone.utc).strftime("%Y-%m-%d") for x in bars if x.get("time")]
                last_close = bars[-1].get("close") if bars else None
                r.log("YAHOO %s | %s | %s | n=%d | %s..%s | last close %s" % (
                    name, y, st, len(days), days[0] if days else "", days[-1] if days else "", last_close))
        for label, url in FILES:
            st, b = raw(url)
            txt = b[:4000].decode("utf-8", "replace")
            lines = [ln for ln in txt.splitlines() if ln.strip()]
            r.log("FILE %s | %s | %d bytes | first %s | last %s" % (
                label, st, len(b), (lines[0][:120] if lines else ""), (lines[-1][:120] if lines else "")))
            time.sleep(1.0)


if __name__ == "__main__":
    main()
