"""ops 10313 - READ-ONLY follow-up to ops 10311.  The data proxy's Yahoo feed answered only ONE bar under range=max for
SR3=F, UX=F, ^VXF and ^MERV, so this asks the same codes under shorter ranges (with ES=F as a control), reads the end of
STOXX's own VSTOXX history file (h_v2tx.txt, free), and Cboe's own list of VIX futures settlement files, to see which of
the standard names that still don't fill (V2X, VX1!, SR31!, URANIUM, DX1!, FGBL1!, MERVAL) can get a free source.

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
CODES = ["ES=F", "SR3=F", "UX=F", "^VXF", "VX=F", "DX=F", "FGBL=F", "^MERV", "^V2TX"]
RANGES = ["10y", "5y", "1y", "6mo"]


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
    with report("ops_10313_std_free_source_probe_2") as r:
        for y in CODES:
            for rg in RANGES:
                st, b = raw(PROXY + "/yf-ohlc?" + urllib.parse.urlencode(
                    {"symbol": y, "range": rg, "interval": "1d", "nowarehouse": "1"}))
                time.sleep(0.8)
                try:
                    bars = json.loads(b or b"{}").get("bars") or []
                except ValueError:
                    bars = []
                days = [datetime.fromtimestamp(int(x["time"]), timezone.utc).strftime("%Y-%m-%d") for x in bars if x.get("time")]
                r.log("YAHOO %s %s | %s | n=%d | %s..%s | last %s" % (
                    y, rg, st, len(days), days[0] if days else "", days[-1] if days else "", bars[-1].get("close") if bars else None))
        st, b = raw("https://www.stoxx.com/document/Indices/Current/HistoricalData/h_v2tx.txt")
        lines = [ln for ln in b.decode("utf-8", "replace").splitlines() if ln.strip()]
        r.log("STOXX h_v2tx | %s | %d lines | first %s | last 3 %s" % (st, len(lines), lines[1:2], lines[-3:]))
        st, b = raw("https://www.cboe.com/us/futures/market_statistics/historical_data/product/list/VX/")
        txt = b.decode("utf-8", "replace")
        r.log("CBOE VX list | %s | %d bytes | start %s" % (st, len(b), txt[:300].replace("\n", " ")))
        try:
            doc = json.loads(txt)
            for yr in sorted(doc)[-2:]:
                r.log("CBOE VX %s | %d files | first %s | last %s" % (yr, len(doc[yr]), json.dumps(doc[yr][0])[:200], json.dumps(doc[yr][-1])[:200]))
        except ValueError:
            pass
        r.ok("probed")


if __name__ == "__main__":
    main()
