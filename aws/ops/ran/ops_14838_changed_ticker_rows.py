#!/usr/bin/env python3
"""ops 14838 - READ-ONLY. What the watchlist and the chart show today for listings whose ticker changed or that left the market."""
from pathlib import Path
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402
P = "https://justhodl-data-proxy.raafouis.workers.dev"
B = "https://justhodl-dashboard-live.s3.us-east-1.amazonaws.com/"
H = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131 Safari/537.36 jh-ops", "Origin": "https://justhodl.ai", "Referer": "https://justhodl.ai/"}
T = """BK EQR PSKY AMRK PIN PHB BJK HYXU FIBR FILL GXTG NUSI CEIX WFIG WFHY SFIG RNSC RNLC STLG CLTL PLW PBS RGI GBF AMOM WBD AVB K X IPG COOP KW ARI CCO EAOA EAOK EAOR
IWFL MTUL KHYB SUPL QCLR SBTU EMTL BTOP SZNE ETHM DYNC HYLD FM WPS AGOV BANK""".split()


def get(u):
    try:
        with urllib.request.urlopen(urllib.request.Request(u, headers=H), timeout=60) as x:
            return json.loads(x.read())
    except urllib.error.HTTPError as e:
        return {"http": e.code}
    except Exception as e:  # noqa: BLE001
        return {"http": type(e).__name__}


def main():
    with report("ops_14838_changed_ticker_rows") as r:
        r.heading("ops 14838 - changed tickers as shown today")
        ids = sorted({x for l in get(B + "data/tv-watchlists.json").get("lists", []) for x in l.get("symbols") or []})
        for s in ids:
            if s.count(":") != 1 or s.split(":")[1] not in T or s.split(":")[0] not in ("AMEX", "NYSE", "NASDAQ", "CBOE", "OTC", "BATS"):
                continue
            j = get(P + "/series?id=" + urllib.parse.quote(s, safe="") + "&nocache=1")
            q = get(P + "/quote?ids=" + urllib.parse.quote(s, safe=""))
            o = j.get("obs") or []
            y = get(P + "/yf-ohlc?symbol=%s&range=max&interval=1d" % s.split(":")[1])
            b = y.get("bars") or []
            r.log("%s | series %s %s..%s %s | quote %s | chart %s %s %s" % (
                s, j.get("http") or len(o), str(o[0])[:14] if o else "", str(o[-1])[:28] if o else "", str(j.get("source"))[:70], json.dumps(q)[:170],
                y.get("http") or len(b), time.strftime("%Y-%m-%d", time.gmtime(b[-1]["time"])) if b else "", y.get("source")))
    return 0


if __name__ == "__main__":
    sys.exit(main())
