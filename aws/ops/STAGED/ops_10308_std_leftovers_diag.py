"""ops 10308 - read the leftover failing or stale standard names one source id at a time and print what the directory
answers for each (status, last date, how it was served, error).  Read-only, paced about 1.5 s per call.

Khalid, 2026-12-17/18: "Fix and map everything so they cam show on my watchlist".  After ops 10307, 44 of 747 names
errored and 41 were stale; this run shows which id fails and why, so each can get a working source.
"""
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
IDS = [
    "NO10Y", "official-yields:no-10y-tv", "AU02Y", "official-yields:au-2y-tv", "official-yields:au-2y-rba",
    "ADAUSD", "ADA-USD", "X:ADAUSD", "BINANCE:ADAUSDT",
    "CHFUSD", "FX_IDC:CHFUSD", "C:CHFUSD", "CHFUSD=X", "AUSSIE", "FX:AUDUSD", "AUDUSD=X", "C:AUDUSD",
    "MERVAL", "^MERV", "XPDUSD", "PA=F", "OANDA:XPDUSD",
    "TOPIX", "^TOPX", "TSE:TOPIX", "V2X", "^V2TX", "SZCOMP", "399001.SZ",
    "URANIUM", "BCOMINDEX", "BTPBUND", "DX1!", "DX=F", "DXY", "VX1!", "VX=F", "MCL1!", "SR31!", "FGBL1!", "DTWEXBGS",
]


def get(url, timeout=90):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as h:
            return h.status, json.loads(h.read())
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read() or b"{}")
        except Exception:  # noqa: BLE001
            return e.code, {}
    except Exception as e:  # noqa: BLE001
        return type(e).__name__, {}


def main():
    from ops_report import report
    doc = json.loads((ROOT / "aws/lambdas/justhodl-symdir/source/std-names.json").read_text())
    ents = {e[3]: e for e in doc["entries"]}
    with report("ops_10308_std_leftovers_diag") as r:
        for sid in IDS:
            st, d = get(PROXY + "/series?" + urllib.parse.urlencode({"id": sid}))
            time.sleep(1.5)
            obs = d.get("obs") or []
            last = str(obs[-1][0])[:10] if obs else ""
            meta = {k: d.get(k) for k in ("provider", "provider_name", "via", "source", "tried", "std", "bank_last", "lane", "note") if d.get(k)}
            r.log("%s | %s | n=%d last=%s | %s | err %s | std ids %s" % (
                sid, st, len(obs), last, json.dumps(meta)[:500], str(d.get("error") or "")[:300],
                (ents.get(sid) or [None, None, None])[2]))


if __name__ == "__main__":
    main()
