"""ops 10385 (watchlist mapping task, read only): do OCC's free daily put/call ratios (justhodl-occ-volume, served as occ:
series) equal TradingView's put/call rows?  Rows named by TradingView's own symbol search (ops 10381): INDEX:CPC Total
Put/Call Ratio, CPCS Equity, CPCI Index, USI:PC, PCC (Cboe equities+indices), PCCE (Cboe equities), PCCI (Cboe indices).
Prints TradingView's close and the last sessions of each OCC candidate, so the closest exact measure can be picked."""
import json
import pathlib
import sys
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = {"User-Agent": "Mozilla/5.0 (JustHodl research; +https://justhodl.ai)"}
ROWS = ["INDEX:CPC", "INDEX:CPCS", "INDEX:CPCI", "INDEX:CPCB", "INDEX:PCP", "INDEX:PCPS", "USI:PC", "USI:PCC", "USI:PCCE", "USI:PCCI"]
CANDS = ["occ:%s.%s.pcr" % (p, e) for p in ("options", "equity", "index") for e in ("total", "cboe", "c2", "bats", "edgx")]


def get(url, data=None, headers=None, timeout=60):
    h = dict(UA, **(headers or {}))
    with urllib.request.urlopen(urllib.request.Request(url, data=data, headers=h), timeout=timeout) as r:
        return r.read()


def main():
    from ops_report import report
    with report("ops_10385_putcall_occ_check") as r:
        body = json.dumps({"symbols": {"tickers": ROWS, "query": {"types": []}}, "columns": ["close", "description", "update_mode"]}).encode()
        tv = {}
        for mk in ("global", "america", "cfd"):
            try:
                d = json.loads(get("https://scanner.tradingview.com/%s/scan" % mk, data=body, headers={
                    "Origin": "https://www.tradingview.com", "Referer": "https://www.tradingview.com/", "Content-Type": "application/json"}))
                for row in d.get("data") or []:
                    tv.setdefault(row["s"], row["d"])
            except Exception as ex:  # noqa: BLE001
                r.log("scanner %s: %r" % (mk, ex))
        for i in ROWS:
            r.log("TV %s: %s" % (i, tv.get(i)))
        for c in CANDS:
            try:
                j = json.loads(get(PROXY + "/series?id=" + urllib.parse.quote(c, safe=""), timeout=60))
                obs = j.get("obs") or [[x[0], x[4]] for x in (j.get("ohlc") or [])]
                r.log("%s: %d obs, first %s, last 4 %s" % (c, len(obs), obs[0][0] if obs else None, obs[-4:]))
            except Exception as ex:  # noqa: BLE001
                r.log("%s: %r" % (c, ex))
        r.ok("done")


if __name__ == "__main__":
    main()
