"""ops 10389 (watchlist mapping task, read only): put/call rows (INDEX:CPC/CPCS/CPCI, USI:PC/PCC/PCCE/PCCI).  Reads OCC's
daily put/call ratios as JustHodl's provider series serve them (lib:occ/...), and tries Cboe's own free daily market
statistics, so the OCC figure can be checked against Cboe's published ratios for the same days."""
import json
import pathlib
import sys
import urllib.error
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = {"User-Agent": "Mozilla/5.0 (JustHodl research; +https://justhodl.ai)", "Accept": "application/json,text/html,*/*"}
LIB = ["lib:occ/%s.%s.pcr" % (p, e) for p in ("options", "equity", "index") for e in ("total", "cboe")]
CBOE = ["https://cdn.cboe.com/data/us/options/market_statistics/daily/2026-12-18_daily_options",
        "https://www.cboe.com/us/options/market_statistics/daily/?dt=2026-12-18",
        "https://cdn.cboe.com/api/global/us_options/market_statistics/daily/?dt=2026-12-18",
        "https://www.cboe.com/markets/us/options/market-statistics/daily/",
        "https://cdn.cboe.com/resources/options/volume_and_call_put_ratios/totalpc.csv",
        "https://cdn.cboe.com/resources/options/volume_and_call_put_ratios/equitypc.csv"]


def get(u, timeout=40):
    with urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=timeout) as h:
        return h.status, h.read()


def main():
    from ops_report import report
    with report("ops_10389_putcall_sources_probe") as r:
        for sid in LIB:
            try:
                st, b = get(PROXY + "/series?id=" + urllib.parse.quote(sid, safe=""), timeout=70)
                j = json.loads(b)
                obs = j.get("obs") or [[x[0], x[4]] for x in (j.get("ohlc") or [])]
                r.log("%s: %d obs from %s, last 6 %s | %s" % (sid, len(obs), obs[0][0] if obs else None, obs[-6:], (j.get("name") or "")[:80]))
            except urllib.error.HTTPError as ex:
                r.log("%s: HTTP %s %s" % (sid, ex.code, ex.read()[:200]))
            except Exception as ex:  # noqa: BLE001
                r.log("%s: %r" % (sid, ex))
        for u in CBOE:
            try:
                st, b = get(u)
                t = b.decode("utf-8", "replace")
                i = t.lower().find("put/call")
                r.log("%s -> %s %d bytes; near put/call: %s | tail: %s" % (u, st, len(b), t[max(0, i - 100):i + 400].replace("\n", " ") if i >= 0 else "-", t[-300:].replace("\n", " ")))
            except urllib.error.HTTPError as ex:
                r.log("%s -> HTTP %s" % (u, ex.code))
            except Exception as ex:  # noqa: BLE001
                r.log("%s -> %r" % (u, ex))
        r.ok("probed")


if __name__ == "__main__":
    main()
