"""ops 10301 - READ-ONLY proof after symdir 1.10.2 (Dec 18): do standard trader names like US10Y show data and get found?

Khalid 2026-12-17 23:46 UTC: "I just tried us10y and nothing came out but on every single system in the world us10y is
for us 10 year treasury. Fix and map everything so they can show on my watchlist and they are easily findable".

1. /quote on the live data proxy for each standard name in the forms people type (bare US10Y, TVC:US10Y, ^TNX ...).
2. /series bar counts for the same names.
3. A real browser on chart.html: the watchlist's Add symbol box and the chart's Symbol Search for each query,
   the first rows shown, and whether the first row prices.
Writes nothing.
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
import importlib.util
import json
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_spec = importlib.util.spec_from_file_location("ops6846", str(ROOT / "aws" / "ops" / "STAGED" / "ops_6846_sp500_chart_route_audit.py"))
A = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(A)
BASE, PROXY = A.BASE, A.PROXY
UA = {"User-Agent": "Mozilla/5.0 jh-ops"}

NAMES = [
    # US Treasury yields
    "US01M", "US03M", "US06M", "US01Y", "US02Y", "US03Y", "US05Y", "US07Y", "US10Y", "US20Y", "US30Y",
    "UST10Y", "TNX", "^TNX", "TVC:US10Y", "TVC:US02Y", "TVC:US30Y", "TVC:TNX", "US10", "10Y",
    # other sovereign yields
    "DE10Y", "JP10Y", "GB10Y", "IT10Y", "FR10Y", "CN10Y", "CA10Y", "AU10Y", "TVC:DE10Y", "TVC:JP10Y", "TVC:DE02Y", "TVC:AU03Y", "TVC:AT10Y",
    # indexes
    "SPX", "SP500", "US500", "NDX", "NAS100", "DJI", "DJIA", "US30", "RUT", "VIX", "DXY", "MOVE", "TVC:SPX", "TVC:DXY", "TVC:VIX", "^GSPC", "^VIX",
    "DAX", "FTSE", "NIKKEI", "NI225", "HSI", "TVC:NI225", "TVC:UKX", "TVC:DEU40",
    # FX
    "EURUSD", "USDJPY", "GBPUSD", "USDCNH", "AUDUSD", "USDCAD", "FX:EURUSD", "FX_IDC:USDJPY", "EUR/USD",
    # futures
    "ES1!", "NQ1!", "YM1!", "RTY1!", "CL1!", "GC1!", "SI1!", "HG1!", "NG1!", "ZN1!", "ZB1!", "6E1!", "VX1!", "BRN1!",
    "CME_MINI:ES1!", "NYMEX:CL1!", "COMEX:GC1!", "ES=F", "CL=F", "GC=F", "/ES", "/CL",
    # commodities spot
    "GOLD", "XAUUSD", "SILVER", "XAGUSD", "USOIL", "UKOIL", "WTI", "BRENT", "TVC:GOLD", "TVC:USOIL", "OANDA:XAUUSD",
    # crypto
    "BTCUSD", "ETHUSD", "BTC-USD", "BTCUSDT", "BTC.X", "XBTUSD", "SOLUSD", "COINBASE:BTCUSD", "BINANCE:BTCUSDT", "CRYPTOCAP:BTC.D", "CRYPTOCAP:TOTAL",
    # equities that clash with futures roots (must stay the company)
    "ES", "CL", "NG", "GC", "BTC", "AAPL", "SPY",
    # Bloomberg and institutional forms (std-names.v2, 2026-12-18)
    "MOVE Index", "TY1 Comdty", "CO1 Comdty", "ES1 Index", "EC1 Curncy", "UX1 Index", "AAPL US Equity", "SPXT", "GDPNOW",
    "INJCJC Index", "037833100", "US0378331005",
    # spreads, curves and names fixed on Dec 18 (bond war room 1.4.2, fresher picks, coins past Dec 14)
    "BTPBUND", "OATBUND", "BONOBUND", "USBUND", "DE2S10S", "US2S10S", "NO10Y", "AU02Y", "SZCOMP", "ADA-USD", "EURCHF", "XPDUSD",
]
QUERIES = ["ice boa semiworst", "hyytw", "us 10 year treasury", "2s10s", "btc.d", "usdt.d", "de02y", "us10y", "US10Y", "us 10y", "10 year treasury", "us02y", "us30y", "tnx", "dxy", "spx", "vix", "ndx", "es1!", "cl1!",
           "gold", "btcusd", "eurusd", "de10y", "jp10y", "us05y", "us03m",
           "MOVE Index", "TY1 Comdty", "AAPL US Equity", "037833100", "US0378331005", "gdpnow", "jolttotl", "spxt", "btp bund", "oat bund", "norway 10"]


def get(url, timeout=40):
    for attempt in range(3):
        try:
            return json.loads(urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout).read())
        except Exception as exc:  # noqa: BLE001
            err = exc
            time.sleep(2 + attempt * 3)
    return {"_error": str(err)[:160]}


def quote(ids):
    out = {}
    for i in range(0, len(ids), 6):
        part = ids[i:i + 6]
        time.sleep(2.5)
        d = get("%s/quote?ids=%s" % (PROXY, urllib.parse.quote(",".join(part))))
        q = d.get("quotes") or {}
        for s in part:
            out[s] = q.get(s) or q.get(s.upper()) or {"ok": False, "_err": d.get("_error")}
    return out


def series(i):
    d = get("%s/series?id=%s" % (PROXY, urllib.parse.quote(i)), timeout=60)
    pts = d.get("points") or d.get("data") or d.get("bars") or d.get("obs") or []
    return {"n": len(pts) if isinstance(pts, list) else 0, "name": d.get("name"), "id": d.get("id") or d.get("resolved"), "err": d.get("error") or d.get("_error")}


SEARCH = r"""async ([q, dest]) => {
  window.JHUniSearch.open({ q: q, dest: dest });
  const t0 = Date.now(); let rows = [];
  while (Date.now() - t0 < 12000) {
    await new Promise(r => setTimeout(r, 700));
    rows = Array.from(document.querySelectorAll('#jhus .us-row[data-i]')).slice(0, 6).map(e => ({ id: e.getAttribute('title'), text: (e.innerText || '').replace(/\s+/g, ' ').trim().slice(0, 120) }));
    if (rows.length && Date.now() - t0 > 4000) break;
  }
  window.JHUniSearch.close();
  return rows;
}"""


def main():
    with report("ops_10301_standard_names_proof") as r:
        now = datetime.now(timezone.utc)
        r.heading("ops 10301 - standard names after the fix (US10Y, DXY, ES1!, BTCUSD ...): quote, series, search, %s" % now.isoformat(timespec="minutes"))
        r.section("1. /quote on the data proxy")
        qs = quote(NAMES)
        ok = 0
        for s in NAMES:
            q = qs.get(s) or {}
            if q.get("ok"):
                ok += 1
            r.log("%-18s %s  %s  last=%s  %s" % (s, "OK " if q.get("ok") else "-- ", (q.get("name") or "")[:50], q.get("last"), q.get("last_date") or q.get("_err") or q.get("error") or ""))
        r.log("priced %d of %d names" % (ok, len(NAMES)))
        r.section("2. /series bar counts")
        with ThreadPoolExecutor(2) as ex:
            ser = dict(zip(NAMES, ex.map(series, NAMES)))
        for s in NAMES:
            d = ser[s]
            r.log("%-18s n=%-6s %s %s" % (s, d["n"], (d.get("name") or "")[:50], d.get("err") or ""))
        r.section("3. Add symbol box and Symbol Search on chart.html")
        found = {}
        try:
            sp = A.ensure_playwright(r.log)
            with sp() as p:
                b = A.launch(p, r.log)
                pg = b.new_page(viewport={"width": 1500, "height": 950})
                errs = []
                pg.on("pageerror", lambda e: errs.append(str(e)[:160]))
                pg.goto(BASE + "/chart.html", wait_until="domcontentloaded", timeout=90000)
                for _ in range(40):
                    if pg.evaluate("() => !!(window.JHUniSearch && window.JHUniSearch.open)"):
                        break
                    time.sleep(1)
                for q in QUERIES:
                    for dest in ("add", "chart"):
                        rows = pg.evaluate(SEARCH, [q, dest])
                        found[(q, dest)] = rows
                        r.log("[%s] %-18s -> %s" % (dest, q, " | ".join("%s (%s)" % (x["id"], x["text"][:40]) for x in rows[:4]) or "NOTHING"))
                r.log("page errors: %d %s" % (len(errs), errs[:3]))
                ph = b.new_page(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True)
                ph.goto(BASE + "/chart.html", wait_until="domcontentloaded", timeout=90000)
                for _ in range(40):
                    if ph.evaluate("() => !!(window.JHUniSearch && window.JHUniSearch.open)"):
                        break
                    time.sleep(1)
                for q in ("us10y", "dxy", "ice boa semiworst", "spx", "es1!"):
                    rows = ph.evaluate(SEARCH, [q, "add"])
                    r.log("[phone add] %-18s -> %s" % (q, " | ".join("%s (%s)" % (x["id"], x["text"][:40]) for x in rows[:3]) or "NOTHING"))
                r.log("phone shot saved: %s" % bool(ph.screenshot(path="/tmp/std_phone.png")))
                b.close()
        except Exception as exc:  # noqa: BLE001
            r.log("browser part failed: %s" % str(exc)[:200])
        tops = sorted({rows[0]["id"] for rows in found.values() if rows and rows[0].get("id")})
        if tops:
            r.section("4. does each query's first row price")
            tq = quote(tops)
            for t in tops:
                q = tq.get(t) or {}
                r.log("%-24s %s %s last=%s %s" % (t, "OK " if q.get("ok") else "-- ", (q.get("name") or "")[:50], q.get("last"), q.get("last_date") or ""))
        r.kv(names=len(NAMES), priced=ok, queries=len(QUERIES))
        r.ok("probe done")


if __name__ == "__main__":
    main()
