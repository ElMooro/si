#!/usr/bin/env python3
"""ops 8901 - read-only: does Yahoo's option chain answer an honest client that holds a Yahoo session cookie + crumb?

ops 8900 found every stock/index chain refused (Cboe 403, Alpaca keys absent, Massive 403) and Yahoo's options route
answering 401 "Invalid Crumb" without a session. Yahoo is already a source across the system (charts, top band).
This probe opens a session the way Yahoo's own API expects (cookie from fc.yahoo.com, crumb from getcrumb) with an
honest client name, then counts what one chain carries (open interest, implied vol) for SPY, ^SPX and AAPL.
Prints no cookie or crumb.
"""
from pathlib import Path
import http.cookiejar, json, sys, time, urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_8901_yahoo_options_session_probe"


def main():
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 8901 - Yahoo option chain with a session")
        for ua in ["JustHodl.ai research (personal, non-commercial)", "Mozilla/5.0 (compatible; JustHodl.ai research)"]:
            r.section("client name: %s" % ua)
            jar = http.cookiejar.CookieJar()
            op = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(jar))
            op.addheaders = [("User-Agent", ua), ("Accept", "application/json,text/plain,*/*")]
            for u in ["https://fc.yahoo.com/", "https://finance.yahoo.com/"]:
                try:
                    with op.open(u, timeout=20) as resp:
                        r.log("open %s status=%s" % (u, resp.status))
                except urllib.error.HTTPError as e:
                    r.log("open %s status=%s" % (u, e.code))
                except Exception as e:  # noqa: BLE001
                    r.log("open %s %s" % (u, type(e).__name__))
                r.log("cookies held: %s" % sorted({c.name for c in jar}))
                if any(c.name in ("A3", "A1", "B") for c in jar):
                    break
            crumb = ""
            for host in ["query2", "query1"]:
                try:
                    with op.open("https://%s.finance.yahoo.com/v1/test/getcrumb" % host, timeout=20) as resp:
                        crumb = resp.read().decode().strip()
                        r.log("getcrumb %s status=%s len=%d" % (host, resp.status, len(crumb)))
                        break
                except urllib.error.HTTPError as e:
                    r.log("getcrumb %s status=%s" % (host, e.code))
                except Exception as e:  # noqa: BLE001
                    r.log("getcrumb %s %s" % (host, type(e).__name__))
            if not crumb:
                continue
            for sym in ["SPY", "%5ESPX", "AAPL", "NVDA"]:
                try:
                    t0 = time.time()
                    with op.open("https://query2.finance.yahoo.com/v7/finance/options/%s?crumb=%s" % (sym, urllib.parse.quote(crumb)), timeout=25) as resp:
                        d = json.loads(resp.read())
                    res = d["optionChain"]["result"][0]
                    q = res.get("quote") or {}
                    ex = res.get("expirationDates") or []
                    o = (res.get("options") or [{}])[0]
                    calls, puts = o.get("calls") or [], o.get("puts") or []
                    rows = calls + puts
                    r.ok("%s spot=%s exps=%d first_exp=%s calls=%d puts=%d oi>0=%d iv>0=%d %.1fs sample=%s" % (
                        sym, q.get("regularMarketPrice"), len(ex), o.get("expirationDate"), len(calls), len(puts),
                        sum(1 for x in rows if (x.get("openInterest") or 0) > 0), sum(1 for x in rows if (x.get("impliedVolatility") or 0) > 0.0001),
                        time.time() - t0, {k: rows[len(rows)//2].get(k) for k in ("contractSymbol", "strike", "lastPrice", "bid", "ask", "volume", "openInterest", "impliedVolatility", "lastTradeDate")} if rows else None))
                    if len(ex) > 3:
                        with op.open("https://query2.finance.yahoo.com/v7/finance/options/%s?date=%d&crumb=%s" % (sym, ex[3], urllib.parse.quote(crumb)), timeout=25) as resp:
                            d2 = json.loads(resp.read())
                        o2 = (d2["optionChain"]["result"][0].get("options") or [{}])[0]
                        r.log("  %s 4th expiry %s calls=%d puts=%d" % (sym, ex[3], len(o2.get("calls") or []), len(o2.get("puts") or [])))
                except urllib.error.HTTPError as e:
                    r.log("%s options status=%s" % (sym, e.code))
                except Exception as e:  # noqa: BLE001
                    r.log("%s options %s" % (sym, type(e).__name__))
                time.sleep(0.5)
            return


if __name__ == "__main__":
    import urllib.parse
    main()
