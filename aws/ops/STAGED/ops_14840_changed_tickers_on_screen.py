#!/usr/bin/env python3
"""ops 14840 - changed tickers on the live site: the series lane of every watchlist row whose ticker changed, and the watchlist and chart in a browser"""
from pathlib import Path
import asyncio
import json
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_14840_changed_tickers_on_screen"
B = "https://justhodl.ai/"
P = "https://justhodl-data-proxy.raafouis.workers.dev"
H = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131 Safari/537.36 jh-ops", "Origin": "https://justhodl.ai", "Referer": "https://justhodl.ai/"}
VEN = ("NASDAQ", "NYSE", "AMEX", "NYSEARCA", "ARCA", "BATS", "CBOE", "OTC")


def get(u):
    try:
        with urllib.request.urlopen(urllib.request.Request(u, headers=H), timeout=90) as x:
            return json.loads(x.read())
    except urllib.error.HTTPError as e:
        return {"http": e.code}
    except Exception as e:  # noqa: BLE001
        return {"http": type(e).__name__}


async def look(r, bad):
    from playwright.async_api import async_playwright
    async with async_playwright() as p:
        br = await p.chromium.launch(headless=True)
        ctx = await br.new_context(viewport={"width": 1440, "height": 900})
        pg = await ctx.new_page()
        errs = []
        pg.on("pageerror", lambda e: errs.append(str(e)[:160]))
        await pg.goto(B + "chart.html?symbol=SPY", wait_until="domcontentloaded", timeout=45000)
        await pg.wait_for_timeout(15000)
        await pg.evaluate("""() => { const d = JSON.parse(localStorage.getItem('jh-tvwl-v1')); let best = null; for (const k in d.lists) { const it = d.lists[k].items || [];
          if (it.includes('NYSE:BK') && (!best || it.length < d.lists[best].items.length)) best = k; } d.active = best; localStorage.setItem('jh-tvwl-v1', JSON.stringify(d)); }""")
        await pg.reload(wait_until="domcontentloaded")
        await pg.wait_for_timeout(18000)
        await pg.evaluate("() => { const x = document.querySelector('.wl-row[data-id=\"NYSE:BK\"]'); if (x) x.scrollIntoView({block: 'center'}); }")
        await pg.wait_for_timeout(9000)
        v = await pg.evaluate("() => [...document.querySelectorAll('.wl-row')].filter(x => /:(BK|WBD|PSKY|EQR)$/.test(x.getAttribute('data-id'))).map(x => x.getAttribute('data-id') + ' = ' + x.innerText.replace(/\\s+/g, ' ').trim())")
        r.log("rows: %s" % v)
        ok = any("now BNY" in x for x in v)
        (r.ok if ok else r.warn)("a changed ticker says so in the watchlist")
        if not ok:
            bad.append("watchlist")
        await pg.evaluate("() => JHTvWatchlist.route('NYSE:BK')")      # what a press on the row runs
        await pg.wait_for_timeout(9000)
        s = await pg.evaluate("() => location.hash")
        r.log("after a press on the BK row: %s" % s)
        if "BNY" not in s:
            bad.append("press")
        await pg.goto(B + "chart.html?symbol=PSKY", wait_until="domcontentloaded", timeout=45000)
        await pg.wait_for_timeout(15000)
        r.log("chart opened on PSKY: %s" % await pg.evaluate("() => [document.title, (document.body.innerText.match(/PSKY[^\n]{0,120}/) || [''])[0]]"))
        r.log("page errors %s" % errs[:4])
        await br.close()


def main():
    bad = []
    with report(NAME) as r:
        r.heading("ops 14840 - changed tickers on the live site")
        S = "https://justhodl-dashboard-live.s3.us-east-1.amazonaws.com"
        for u in (P + "/data/ticker-changes.json", P + "/data/tv-watchlists.json", "https://justhodl.ai/data/ticker-changes.json"):
            d = get(u)
            r.log("%s: %s" % (u.split("/", 3)[2] + "/" + u.split("/", 3)[3], d.get("http") or list(d)[:4]))
        ren = get(S + "/data/ticker-changes.json").get("renamed") or {}
        ids = sorted({x for li in get(S + "/data/tv-watchlists.json").get("lists", []) for x in li.get("symbols") or []})
        good = 0
        for s in [x for x in ids if x.count(":") == 1 and x.split(":")[0] in VEN and x.split(":")[1] in ren]:
            j = get(P + "/series?id=" + urllib.parse.quote(s, safe="") + "&nocache=1")
            o = j.get("obs") or []
            fresh = bool(o) and str(o[-1][0]) >= "2026-12-18"
            good += fresh
            if not fresh:
                bad.append(s)
            r.log("%s > %s series to %s %s" % (s, ren[s.split(":")[1]]["to"], o[-1] if o else j.get("http"), j.get("topped_up")))
        r.log("series lane current: %d" % good)
        subprocess.run([sys.executable, "-m", "pip", "install", "-q", "playwright"], check=False)
        subprocess.run([sys.executable, "-m", "playwright", "install", "--with-deps", "chromium"], check=False, capture_output=True)
        asyncio.run(look(r, bad))
        if bad:
            r.fail("to look at: %s" % ", ".join(bad))
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
