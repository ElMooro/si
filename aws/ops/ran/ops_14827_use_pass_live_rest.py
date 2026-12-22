#!/usr/bin/env python3
"""ops 14827 - the rest of the use pass on the live site: ticker lookup on a phone, wide desktop tables, the market clock, a starred stock"""
from pathlib import Path
import asyncio
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_14827_use_pass_live_rest"
B = "https://justhodl.ai/"
PHONE = dict(viewport={"width": 412, "height": 915}, device_scale_factor=2, is_mobile=True, has_touch=True,
             user_agent="Mozilla/5.0 (Linux; Android 15; Pixel 9) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36 jh-ops")


async def look(r, bad):
    from playwright.async_api import async_playwright

    async def step(name, fn):
        try:
            ok, say = await fn()
            (r.ok if ok else r.warn)("%s: %s" % (name, str(say)[:900]))
        except Exception as e:  # noqa: BLE001
            ok = False
            r.warn("%s: %s" % (name, str(e)[:260]))
        if not ok:
            bad.append(name)

    async def opened(ctx, u, ms):
        pg = await ctx.new_page()
        await pg.goto(B + u, wait_until="domcontentloaded", timeout=45000)
        await pg.wait_for_timeout(ms)
        return pg
    async with async_playwright() as p:
        br = await p.chromium.launch(headless=True)
        ph, dk = await br.new_context(**PHONE), await br.new_context(viewport={"width": 1440, "height": 900})

        async def tickers():
            pg = await opened(ph, "engines-data.html", 6000)
            top = await pg.evaluate("() => document.getElementById('t360-body').innerText.replace(/\\s+/g, ' ')")
            await pg.fill("#ticker-input", "aapl")
            await pg.press("#ticker-input", "Enter")
            await pg.wait_for_timeout(5000)
            say = await pg.evaluate("() => document.getElementById('ticker-status').innerText + ' | ' + document.getElementById('ticker-result').innerText.slice(0, 400)")
            return "completed for AAPL" in say and "No record" not in say and "tickers indexed" in top, [top, say]
        await step("engine data page on a phone", tickers)

        async def widths():
            out = []
            for u in ("stock-buying.html", "fundamental-census.html", "top-signals.html", "bottom-signals.html"):
                pg = await opened(dk, u, 7000)
                out.append((u, await pg.evaluate("() => [document.documentElement.scrollWidth, document.querySelectorAll('table tr').length]")))
                await pg.close()
            return all(w[0] <= 1442 and w[1] > 3 for _, w in out), out
        await step("tables on a desktop screen", widths)

        async def clock():
            pg = await opened(dk, "chart-pro.html?symbol=SPY", 7000)
            v = await pg.evaluate("() => [document.getElementById('session-text').textContent, jhUsSession().state, jhUsSession(Date.parse('2026-12-25T16:00:00Z')).why, jhUsSession(Date.parse('2026-12-23T20:30:00Z')).state]")
            await pg.close()
            return v[2] == "Christmas Day" and v[3] == "open", v
        await step("market clock on the second chart", clock)

        async def star():
            pg = await opened(dk, "why.html?ticker=KO", 5000)
            await pg.evaluate("() => localStorage.setItem('justhodl_watchlist_v1', JSON.stringify(['ZZTOP']))")
            await pg.goto(B + "chart.html?symbol=SPY", wait_until="domcontentloaded", timeout=45000)
            await pg.wait_for_timeout(15000)
            v = await pg.evaluate("() => { const d = JSON.parse(localStorage.getItem('jh-tvwl-v1') || '{}'); return [d.order && d.order.indexOf('stars'), d.lists && d.lists.stars && d.lists.stars.items, typeof jhUsSession]; }")
            await pg.close()
            return v[1] == ["ZZTOP"] and v[2] == "function", v
        await step("a starred stock reaches the chart's watchlist", star)

        async def alerts():
            pg = await opened(dk, "alerts.html", 6000)
            return True, await pg.evaluate("() => document.getElementById('tg').textContent")
        await step("alerts page", alerts)
        await br.close()


def main():
    bad = []
    with report(NAME) as r:
        r.heading("ops 14827 - the rest of the use pass on the live site")
        subprocess.run([sys.executable, "-m", "pip", "install", "-q", "playwright"], check=False)
        subprocess.run([sys.executable, "-m", "playwright", "install", "--with-deps", "chromium"], check=False, capture_output=True)
        asyncio.run(look(r, bad))
        if bad:
            r.fail("to look at: %s" % ", ".join(bad))
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
