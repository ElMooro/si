#!/usr/bin/env python3
"""ops 14825 - the use pass, proven on the live site: a phone, then a desktop"""
from pathlib import Path
import asyncio
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_14825_use_pass_live"
B = "https://justhodl.ai/"
PHONE = dict(viewport={"width": 412, "height": 915}, device_scale_factor=2, is_mobile=True, has_touch=True,
             user_agent="Mozilla/5.0 (Linux; Android 15; Pixel 9) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36 jh-ops")
WIDE = ["earnings.html", "portfolio.html", "accuracy.html", "blackswan-watch.html", "bottom-signals.html", "compounders.html", "commodities/", "euro/", "rotation-chains.html", "ofr.html", "flow.html"]


async def look(r, bad):
    from playwright.async_api import async_playwright

    async def step(name, fn):
        try:
            v = await fn()
            ok = v is True or (isinstance(v, tuple) and v[0])
            (r.ok if ok else r.warn)("%s: %s" % (name, v if not isinstance(v, tuple) else v[1]))
        except Exception as e:  # noqa: BLE001
            ok = False
            r.warn("%s: %s" % (name, str(e)[:260]))
        if not ok:
            bad.append(name)
    async with async_playwright() as p:
        br = await p.chromium.launch(headless=True)
        ph = await br.new_context(**PHONE)

        async def widths():
            out = []
            for u in WIDE:
                pg = await ph.new_page()
                await pg.goto(B + u, wait_until="domcontentloaded", timeout=45000)
                await pg.wait_for_timeout(6000)
                out.append((u, await pg.evaluate("() => document.documentElement.scrollWidth")))
                await pg.close()
            return all(w <= 414 for _, w in out), out
        await step("pages stay inside a phone's screen", widths)

        async def moved():
            pg = await ph.new_page()
            out = []
            for u in ("best-setups.html", "no-such-page-here.html"):
                x = await pg.goto(B + u, wait_until="domcontentloaded", timeout=45000)
                await pg.wait_for_timeout(2500)
                out.append((u, x.status if x else None, pg.url.replace(B, "/"), (await pg.title())[:60]))
            await pg.close()
            return out[0][2].startswith("/master-board") and out[1][1] == 404, out
        await step("old and wrong addresses", moved)

        async def tickers():
            pg = await ph.new_page()
            await pg.goto(B + "engines-data.html", wait_until="domcontentloaded", timeout=45000)
            await pg.wait_for_timeout(6000)
            top = await pg.evaluate("() => document.getElementById('t360-body').innerText.replace(/\\s+/g, ' ')")
            await pg.fill("#ticker-input", "aapl")
            await pg.press("#ticker-input", "Enter")
            await pg.wait_for_timeout(5000)
            say = await pg.evaluate("() => document.getElementById('ticker-status').innerText + ' | ' + document.getElementById('ticker-result').innerText.slice(0, 220)")
            await pg.close()
            return "completed for AAPL" in say and "tickers indexed" in top and "404" not in top, [top, say]
        await step("engine data page on a phone", tickers)

        async def chart():
            pg = await ph.new_page()
            await pg.goto(B + "chart.html?symbol=SPY", wait_until="domcontentloaded", timeout=45000)
            await pg.wait_for_timeout(15000)
            fold = await pg.evaluate("() => { const f = document.querySelector('.jhfu-fold'); return [!!f && getComputedStyle(f).display, document.documentElement.classList.contains('jhfu-folded')]; }")
            await pg.locator(".jhfu-fold").first.tap()
            await pg.wait_for_timeout(800)
            icon = await pg.locator('[data-q="ind:xgarch"]').first.is_visible()
            await pg.locator("#btn-watch").tap()
            await pg.wait_for_timeout(1500)
            await pg.locator(".wl-shut").tap()
            await pg.wait_for_timeout(900)
            shut = await pg.evaluate("() => !document.getElementById('watch').classList.contains('is-open')")
            await pg.evaluate("() => { const b = [...document.querySelectorAll('button')].find(x => x.textContent.trim() === 'W' && x.offsetParent && !x.closest('#legend')); if (b) b.click(); }")
            await pg.wait_for_timeout(3000)
            await pg.goto(B + "watchlist.html", wait_until="domcontentloaded", timeout=45000)
            await pg.goto(B + "chart.html", wait_until="domcontentloaded", timeout=45000)
            await pg.wait_for_timeout(15000)
            tf = await pg.evaluate("() => (typeof S !== 'undefined' && S.tf) || (typeof tf !== 'undefined' && tf) || (document.querySelector('#tfbar .on,#tabs .on,.tf.on') || {}).textContent || ''")
            await pg.close()
            return fold[0] not in (False, "none") and fold[1] and icon and shut, dict(fold=fold, icon_reachable=icon, watchlist_closes=shut, frame_after_return=tf)
        await step("phone chart", chart)
        dk = await br.new_context(viewport={"width": 1440, "height": 900})

        async def desk():
            pg = await dk.new_page()
            await pg.goto(B + "chart.html?symbol=SPY", wait_until="domcontentloaded", timeout=45000)
            await pg.wait_for_timeout(12000)
            v = await pg.evaluate("() => { const f = document.querySelector('.jhfu-fold'); return f ? getComputedStyle(f).display : 'absent'; }")
            await pg.close()
            return v == "none", "fold button on a wide screen: " + v
        await step("desktop chart keeps its rows", desk)

        async def flow():
            pg = await dk.new_page()
            await pg.goto(B + "flow.html", wait_until="domcontentloaded", timeout=45000)
            await pg.wait_for_timeout(20000)
            t = await pg.evaluate("() => document.body.innerText.replace(/\\s+/g, ' ')")
            await pg.close()
            return "COMPLACENCY" not in t.upper(), t[300:900]
        await step("options flow page", flow)
        await br.close()


def main():
    bad = []
    with report(NAME) as r:
        r.heading("ops 14825 - the use pass on the live site")
        subprocess.run([sys.executable, "-m", "pip", "install", "-q", "playwright"], check=False)
        subprocess.run([sys.executable, "-m", "playwright", "install", "--with-deps", "chromium"], check=False, capture_output=True)
        asyncio.run(look(r, bad))
        if bad:
            r.fail("to look at: %s" % ", ".join(bad))
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
