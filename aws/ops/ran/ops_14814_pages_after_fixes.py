#!/usr/bin/env python3
"""ops 14814 - the corrected pages in a real browser, desktop and phone: what each now says, script errors, and the notice on pages
that load a stopped file. Read-only; a made-up sign-in, no account touched. Pictures go to data/ops/system-check/shots.json."""
from pathlib import Path
import asyncio
import base64
import json
import re
import subprocess
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_14814_pages_after_fixes"
BASE = "https://justhodl.ai"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
# page: [parts to read, how many letters of each]
LOOK = {
    "decisions.html": (["#dd-head", "#dd-meter", "#dd-tiles", "#dd-record"], 700), "live-scorecard.html": (["#ls-log", "#ls-changes", "#ls-calls"], 700),
    "sell.html": (["#s-now", "#sr-breadth", "#s-signals"], 600), "buy-check.html": (["#bc-gate", "#bc-macro"], 500), "buy-screener.html": (["main"], 900),
    "pick-models.html": (["#pm-risk", "#pm-stocks"], 900), "proven-tools.html": (["#pt-tiles", "#pt-proven", "#pt-changes"], 900),
    "proven-portfolio.html": (["#gate", "#k-nav", "#k-alpha", "#k-spy", "#book"], 500), "theme-heat.html": (["#s-today", "#s-themes"], 700),
    "readthrough.html": (["#hero", "#picks"], 500), "auction-crisis.html": (["main"], 700), "crypto-confluence.html": (["main"], 700),
    "best-trades.html": (["main"], 900), "combined-score.html": (["main"], 700), "alarm-board.html": (["main"], 700), "strong.html": (["main"], 600),
    "top-signals.html": (["main"], 600), "engine-leaderboard.html": (["main"], 600), 
    "desk.html": (["#jh-stopped-files"], 400), "track-record.html": (["#jh-stopped-files"], 400), "signals.html": (["#jh-stopped-files", "#rotation-map"], 500),
    "portfolio.html": (["#jh-stopped-files"], 400), "data.html": (["#jh-data-feeds"], 700), "index.html": (["#jh-stopped-files", "main"], 500)}
PHONE = ["decisions.html", "sell.html", "pick-models.html", "proven-tools.html", "live-scorecard.html", "buy-check.html", "desk.html"]
READ = """([sels, n]) => { const o = {}; for (const s of sels) { const e = document.querySelector(s); o[s] = e ? (e.innerText || '').replace(/\\s+/g, ' ').slice(0, n) : null; }
  o.wide = document.documentElement.scrollWidth - document.documentElement.clientWidth; o.notice = !!document.querySelector('#jh-stopped-files');
  o.bad = ((document.body.innerText || '').match(/\\bNaN\\b|\\bundefined\\b|\\[object Object\\]/g) || []).length;
  o.stuck = [...document.querySelectorAll('body *')].filter(e => e.children.length === 0 && /^\\s*(loading|fetching)\\b.{0,60}$/i.test(e.textContent || '') && e.getBoundingClientRect().height > 0).length; return o; }"""


async def go(log, held, shots):
    from playwright.async_api import async_playwright
    async with async_playwright() as p:
        try:
            br = await p.chromium.launch(channel="chrome", headless=True)
        except Exception:  # noqa: BLE001
            subprocess.run([sys.executable, "-m", "playwright", "install", "chromium", "--with-deps"], check=False)
            br = await p.chromium.launch(headless=True)
        sem = asyncio.Semaphore(5)

        async def one(path, phone):
            async with sem:
                ctx = await br.new_context(viewport={"width": 390, "height": 844} if phone else {"width": 1440, "height": 950}, user_agent=UA, is_mobile=phone, has_touch=phone)
                await ctx.add_init_script(held)
                page = await ctx.new_page()
                errs = []
                page.on("pageerror", lambda e: errs.append(str(e)[:140]))
                out = {}
                try:
                    await page.goto("%s/%s" % (BASE, path), wait_until="domcontentloaded", timeout=45000)
                    for _ in range(6):
                        await page.wait_for_timeout(5000)
                        out = await page.evaluate(READ, list(LOOK[path]))
                        if not out["stuck"] and any(isinstance(v, str) and len(v) > 40 for v in out.values()):
                            break
                    if path == "pick-models.html":
                        out["order buttons"] = await page.evaluate("""async () => { const b = [...document.querySelectorAll('button')].filter(x => /distance/i.test(x.textContent));
                          if (!b.length) return 'none'; b[0].click(); await new Promise(r => setTimeout(r, 600)); const h = b[0].closest('section') || document.body;
                          return [...h.querySelectorAll('tbody tr')].slice(0, 6).map(r => r.innerText.replace(/\\s+/g, ' ').slice(0, 90)); }""")
                    shots[("phone-" if phone else "") + path] = base64.b64encode(await page.screenshot(type="jpeg", quality=45, full_page=False)).decode()
                except Exception as e:  # noqa: BLE001
                    out["failed"] = str(e)[:160]
                await ctx.close()
                return ("phone " if phone else "") + path, errs, out

        jobs = [one(x, False) for x in LOOK if (ROOT / x).exists()] + [one(x, True) for x in PHONE if (ROOT / x).exists()]
        for name, errs, out in await asyncio.gather(*jobs):
            log("%s: errors %s; %s" % (name, errs, json.dumps(out, ensure_ascii=False)))
        ctx = await br.new_context(viewport={"width": 1440, "height": 950}, user_agent=UA)
        await ctx.add_init_script(held)
        page = await ctx.new_page()
        errs = []
        page.on("pageerror", lambda e: errs.append(str(e)[:140]))
        await page.goto(BASE + "/chart.html?symbol=AAPL", wait_until="domcontentloaded", timeout=60000)
        await page.wait_for_timeout(15000)
        got = await page.evaluate("""async () => { if (!window.JHInstVol) return 'no module'; const x = await window.JHInstVol.of('AAPL');
          return {ats: x.ats, week: x.meta.ats_week, src: x.meta.ats_src, verdict: x.conf.verdict}; }""")
        log("chart AAPL off-exchange: %s; script errors %s" % (json.dumps(got), errs))
        shots["chart.html"] = base64.b64encode(await page.screenshot(type="jpeg", quality=45)).decode()
        await br.close()


def main():
    import boto3
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 14814 - the corrected pages in a browser")
        try:
            import playwright  # noqa: F401
        except ImportError:
            subprocess.run([sys.executable, "-m", "pip", "install", "-q", "playwright"], check=True)
        cfg = urllib.request.urlopen(urllib.request.Request(BASE + "/auth-config.js", headers={"User-Agent": UA}), timeout=30).read().decode("utf-8", "replace")
        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", cfg) or [None, "none"])[1]
        held = ("try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, "
                "token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref)
        shots = {}
        asyncio.run(go(r.log, held, shots))
        boto3.client("s3", region_name="us-east-1").put_object(Bucket="justhodl-dashboard-live", Key="data/ops/system-check/shots.json",
                                                               Body=json.dumps(shots).encode(), ContentType="application/json", CacheControl="no-cache")
        r.log("pictures kept: %d" % len(shots))
    return 0


if __name__ == "__main__":
    sys.exit(main())
