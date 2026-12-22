#!/usr/bin/env python3
"""ops 14822 - press every control the way a person does, on a phone with touch and on a desktop: the main chart (each button, then what
it opens), the second chart and the pages used most. Notes what does nothing, what is covered by a box, what does not stay and what
fails without a message. Read-only: every request that writes is stopped in the test browser. Full list in S3 data/ops/system-check/press-*.json."""
from pathlib import Path
import asyncio
import json
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
import _press as P  # noqa: E402

NAME = "ops_14822_press_chart_and_key_pages"
KEY = [("chart.html?symbol=SPY", 170, 5), ("chart-pro.html?symbol=SPY", 90, 2)]
PAGES = ["index.html", "decisions.html", "sell.html", "best-trades.html", "buy-check.html", "buy-screener.html", "pick-models.html", "proven-tools.html", "proven-portfolio.html",
         "live-scorecard.html", "theme-heat.html", "my-heatmap.html", "heatmap.html", "universe-heatmap.html", "market-map.html", "portfolio.html", "my-portfolio.html", "portfolio-lab.html", "portfolio-manager.html", "risk-engine.html", "risk-sizer.html", "factor-risk.html", "portfolio-builder.html", "risk-reward.html", "asset-picker.html",
         "opportunity-finder.html", "combined-score.html", "regime-board.html", "quant-tools.html", "alarm-board.html", "crisis-score.html", "watchlist.html", "watchlists.html", "screener.html",
         "bb-go.html", "tv-watchlist-tape.html", "alerts.html", "engine-data.html", "earnings.html", "econ-calendar.html", "crypto-pressure.html", "smart-money-footprints.html", "data.html", "workspace.html", "why.html?ticker=NVDA",
         "sector-tilt.html", "etf-holdings-desk.html", "retail-flow.html", "momentum-map.html", "money-flow-map.html", "dollar-indexes.html", "securities-held-outright.html", "unemployment.html", "institutional-money.html"]


def key(c):
    return "%s|%s|%s|%s" % (c["tag"], c["el"], c["label"], c["where"])


async def open_page(br, dev, held, url, settle):
    ctx = await br.new_context(**dev)
    await ctx.add_init_script(held)
    await ctx.add_init_script(P.HOOK)
    page = await ctx.new_page()
    page.set_default_timeout(20000)
    w = P.Watch(page)
    await w.guard(ctx)
    await page.goto("%s/%s" % (P.BASE, url), wait_until="domcontentloaded", timeout=60000)
    await page.wait_for_timeout(settle * 1000)
    if not await page.evaluate("() => !!window.__jp"):
        await page.evaluate(P.HOOK)
    await page.wait_for_timeout(2500)
    await page.evaluate(P.QUIET)
    return ctx, page, w


async def worker(br, dev, held, url, touch, k, of, most, deep, settle, out, end):
    ctx, page, w = await open_page(br, dev, held, url, settle)
    base = [c for c in await page.evaluate(P.LIST, most * 2)][:most]
    if k == 0:
        out.append({"c": "(page)", "n": len(base), "load": w.take(), "listed": [[c["label"][:30], c["el"][:24], c["x"], c["y"], c["w"], c["h"]] for c in base]})
    known = {key(c) for c in base}
    mine = [c for i, c in enumerate(base) if i % of == k]
    fresh = True
    for c0 in mine:
        if time.time() > end:
            out.append({"c": c0["label"], "r": "no time"})
            continue
        if P.SKIP.search(c0["label"]):
            continue
        for turn in range(2):
            try:
                if not fresh:
                    await ctx.close()
                    ctx, page, w = await open_page(br, dev, held, url, settle)
                    await page.evaluate(P.LIST, most * 2)
                now = {key(c): c for c in await page.evaluate(P.LIST, most * 2)}
                c = now.get(key(c0))
                if not c:
                    got = {"r": "not there again"}
                    fresh = False
                    continue
                got = await P.press(page, w, c, touch, wait=1200, hold=3500 if deep else 0)
                if got["r"] in ("covered", "cannot press", "left the page") and turn == 0:
                    first, fresh = got, False
                    if got["r"] != "left the page":
                        continue
                if got["r"] == "dead" and turn == 0:
                    g2 = await P.press(page, w, c, touch, wait=3000)
                    got = g2 if g2["r"] != "dead" else got
                break
            except Exception as e:  # noqa: BLE001
                got = {"r": "test failed", "by": str(e)[:160]}
                fresh = False
        row = {"c": c0["label"], "el": c0["el"], "cls": c0["cls"], "tag": c0["tag"], "in": c0["where"], "box": [c0["x"], c0["y"], c0["w"], c0["h"]], **got}
        out.append(row)
        if got["r"] in ("left the page", "test failed", "covered", "cannot press"):
            fresh = False
            continue
        if deep:
            try:
                new = [x for x in await page.evaluate(P.LIST, most * 2) if key(x) not in known][:deep * 6]
                for x in new:
                    if P.SKIP.search(x["label"]) or time.time() > end:
                        continue
                    g = await P.press(page, w, x, touch, wait=900, hold=0)
                    if g["r"] in ("covered", "gone before", "cannot press"):
                        again = {key(z): z for z in await page.evaluate(P.LIST, most * 2)}
                        if key(c0) in again and key(x) not in again:
                            await P.press(page, w, again[key(c0)], touch, wait=900)
                            again = {key(z): z for z in await page.evaluate(P.LIST, most * 2)}
                        if key(x) in again:
                            g = await P.press(page, w, again[key(x)], touch, wait=900)
                    out.append({"c": c0["label"] + " > " + x["label"], "el": x["el"], "cls": x["cls"], "tag": x["tag"], "in": x["where"], "box": [x["x"], x["y"], x["w"], x["h"]], **g})
                    if g["r"] == "left the page":
                        break
            except Exception as e:  # noqa: BLE001
                out.append({"c": c0["label"] + " > ", "r": "test failed", "by": str(e)[:160]})
            fresh = not new
        else:
            fresh = not (got.get("what") and any("overlay" in s or "modal" in s or "drawer" in s for s in got["what"]))
    await ctx.close()


async def go(log):
    from playwright.async_api import async_playwright
    t0 = time.time()
    res = {}
    async with async_playwright() as p:
        subprocess.run([sys.executable, "-m", "playwright", "install", "chromium"], check=False, stdout=subprocess.DEVNULL)
        try:
            br = await p.chromium.launch(channel="chrome", headless=True)
        except Exception:  # noqa: BLE001
            br = await p.chromium.launch(headless=True)
        held = P.held()
        sem = asyncio.Semaphore(7)

        async def one(url, dev, touch, k, of, most, deep, settle, end):
            async with sem:
                tag = ("phone " if touch else "desk ") + url
                try:
                    await worker(br, dev, held, url, touch, k, of, most, deep, settle, res.setdefault(tag, []), end)
                except Exception as e:  # noqa: BLE001
                    res.setdefault(tag, []).append({"c": "(page)", "r": "test failed", "by": str(e)[:200]})

        mode = json.loads((ROOT / "aws/ops/STAGED/ops_14822_mode.json").read_text())
        jobs = []
        if mode["what"] == "charts":
            for url, most, deep in KEY:
                for dev, touch in ((P.PHONE, True), (P.DESK, False)):
                    jobs += [one(url, dev, touch, k, 5, most, deep, 9, t0 + 2700) for k in range(5)]
        else:
            for url in PAGES:
                if (ROOT / url.split("?")[0]).exists():
                    jobs.append(one(url, P.PHONE, True, 0, 1, 45, 0, 7, t0 + 3000))
                else:
                    log("no such page: " + url)
        await asyncio.gather(*jobs)
        await br.close()
    return mode["what"], res


def main():
    import boto3
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 14822 - press everything")
        try:
            import playwright  # noqa: F401
        except ImportError:
            subprocess.run([sys.executable, "-m", "pip", "install", "-q", "playwright"], check=True)
        what, res = asyncio.run(go(r.log))
        boto3.client("s3", region_name="us-east-1").put_object(Bucket="justhodl-dashboard-live", Key="data/ops/system-check/press-%s.json" % what,
                                                               Body=json.dumps(res).encode(), ContentType="application/json", CacheControl="no-cache")
        for tag, rows in sorted(res.items()):
            n = {}
            for x in rows:
                n[x.get("r", "page")] = n.get(x.get("r", "page"), 0) + 1
            r.log("%s: %s" % (tag, json.dumps(n)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
