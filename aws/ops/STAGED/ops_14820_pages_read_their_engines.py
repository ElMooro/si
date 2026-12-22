#!/usr/bin/env python3
"""ops 14820 - the pages that call an engine at its own address read it again (tax plan, wealth plan, options flow, screener, edge)"""
from pathlib import Path
from datetime import datetime
import asyncio
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

AFTER = datetime.fromisoformat("2026-12-22T04:29:32+00:00")
FN = {"tax-plan.html": "tax-plan", "wealth-plan.html": "wealth-plan", "flow.html": "options-flow", "screener/": "stock-screener", "edge.html": "edge-engine"}


async def browser(r, bad):
    from playwright.async_api import async_playwright
    async with async_playwright() as p:
        br = await p.chromium.launch(headless=True)
        for page in FN:
            seen = {"answers": [], "blocked": []}
            pg = await br.new_page(viewport={"width": 1440, "height": 950})
            pg.on("console", lambda m, s=seen: s["blocked"].append(m.text[:160]) if "CORS" in m.text else None)
            pg.on("response", lambda x, s=seen: s["answers"].append("%s %s" % (x.request.method, x.status)) if "lambda-url" in x.url else None)
            await pg.goto("https://justhodl.ai/" + page, wait_until="domcontentloaded", timeout=45000)
            await pg.wait_for_timeout(30000)
            text = await pg.evaluate("() => (document.body.innerText || '').replace(/\\s+/g, ' ')")
            r.log("%s: %s; failed words %s; %s" % (page, seen, [w for w in ("Failed to fetch", "Error:") if w in text], text[400:1100]))
            if seen["blocked"] or "Failed to fetch" in text:
                bad.append(page)
            await pg.close()
        await br.close()


def main():
    import boto3
    lam, bad = boto3.client("lambda", region_name="us-east-1"), []
    with report("ops_14820_pages_read_their_engines") as r:
        end = time.time() + 2700
        for f in FN.values():
            while True:
                c = lam.get_function_configuration(FunctionName="justhodl-" + f)
                if datetime.strptime(c["LastModified"], "%Y-%m-%dT%H:%M:%S.%f%z") >= AFTER and c.get("LastUpdateStatus") == "Successful":
                    break
                if time.time() > end:
                    r.fail("%s: new code not there" % f)
                    return 1
                time.sleep(20)
        subprocess.run([sys.executable, "-m", "pip", "install", "-q", "playwright"], check=False)
        subprocess.run([sys.executable, "-m", "playwright", "install", "--with-deps", "chromium"], check=False, capture_output=True)
        asyncio.run(browser(r, bad))
        if bad:
            r.fail("still refused: %s" % bad)
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
