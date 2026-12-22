#!/usr/bin/env python3
"""ops 14819 - read only: why three pages cannot read their engine from a browser although it answers (tax plan, wealth plan,
options flow): how many times each answer names who may read it, and what the browser itself says."""
from pathlib import Path
import asyncio
import subprocess
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

U = {"tax-plan.html": "a2orhvvfva3kh5r6jx5soijcbm0uecuw", "wealth-plan.html": "tgo66l3w3s2trxoizqowfwvo240wclyw", "flow.html": "g65enkjk3uu4woaoy764ow3q340sppvg"}


async def browser(log):
    from playwright.async_api import async_playwright
    async with async_playwright() as p:
        br = await p.chromium.launch(headless=True)
        for page in U:
            pg = await br.new_page()
            pg.on("console", lambda m: log("%s console: %s" % (page, m.text[:300])) if "lambda-url" in m.text or "CORS" in m.text else None)
            pg.on("requestfailed", lambda r: log("%s failed: %s %s" % (page, r.method, r.failure)) if "lambda-url" in r.url else None)
            pg.on("response", lambda r: log("%s answer: %s %s" % (page, r.request.method, r.status)) if "lambda-url" in r.url else None)
            await pg.goto("https://justhodl.ai/" + page, wait_until="domcontentloaded", timeout=45000)
            await pg.wait_for_timeout(25000)
            await pg.close()
        await br.close()


def main():
    with report("ops_14819_double_headers") as r:
        for page, k in U.items():
            for method in ("GET", "OPTIONS"):
                q = urllib.request.Request("https://%s.lambda-url.us-east-1.on.aws/" % k, method=method, headers={"Origin": "https://justhodl.ai", "Access-Control-Request-Method": "POST", "Access-Control-Request-Headers": "content-type"})
                try:
                    a = urllib.request.urlopen(q, timeout=60)
                except urllib.error.HTTPError as e:
                    a = e
                r.log("%s %s %s: %s" % (page, method, a.status, [(h, v) for h, v in a.headers.items() if h.lower().startswith("access-control")]))
        subprocess.run([sys.executable, "-m", "pip", "install", "-q", "playwright"], check=False)
        subprocess.run([sys.executable, "-m", "playwright", "install", "--with-deps", "chromium"], check=False, capture_output=True)
        asyncio.run(browser(r.log))
    return 0


if __name__ == "__main__":
    sys.exit(main())
