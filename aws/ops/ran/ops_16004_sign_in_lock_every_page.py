"""ops 16004 - the sign-in lock rehearsed on every page of the site, while it is still switched off.

First what a browser gets (Khalid, 2026-12-23: "nothing should show up on the website. You can only see the syetem in the
desktop app"), what the app gets before a sign-in, and whether the one-time code can be e-mailed. Then every page.

Every page of the repository is opened signed in, with one header only we can send that makes the door behave as if it
were on. A page that fails, or asks for something around the door, is listed (encrypted, checks/sealed_report.py) and is
opened once more the ordinary way to tell the door's faults from faults the page already had. GET only."""
from collections import Counter
from pathlib import Path
import asyncio
import os
import re
import subprocess
import sys
import threading
import time
import traceback
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402
import boto3  # noqa: E402
from botocore.config import Config  # noqa: E402

import jh_pass  # noqa: E402

OPENER = urllib.request.build_opener()
OPEN = getattr(jh_pass, "plain_open", None)                       # a request that does not say who we are

SITE = "https://justhodl.ai/"
SKIP = {"aws", "tests", "archive", "desktop", "mobile", "chrome-extension", "cloudflare", "scripts", "docs", "node_modules", "_site", "config", "data"}
ONLY = ["index.html", "chart.html", "composite/index.html", "engines.html", "workspace.html", "futures-curves.html", "debt-due.html", "value-bands.html", "world-curves.html"]   # [] = every page (the first run, 2026-12-23: 701 of 704 as before)
LIMIT = 170 if ONLY else 1500                                       # seconds
WRITES = re.compile(r"/(?:brain|journal|userdata|watchlist)\b")
out = []


def say(*a):
    out.append(" ".join(str(x) for x in a))


def pages():
    got = [p.relative_to(ROOT).as_posix() for p in list(ROOT.glob("*.html")) + list(ROOT.glob("*/*.html"))]
    return sorted(p for p in got if p.split("/")[0] not in SKIP and not p.startswith("."))


def plain(url, headers, tries=3):
    """A connection cut half way is asked again; the last time it counts as no answer (0)."""
    for k in range(tries):
        try:
            return _plain(url, headers)
        except OSError:
            time.sleep(3 * (k + 1))
    return 0, b""


def _plain(url, headers):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 Chrome/131.0", "Accept": "text/html", "Sec-Fetch-Mode": "navigate", **headers})
    try:
        with OPEN(OPENER, req, None, 40) as f:
            return f.status, f.read(300000)
    except urllib.error.HTTPError as e:
        return e.code, e.read(300000)


def outside(door):
    """A browser, a browser holding the owner's cookie, and the app before anybody signed in."""
    wrong = 0
    ck = {"Cookie": door.NAME + "=" + door.cookie_value()}
    proxy = "https://justhodl-data-proxy.raafouis.workers.dev"
    for u in (SITE, SITE + "chart.html", SITE + "jh-chart-engine.js", SITE + "desktop/registry.json", SITE + "sitemap.xml", SITE + "robots.txt", SITE + "_door/", SITE + "_door/status",
              SITE + "data/report.json", SITE + "api/v1/x", proxy + "/data/report.json", proxy + "/series?id=fred:DGS10", proxy + "/", "https://api.justhodl.ai/"):
        re_ = door.headers_for(u, rehearse=True, app=False)
        row = []
        for h in (re_, {**re_, **ck}, door.headers_for(u, rehearse=True)):
            code, body = plain(u, h)
            row.append("%s/%d" % (code, len(body)))
            if "x-jh-app" not in h and ((code not in (0, 401, 404) and not u.endswith("robots.txt")) or (not u.endswith("robots.txt") and re.search(rb"justhodl|<script|sign", body, re.I))):
                wrong += 1
                say("   shows", body[:900])
        say("outside %-66s browser %s | browser + cookie %s | app, not signed in %s" % (u[:66], *row))
    say("installer in a browser", plain(SITE + "data/desktop/JustHodl-Setup.exe", {**door.headers_for(SITE, rehearse=True, app=False), "Range": "bytes=0-99"})[0])
    say("something shown outside:", wrong)
    say("code by e-mail:", boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=60)).invoke(FunctionName="justhodl-door-relay", Payload=b'{"ping":true}')["Payload"].read().decode())
    return wrong


async def sweep(door, todo, on, tabs, wait):
    from playwright.async_api import async_playwright
    got = {}
    async with async_playwright() as pw:
        exe = next(x for x in ("/usr/bin/google-chrome", "/usr/bin/google-chrome-stable") if Path(x).exists())
        b = await pw.chromium.launch(executable_path=exe)
        c = await b.new_context(viewport={"width": 1280, "height": 800}, service_workers="block")
        if on:
            await c.add_cookies([door.cookie()])

        async def go(route):
            q = route.request
            if q.resource_type in ("image", "media", "font"):
                return await route.abort()
            if q.method not in ("GET", "HEAD", "OPTIONS") and WRITES.search(q.url):
                return await route.abort()
            extra = door.headers_for(q.url, rehearse=True) if on else {}
            await (route.continue_(headers={**q.headers, **extra}) if extra else route.continue_())
        await c.route("**/*", go)
        queue = list(todo)[::-1]

        async def worker():
            while queue:
                path = queue.pop()
                rec = {"refused": Counter(), "round": Counter(), "errors": Counter(), "bad": Counter(), "door": 0}
                page = await c.new_page()

                def res(r):
                    u, kind = r.url.split("?")[0], r.request.resource_type
                    if "/_door/" in u:
                        rec["door"] += 1
                    elif re.search(r"workers\.dev|api\.justhodl|dashboard-live|lambda-url", u):
                        rec["round"][kind + " " + u[:120]] += 1
                    if r.status == 401:
                        rec["refused"][u[:120]] += 1
                    elif r.status >= 400:
                        rec["bad"]["%s %s" % (r.status, re.sub(r"^https://[^/]+|/_door/[pabf](?=/)", "", u)[:90])] += 1
                page.on("response", res)
                page.on("pageerror", lambda e, rec=rec: rec["errors"].update([str(e)[:120]]))
                page.on("console", lambda m, rec=rec: rec["errors"].update(["csp " + m.text[:150]]) if "Content Security Policy" in m.text or "CORS policy" in m.text else None)
                try:
                    r = await page.goto(SITE + path, wait_until="domcontentloaded", timeout=30000)
                    await page.wait_for_timeout(wait)
                    rec["status"], rec["shim"] = r.status, await page.evaluate("!!window.__jhDoor")
                    rec["text"] = await page.evaluate("(document.body&&document.body.innerText||'').length")
                except Exception as e:
                    rec["status"] = type(e).__name__
                got[path] = rec
                try:
                    await page.close()
                except Exception:
                    pass
        await asyncio.gather(*[worker() for _ in range(tabs)])
        await b.close()
    return got


def work(door):
    wrong = outside(door)
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "playwright==1.49.1"], capture_output=True)
    todo, t = ONLY or pages(), time.time()
    half = [todo[i::2] for i in range(2)]

    async def both():
        return await asyncio.gather(*[sweep(door, h, True, 6, 5000) for h in half])
    on = {}
    for g in asyncio.run(both()):
        on.update(g)
    say(len(on), "pages in", round(time.time() - t), "s; status", dict(Counter(str(r.get("status")) for r in on.values())), "; with the script", sum(bool(r.get("shim")) for r in on.values()))
    failed = [p for p, r in on.items() if r.get("status") not in (200, 404)]
    if failed:
        say("asked once more", failed)
        on.update(asyncio.run(sweep(door, failed, True, 2, 9000)))
    odd = [p for p, r in on.items() if r.get("status") not in (200, 404) or not r.get("shim") or r["refused"] or r["round"] or r["errors"]]
    off = asyncio.run(sweep(door, odd, False, 8, 5000)) if odd else {}
    for p in sorted(odd):
        a, b = off.get(p, {}), on[p]
        ref = b["refused"] - a.get("refused", Counter())
        err = b["errors"] - a.get("errors", Counter())
        bad = b["bad"] - a.get("bad", Counter())
        if b.get("status") != a.get("status") or ref or b["round"] or err or (not b.get("shim") and b.get("status") == 200):
            say("\n%s on %s off %s text %s / %s shim %s" % (p, b.get("status"), a.get("status"), b.get("text"), a.get("text"), b.get("shim")))
            for name, c in (("refused", ref), ("round the door", b["round"]), ("new error", err), ("new bad", bad)):
                for k, n in c.most_common(6):
                    say("  ", name, n, k)
    say("\nseconds", round(time.time() - t))
    return wrong


def main():
    import sealed_report
    import door_browser as door
    door.mask()
    bad = False
    with report("ops_16004_sign_in_lock_every_page") as rep:
        rep.heading("16004 - every page, signed in, with the lock rehearsed")
        # the look runs beside this one with a limit: a browser that never closes must not hold the shared lane
        end = {}

        def look():
            try:
                end["bad"] = bool(work(door))
            except Exception:
                end["bad"] = True
                say("stopped", traceback.format_exc()[-1500:])
        t = threading.Thread(target=look, daemon=True)
        t.start()
        t.join(LIMIT)
        if "bad" not in end:
            say("stopped at the limit of", LIMIT, "seconds; what was read before it stands above")
            subprocess.run(["pkill", "-9", "-u", str(os.getuid()), "-f", "google-chrome|/chrome/chrome|playwright/driver"], capture_output=True)   # this throwaway runner's own browser
        bad = end.get("bad", True)
        rep.lines.append("```\n" + sealed_report.seal("\n".join(out)) + "```\n")
        rep.log("rehearsed, findings sealed, the door is still off")
    sys.stdout.flush()
    os._exit(1 if bad else 0)


if __name__ == "__main__":
    main()
