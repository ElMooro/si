"""ops 16002 - the sign-in lock while it is switched off: is the site unchanged, and does "on" work for one request?

1. Gives the door the address of its mail relay (KV door:relay) and asks the relay whether a code could be e-mailed.
2. Checks that pages and data answer as before.
3. Rehearses "on" with a header only we can send: a stranger is refused everywhere; the owner's cookie opens everything.
4. Opens main pages in a browser both ways and compares what fails.
The door stays off. Findings are committed encrypted (checks/sealed_report.py)."""
from collections import Counter
from pathlib import Path
import asyncio
import base64
import json
import os
import re
import subprocess
import sys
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

KV = "https://api.cloudflare.com/client/v4/accounts/%s/storage/kv/namespaces/43a046649f05407dac2b9e50a489e2e9/values/"
SITE, DATA, API = "https://justhodl.ai", "https://justhodl-data-proxy.raafouis.workers.dev", "https://api.justhodl.ai"
PAGES = ["/", "/chart.html", "/chart-pro.html", "/workspace.html", "/ai.html", "/data.html", "/library.html", "/bonds.html", "/auctions.html",
         "/start-of-day.html", "/why.html?t=NVDA", "/leaders.html", "/em-baskets.html", "/pick-models.html", "/global-markets.html", "/portfolio.html"]
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36"
out = []


def say(*a):
    out.append(" ".join(str(x) for x in a))


def ask(url, headers=None, method="GET", data=None):
    """Plain request without the pass: what the named headers alone get."""
    req = urllib.request.Request(url, data=data, method=method, headers={"User-Agent": UA, "Accept": "*/*", **(headers or {})})
    try:
        with PLAIN(req, timeout=40) as f:
            return f.status, dict(f.headers), f.read(400000)
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), e.read(4000)
    except Exception as e:
        return type(e).__name__, {}, b""


_open = urllib.request.build_opener()
_raw = urllib.request.OpenerDirector.open


def PLAIN(req, timeout):
    return _raw(_open, req, None, timeout)


def kv(name, value=None):
    req = urllib.request.Request(KV % os.environ["CLOUDFLARE_ACCOUNT_ID"] + name, method="PUT" if value is not None else "GET",
                                 data=value.encode() if value is not None else None, headers={"Authorization": "Bearer " + os.environ["CLOUDFLARE_API_TOKEN"]})
    try:
        with PLAIN(req, 30) as f:
            return f.read().decode()
    except urllib.error.HTTPError as e:
        return None if e.code == 404 else "HTTP %s" % e.code


async def browse(door, on):
    from playwright.async_api import async_playwright
    got = {}
    async with async_playwright() as pw:
        exe = next(x for x in ("/usr/bin/google-chrome", "/usr/bin/google-chrome-stable") if Path(x).exists())
        b = await pw.chromium.launch(executable_path=exe)
        gate = asyncio.Semaphore(4)

        async def one(path):
            async with gate:
                c = await b.new_context(viewport={"width": 1440, "height": 900}, service_workers="block")
                rec = {"bad": Counter(), "direct": Counter(), "errors": Counter(), "door": 0}
                if on:
                    await c.add_cookies([door.cookie()])

                    async def go(route):
                        extra = door.headers_for(route.request.url)
                        await (route.continue_(headers={**route.request.headers, **extra}) if extra else route.continue_())
                    await c.route("**/*", go)
                page = await c.new_page()

                def res(r):
                    u = r.url.split("?")[0]
                    if "/_door/" in u:
                        rec["door"] += 1
                    elif re.search(r"workers\.dev|api\.justhodl|dashboard-live|lambda-url", u):
                        rec["direct"][r.request.resource_type + " " + u[:110]] += 1
                    if r.status >= 400:
                        rec["bad"]["%s %s" % (r.status, re.sub(r"https://justhodl\.ai/_door/[pab](?=/)|https://[^/]*(?:workers\.dev|amazonaws\.com|api\.justhodl\.ai|on\.aws)|https://justhodl\.ai/_door/f/\w+", "", u)[:100])] += 1
                page.on("response", res)
                page.on("requestfailed", lambda q: rec["bad"].update(["failed " + q.url.split("?")[0][-90:] + " " + str(q.failure)[:40]]))
                page.on("pageerror", lambda e: rec["errors"].update([str(e)[:140]]))
                try:
                    r = await page.goto(SITE + path, wait_until="domcontentloaded", timeout=45000)
                    rec["status"] = r.status
                    await page.wait_for_timeout(14000)
                    rec["shim"] = await page.evaluate("!!window.__jhDoor")
                    rec["text"] = await page.evaluate("document.body.innerText.length")
                    rec["title"] = await page.title()
                except Exception as e:
                    rec["status"] = str(e)[:140]
                got[path] = rec
                await c.close()
        await asyncio.gather(*[one(p) for p in PAGES])
        shot = b""
        if on:                                                                   # the sign-in page as a stranger sees it
            c = await b.new_context(viewport={"width": 900, "height": 900})

            async def go(route):
                extra = door.headers_for(route.request.url)
                await (route.continue_(headers={**route.request.headers, **extra}) if extra else route.continue_())
            await c.route("**/*", go)
            page = await c.new_page()
            errs = []
            page.on("console", lambda m: errs.append(m.text[:200]) if m.type == "error" else None)
            r = await page.goto(SITE + "/chart.html", timeout=45000)
            await page.wait_for_timeout(3000)
            say("stranger's page", r.status, await page.title(), "|", (await page.evaluate("document.body.innerText"))[:400].replace("\n", " / "), "| console", errs[:6])
            shot = await page.screenshot(type="jpeg", quality=45)
        await b.close()
    return got, shot


def work(door):
    fails = 0
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=70))
    # The deploy created the relay but not its address (a CORS value AWS refuses, fixed in scripts/deploy_lambdas.sh).
    try:
        url = lam.get_function_url_config(FunctionName="justhodl-door-relay")["FunctionUrl"]
    except lam.exceptions.ResourceNotFoundException:
        url = lam.create_function_url_config(FunctionName="justhodl-door-relay", AuthType="NONE")["FunctionUrl"]
    for sid, act, extra in (("public-url", "lambda:InvokeFunctionUrl", {"FunctionUrlAuthType": "NONE"}), ("public-url-invoke", "lambda:InvokeFunction", {"InvokedViaFunctionUrl": True})):
        try:
            lam.add_permission(FunctionName="justhodl-door-relay", StatementId=sid, Action=act, Principal="*", **extra)
        except lam.exceptions.ResourceConflictException:
            pass
        except Exception as e:
            say("permission", sid, type(e).__name__, str(e)[:120])
    say("mode before", kv("door:mode"), "| relay set", (kv("door:relay", url) or "")[:80], "| reads back", kv("door:relay") == url)
    ping = json.loads(lam.invoke(FunctionName="justhodl-door-relay", Payload=b'{"ping":true}')["Payload"].read())
    say("relay", ping)
    say("relay to a stranger", ask(url, method="POST", data=b'{"op":"code","code":"AAAA-BBBB"}')[0])
    nav = {"Sec-Fetch-Mode": "navigate", "Accept": "text/html"}
    re_ = {"X-JH-Rehearse": door.headers_for(SITE + "/")["x-jh-rehearse"]}
    ck = {"Cookie": door.NAME + "=" + door.cookie_value()}
    rows = [(SITE + "/", nav), (SITE + "/chart.html", nav), (SITE + "/jh-chart-engine.js", {}), (SITE + "/desktop/registry.json", {}), (SITE + "/data/report.json", {}),
            (SITE + "/api/v1/", {}), (SITE + "/factory/", {}), (DATA + "/data/report.json", {}), (DATA + "/quotes?symbols=SPY", {}), (DATA + "/yf-ohlc?symbol=SPY", {}),
            (API + "/health", {"Origin": SITE}), (API + "/data/report.json", {"Origin": SITE}), (SITE + "/_door/status", {})]
    for u, h in rows:
        a, b, c = ask(u, h), ask(u, {**h, **re_}), ask(u, {**h, **re_, **ck})
        ok = b[0] == 401 or "/_door/" in u
        fails += not ok
        say("%-70s off %s (%d) | stranger %s | owner %s (%d)%s%s" % (u[:70], a[0], len(a[2]), b[0], c[0], len(c[2]), " shim" if b"/_door/shim.js" in c[2][:3000] else "", "" if ok else "  <-- NOT REFUSED"))
    for kind, path in (("p", "/data/report.json"), ("p", "/quotes?symbols=SPY"), ("a", "/health"), ("b", "/data/report.json"), ("b", "/index.html")):
        u = SITE + "/_door/" + kind + path
        say("hand on", u[20:], "| stranger", ask(u, re_)[0], "| owner", ask(u, {**re_, **ck})[0])
    say("bad cookie", ask(SITE + "/", {**nav, **re_, "Cookie": door.NAME + "=eyJ2IjoxfQ.x"})[0])
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "playwright==1.49.1"], capture_output=True)
    t = time.time()
    async def both():
        return await asyncio.gather(browse(door, False), browse(door, True))
    (off, _), (on, shot) = asyncio.run(both())
    say("browser seconds", round(time.time() - t))
    for p in PAGES:
        a, b = off[p], on[p]
        say("\n%s | off %s text %s bad %d err %d | on %s text %s bad %d err %d shim %s through door %d" % (
            p, a.get("status"), a.get("text"), sum(a["bad"].values()), sum(a["errors"].values()), b.get("status"), b.get("text"), sum(b["bad"].values()), sum(b["errors"].values()), b.get("shim"), b["door"]))
        for k, n in (b["bad"] - a["bad"]).most_common(12):
            say("   new bad", n, k)
        for k, n in (b["errors"] - a["errors"]).most_common(5):
            say("   new error", n, k)
        for k, n in b["direct"].most_common(12):
            say("   went round the door", n, k)
    say("\nSHOT " + base64.b64encode(shot).decode())
    return fails


def main():
    import sealed_report
    import door_browser as door
    door.mask()
    fails = 1
    with report("ops_16002_sign_in_lock_rehearsal") as rep:
        rep.heading("16002 - the sign-in lock, rehearsed while it is off")
        try:
            fails = work(door)
        except Exception:
            say("stopped", traceback.format_exc()[-1500:])
        rep.lines.append("```\n" + sealed_report.seal("\n".join(out)) + "```\n")
        rep.log("rehearsed, findings sealed, the door is still off")
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
