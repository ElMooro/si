"""Every page on 00s.co beside the same page on justhodl.ai, in a real browser (workflow "Second address", action check).

Until the domain answers from Cloudflare, the browser is told 00s.co and gets its answers from the Worker's own workers.dev
address: the page, its scripts and the browser's own rules all see 00s.co. Afterwards the same check asks the real address.
Prints what differs. The repository is public: page names and counts only, no figure of a page and no value of the lock.

  python3 second_address_check.py --shard 1/6 [--phone] [--only a.html,b.html] [--live]
  python3 second_address_check.py --lock [--live]      the sign-in lock rehearsed: nothing may come out on either address"""
import argparse
import asyncio
import json
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

ONE, TWO, WORKER = "https://justhodl.ai", "https://00s.co", "https://justhodl-second-address.raafouis.workers.dev"
SETTLE = 9
# Words that change from one minute to the next are not a difference; a page that shows much less is.
MAIN = """index chart start-of-day decisions ai investor-styles pick-models asset-picker best-trades buy-check proven-tools risk-reward portfolio-engine
portfolio-builder risk-engine regime-board regime-verdict liquidity plumbing repo auctions fed-buying treasury-buyers yield-curve world-curves bonds cds
credit-before-equity institutional-money who-buys sharadar 13f insider-desk leaders strong wyckoff-desk bottom crypto btc-cycle crypto-pressure options
dealer-gamma stock-volatility vol-desk global-markets em-baskets global-cycle global-recession dollar-indexes flow-dates flows inflows-outflows cot-extremes
library data provider why watchlist barometers tradingview x-desk settings brain home""".split()


def get(url, headers=None, method="GET", timeout=40):
    class Stay(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *a):
            return None
    req = urllib.request.Request(url, method=method, headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) justhodl-ops", **(headers or {})})
    try:
        with urllib.request.build_opener(Stay).open(req, timeout=timeout) as f:
            return f.status, dict(f.headers), f.read()
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), e.read()


def pages():
    nav = json.loads(get(ONE + "/nav-manifest.json")[2])
    folded = json.loads((Path(__file__).resolve().parents[1] / "config/folded-pages.json").read_text())["pages"]
    names = {p["href"].lstrip("/") for c in nav["categories"] for p in c["pages"]} | {m + ".html" for m in MAIN}
    return sorted(n for n in names if n not in folded and (n.endswith(".html") or n.endswith("/")))


async def look(browser, args, device, base, name):
    try:
        return await asyncio.wait_for(open_page(browser, args, device, base, name), 110)
    except asyncio.TimeoutError:                             # a page too busy to answer the check itself
        return {"chars": 0, "drawn": 0, "title": "", "at": "", "shim": True, "bad": ["no answer in 110 s"], "astray": []}


async def open_page(browser, args, device, base, name):
    ctx = await browser.new_context(**device, service_workers="block")
    page, bad, astray = await ctx.new_page(), [], []
    if base == TWO and not args.live:
        async def hand(route):
            try:
                # the browser itself says "same-origin" on a page's own calls; a handed-on call has lost that word
                word = {} if route.request.is_navigation_request() else {"sec-fetch-site": "same-origin"}
                r = await route.fetch(url=route.request.url.replace(TWO, WORKER, 1), headers={**route.request.headers, **word}, max_redirects=0, timeout=45000)
                await route.fulfill(response=r)
            except Exception as e:  # noqa: BLE001 - told below as a failed request
                if "closed" not in str(e) and "disposed" not in str(e):
                    bad.append("relay " + type(e).__name__)
                try:
                    await route.abort()
                except Exception:  # noqa: BLE001
                    pass
        await ctx.route(TWO + "/**", hand)
    short = lambda u: re.sub(r"[?#].*$", "", u).replace(TWO, "").replace(ONE, "")[:90]
    page.on("response", lambda r: bad.append("%d %s" % (r.status, short(r.url))) if r.status >= 400 and "/cdn-cgi/" not in r.url else None)   # Cloudflare's own
    page.on("requestfailed", lambda r: bad.append("failed %s (%s)" % (short(r.url), (r.failure or "")[:40])) if "ERR_ABORTED" not in (r.failure or "") else None)
    page.on("console", lambda m: bad.append("console " + re.sub(r"https?://(?:00s\.co|justhodl\.ai)|[?&][^ '\"]*", "", m.text)[:110]) if m.type == "error" and re.search(r"Content Security|CORS|blocked", m.text) else None)
    page.on("pageerror", lambda e: bad.append("script " + str(e)[:90]))
    page.on("request", lambda r: astray.append(short(r.url)) if base == TWO and re.match(r"https://(?:www\.|api\.)?justhodl\.ai(?=[/?]|$)", r.url) else None)
    out = {"chars": 0, "drawn": 0, "title": "", "at": ""}
    try:
        await page.goto(base + "/" + ("" if name == "index.html" else name), wait_until="domcontentloaded", timeout=60000)
        await page.wait_for_timeout(SETTLE * 1000)
        for _ in range(2):
            out = json.loads(await page.evaluate("JSON.stringify({chars:(document.body.innerText||'').replace(/\\s+/g,' ').length,drawn:document.querySelectorAll('canvas,svg,table tr').length,title:document.title,at:location.origin+location.pathname,shim:!!window.__jhSecond,wide:document.documentElement.scrollWidth-innerWidth})"))
            if out["chars"] > 400:
                break
            await page.wait_for_timeout(6000)
        if args.shots and base == TWO:
            Path("shots").mkdir(exist_ok=True)
            await page.screenshot(path="shots/%s%s.png" % ("phone-" if args.phone else "", re.sub(r"\W", "_", name)))
    except Exception as e:  # noqa: BLE001 - told as the page's own fault
        bad.append("page " + str(e).split("\n")[0][:110])
    await ctx.close()
    return {**out, "bad": sorted(set(bad)), "astray": sorted(set(astray))}


async def run(args):
    from playwright.async_api import async_playwright
    names = [n for n in args.only.split(",") if n] if args.only else [m + ".html" for m in MAIN] if args.phone else pages()
    k, n = map(int, args.shard.split("/"))
    names = names[k - 1::n]
    wrong, seen = [], 0
    async with async_playwright() as p:
        browser = await p.chromium.launch()
        device = dict(p.devices["Pixel 7"]) if args.phone else {"viewport": {"width": 1440, "height": 900}}
        gate = asyncio.Semaphore(4)

        async def one(name):
            nonlocal seen
            async with gate:
                a, b = await look(browser, args, device, ONE, name), await look(browser, args, device, TWO, name)
                diff = lambda: ([x for x in b["bad"] if x not in a["bad"]] + ["went to the first address: " + x for x in b["astray"]]
                                + (["shows %d letters, the first address %d" % (b["chars"], a["chars"])] if b["chars"] < 0.8 * a["chars"] - 60 else [])
                                + (["draws %d, the first address %d" % (b["drawn"], a["drawn"])] if b["drawn"] < 0.7 * a["drawn"] - 6 else [])
                                + (["title differs"] if re.sub(r"[\d.,%$+-]+", "#", b["title"]) != re.sub(r"[\d.,%$+-]+", "#", a["title"]) else [])
                                + (["ends at " + b["at"]] if b["at"].replace(TWO, "") != a["at"].replace(ONE, "") else [])
                                + ([] if b.get("shim") else ["the script is not in front"])
                                + (["wider than the screen by %d, the first address %d" % (b.get("wide", 0), a.get("wide", 0))] if b.get("wide", 0) > a.get("wide", 0) + 20 else []))
                found = diff()
                if found:                                    # a slow answer is not a difference: both are asked once more
                    a, b = await look(browser, args, device, ONE, name), await look(browser, args, device, TWO, name)
                    found = [x for x in diff() if x in found or x.startswith(("shows", "draws", "went"))]
                seen += 1
                print("%-34s %s" % (name, "same" if not found else "DIFFERS " + " | ".join(found[:8])), flush=True)
                if found:
                    wrong.append(name)
        await asyncio.gather(*(one(x) for x in names))
        await browser.close()
    print("%d pages, %d the same, differ: %s" % (seen, seen - len(wrong), wrong or "none"))
    return 1 if wrong else 0


def lock(args):
    root = Path(__file__).resolve().parents[1]
    sys.path.insert(0, str(root / "aws/ops/checks"))
    import door_browser
    import jh_pass
    door_browser.mask()
    base, bad = TWO if args.live else WORKER, []
    on = {"X-JH-Rehearse": jh_pass.value("pass")}
    assert on["X-JH-Rehearse"], "no pass, so nothing can be rehearsed"
    asked = [("/", True), ("/chart.html", True), ("/liquidity.html", True), ("/_door/", True), ("/jh-landing.js", False), ("/auth.js", False), ("/data/engine-manifest.json", False),
             ("/data/risk-reward.json", False), ("/api/v1/regime", False), ("/_door/p/data/risk-reward.json", False), ("/_door/b/data/risk-reward.json", False), ("/_two/a/data/risk-reward.json", False)]
    for path, page in asked:
        for who, extra in (("a stranger", {}), ("a made-up app", {"X-JH-App": "z" * 43}), ("a made-up cookie", {"Cookie": "__Secure-jh_door=a.b", "X-JH-App": "z" * 43})):
            s, h, body = get(base + path, {**on, **extra, "Accept": "text/html" if page else "*/*"})
            leak = s < 400 and not (path == "/jh-landing.js" and extra) or (b"justhodl" in body.lower() and who == "a stranger")
            print("%-36s %-18s HTTP %d, %d bytes%s" % (path, who, s, len(body), "  LEAK" if leak else ""))
            if leak:
                bad.append(path + " " + who)
    s, h, body = get(base + "/data/risk-reward.json", {**on, "X-JH-Pass": on["X-JH-Rehearse"]})
    print("our own pass still opens it: HTTP %d" % s)
    print("lock:", "holds on the second address" if not bad and s == 200 else "FAULT %s" % bad)
    return 1 if bad or s != 200 else 0


def plain(args):
    """The answers themselves, without a browser."""
    base, bad = TWO if args.live else WORKER, []
    def say(name, ok, more=""):
        print("%-4s %s %s" % ("ok" if ok else "BAD", name, more))
        bad.extend([] if ok else [name])
    s, h, b = get(base + "/chart.html", {"Accept": "text/html"})
    low = {k.lower(): v for k, v in h.items()}
    say("a page", s == 200 and b"/_two/shim.js" in b[:6000], "HTTP %d, %d bytes" % (s, len(b)))
    say("kept out of search engines", "noindex" in low.get("x-robots-tag", ""))
    say("the site's own security rules come along", "content-security-policy" in low)
    say("main address named", b'rel="canonical" href="https://justhodl.ai/' in b)
    tag = low.get("etag", "")
    if tag:
        say("a kept page is confirmed", get(base + "/chart.html", {"Accept": "text/html", "If-None-Match": tag})[0] == 304, tag[-12:])
    for path in ("/data/engine-manifest.json", "/auth.js", "/api/v1/regime"):
        a, c = get(ONE + path), get(base + path)
        say("same bytes " + path, a[0] == c[0] and a[2] == c[2], "HTTP %d / %d, %d bytes" % (a[0], c[0], len(c[2])))
    s, h, b = get(base + "/data/engine-manifest.json", {"Range": "bytes=0-9"})
    say("a part of a file", (s, len(b)) == (get(ONE + "/data/engine-manifest.json", {"Range": "bytes=0-9"})[0], len(get(ONE + "/data/engine-manifest.json", {"Range": "bytes=0-9"})[2])), "HTTP %d, %d bytes" % (s, len(b)))
    say("robots", b"Disallow: /" in get(base + "/robots.txt")[2])
    say("no such page", get(base + "/no-such-page-7391.html", {"Accept": "text/html"})[0] == 404)
    say("not an open relay", get(base + "/_two/e/" + "a" * 32 + "/")[0] == 404)
    s, h, b = get(ONE + "/address-return.html")
    say("the way back from a sign-in", s == 200 and b"https://00s.co" in b, "HTTP %d" % s)
    # Where the sign-in service sends somebody whose link does not count: back to the page asked for if it knows the address.
    def sent_to(back):
        s, h, b = get("https://bdmjenqcyvzouusfcgow.supabase.co/auth/v1/verify?type=magiclink&token=made-up-7391&redirect_to=" + urllib.parse.quote(back, safe=""),
                      {"apikey": re.search(r'supabaseAnonKey: "([^"]+)"', get(ONE + "/auth-config.js")[2].decode())[1]})
        return re.sub(r"[#&]?error.*$", "", {k.lower(): v for k, v in h.items()}.get("location", "HTTP %d" % s))
    way = ONE + "/address-return.html?to=" + urllib.parse.quote("/chart.html?s=SPY", safe="")
    got = sent_to(way)
    say("a sign-in started here is sent to the way back", got.startswith(ONE + "/address-return.html?") and "chart.html" in got, got)
    print("     an address it does not know goes to", sent_to(TWO + "/chart.html"))
    t = []
    for u in (ONE, base):
        got = []
        for _ in range(6):
            t0 = time.time(); get(u + "/chart.html", {"Accept": "text/html"}); got.append(time.time() - t0)
        t.append(sorted(got)[2])
    print("time to a whole page: first address %.2f s, second %.2f s" % tuple(t))
    if args.live:
        for u in ("http://00s.co/chart.html", "https://www.00s.co/chart.html", "http://www.00s.co/chart.html"):
            s, h, b = get(u)
            say("moves to 00s.co " + u, s in (301, 308) and {k.lower(): v for k, v in h.items()}.get("location", "").startswith("https://"), "HTTP %d" % s)
    return 1 if bad else 0


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--shard", default="1/1")
    ap.add_argument("--only", default="")
    for f in ("phone", "live", "lock", "plain", "shots"):
        ap.add_argument("--" + f, action="store_true")
    a = ap.parse_args()
    sys.exit(lock(a) if a.lock else plain(a) if a.plain else asyncio.run(run(a)))
