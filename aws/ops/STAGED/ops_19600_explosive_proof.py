#!/usr/bin/env python3
"""ops 19600 - Most explosive proven live (Khalid, Dec 30 17:17 UTC): the page at 1440 and 390 pixels through the sign-in door, every part
drawn, chips and names pressed, today's prices arriving, the icon under GO and the GO commands; and the usual and biggest pump and dump of
six names worked out a second time from another price source (Yahoo's closes) by plainer code. Writes nothing. Pictures stay with the run
that asked for them (XP_SHOTS). One argument, "numbers", stops before the browser."""
from pathlib import Path
import importlib.util
import json
import os
import signal
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
NAME, BASE, BUCKET = "ops_19600_explosive_proof", "https://justhodl.ai", "justhodl-dashboard-live"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
OUT = os.environ.get("XP_SHOTS")
STATE = """() => { const n = s => document.querySelectorAll(s).length, b = document.body, f = document.querySelector('#xp-table tbody tr'), a = (s, k) => { const e = document.querySelector(s); return e && e.getAttribute(k); };
  return {ready: b.getAttribute('data-xp-ready'), err: b.getAttribute('data-xp-error'), live: +b.getAttribute('data-xp-live'), first: f && f.getAttribute('data-t'), second: f && f.nextElementSibling && f.nextElementSibling.getAttribute('data-t'), rows: n('#xp-table tbody tr'), hero: n('[data-hero] g[data-t]'),
    one: a('#xp-one', 'data-one'), moves: +a('[data-moves]', 'data-moves'), from: a('[data-market]', 'data-first'), to: a('[data-market]', 'data-last'), years: n('#xp-years rect'), pumping: n('#xp-pumping .xp-mv'), dumping: n('#xp-dumping .xp-mv'), groups: n('#xp-groups tbody tr'), follow: n('#xp-follow tbody tr'), say: document.querySelector('#xp-say').textContent.slice(0, 160), status: document.querySelector('#xp-status').textContent,
    bad: (b.innerText.match(/undefined|NaN|Infinity|\\[object/g) || []).length, wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def again(c, trig, up):
    """the moves of one series written the plain way: a new list each day, no shared code with the engine"""
    v = c if up else [1 / x for x in c]                       # a dump is a pump of the price turned over
    line = 1 + trig if up else 1 / (1 - trig)
    out, i, free = [], 1, 0
    while i < len(v):
        back = v[max(free, i - 5):i]
        if not back or v[i] / min(back) < line:
            i += 1
            continue
        low, best, at = min(back), v[i], i
        i += 1
        while i < len(v):
            if v[i] > best:
                best, at = v[i], i
            else:
                now, hi, lo = c[i], (best if up else 1 / best), (low if up else 1 / low)
                if i - at >= 10 or (hi - now if up else now - hi) >= abs(hi - lo) / 2:
                    break
            i += 1
        out.append((at if i < len(v) else at, best / low - 1 if up else low / best - 1))
        free = at if i < len(v) and i - at >= 10 else i
        i += 1
    return out


def main():
    from ops_report import report
    import boto3
    import door_browser as D
    import jh_pass
    fails, s3, t0 = [], boto3.client("s3", region_name="us-east-1"), time.time()

    def web(url):
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache", **jh_pass.headers(url)}), timeout=60) as z:
            return z.read().decode("utf-8", "replace")
    with report(NAME) as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:1500])
            if not ok:
                fails.append(t)
            return ok
        head = s3.get_object(Bucket=BUCKET, Key="data/explosive.json")
        doc = json.loads(head["Body"].read())
        by = {x[0]: dict(zip(doc["fields"], x)) for x in doc["rows"]}
        r.log("document %s, closes %s, record %s, %s, %.1f s" % (doc["generated_at"], doc["as_of"], doc["record_day"], doc["counts"], doc["seconds"]))
        check(time.time() - time.mktime(time.strptime(doc["generated_at"], "%Y-%m-%dT%H:%M:%SZ")) < 30 * 3600 and by["SPY"]["dollars"] > 1000, "the document is of today")
        for t, trig in (("MSTR", .15), ("CVNA", .15), ("SMCI", .15), ("NVDA", .15), ("GDXJ", .08), ("SLV", .08)):
            try:
                b = json.loads(web("%s/yf-ohlc?symbol=%s&range=5y&nowarehouse=1" % (PROXY, t)))["bars"]
            except Exception as ex:  # noqa: BLE001
                r.warn("%s: the second source gave nothing (%s)" % (t, repr(ex)[:80]))
                continue
            g = lambda x, *k: next((x[q] for q in k if isinstance(x, dict) and x.get(q)), None)  # noqa: E731
            day = lambda x: str(g(x, "date", "d") or time.strftime("%Y-%m-%d", time.gmtime((g(x, "t", "time") or 0) / (1000 if (g(x, "t", "time") or 0) > 1e11 else 1))))[:10]  # noqa: E731
            c = [(day(x), g(x, "c", "close")) for x in b]
            c = [x for x in c if x[1] and x[0] <= doc["as_of"]]
            v, cut, x = [q for _, q in c], len(c) - 756, by[t]
            med = lambda a: sorted(a)[len(a) // 2] if len(a) % 2 else sum(sorted(a)[len(a) // 2 - 1:len(a) // 2 + 1]) / 2  # noqa: E731
            pu, du = [q[1] for q in again(v, trig, True) if q[0] >= cut], [q[1] for q in again(v, trig, False) if q[0] >= cut]
            ok = pu and du and abs(med(pu) - x["pump"]) < .03 and abs(med(du) - x["dump"]) < .03 and abs(max(pu) - x["top_pump"]) < .05 + .03 * x["top_pump"] and abs(min(du) - x["top_dump"]) < .03 and abs(len(pu) - x["pumps"]) <= 2 and abs(len(du) - x["dumps"]) <= 2
            check(ok, "%s a second time from Yahoo: pumps %d usual %.3f biggest %.3f, dumps %d usual %.3f biggest %.3f; the page: %d %.3f %.3f, %d %.3f %.3f" % (t, len(pu), med(pu or [0]), max(pu or [0]), len(du), med(du or [0]), min(du or [0]), x["pumps"], x["pump"], x["top_pump"], x["dumps"], x["dump"], x["top_dump"]))
        if "numbers" in sys.argv:
            return sys.exit(1 if fails else 0)
        mine = (ROOT / "jh-explosive.js").read_text(encoding="utf-8")[-6000:]
        for _ in range(12):
            try:
                live = mine in web("%s/jh-explosive.js?n=%d" % (BASE, time.time()))
            except Exception:  # noqa: BLE001
                live = False
            if live:
                break
            time.sleep(10)
        check(live, "justhodl.ai serves this version of the page's script")
        go = web("%s/jh-chart-bbgo.js?n=%d" % (BASE, time.time()))
        check('id: "EXPLO"' in go and 'id: "EXPNOW"' in go and "t-boom" in web("%s/jh-tool-cats.js?n=%d" % (BASE, time.time())), "GO EXPLO, GO EXPNOW and the icon are live")
        A = load("ops_6846")

        def late(_s, _f):
            raise TimeoutError("time is over")
        signal.signal(signal.SIGALRM, late)
        signal.alarm(480)
        try:
            with A.ensure_playwright(r.log)() as p:
                browser = A.launch(p, r.log)

                def open_page(vp, path, ready, tries=40):
                    ctx = browser.new_context(viewport=vp, user_agent=UA)
                    ctx.add_cookies([D.cookie()])
                    ctx.route("**/*", D.as_the_app())
                    page, errs = ctx.new_page(), []
                    page.on("pageerror", lambda e: errs.append(str(e)[:180]))
                    page.goto("%s%s" % (BASE, path), wait_until="domcontentloaded", timeout=90000)
                    for _ in range(tries):
                        try:
                            page.wait_for_timeout(1000)
                            if page.evaluate(ready):
                                break
                        except Exception:  # noqa: BLE001
                            pass
                    return ctx, page, errs

                def shot(page, n, full=False):
                    if OUT:
                        page.wait_for_timeout(400)
                        page.screenshot(path="%s/%s.png" % (OUT, n), full_page=full)
                for label, w, h in (("desktop", 1440, 900), ("phone", 390, 844)):
                    ctx, page, errs = open_page({"width": w, "height": h}, "/explosive.html?n=%d" % time.time(), "() => document.body.getAttribute('data-xp-ready') && document.body.getAttribute('data-xp-live') !== null && !!document.querySelector('[data-moves]')")
                    page.wait_for_timeout(1500)
                    z = page.evaluate(STATE)
                    r.log("%s: %s" % (label, json.dumps(z)))
                    check(z["ready"] == doc["as_of"] and not z["err"] and not z["bad"] and not errs, "%s: ready, no script error, no broken words %s" % (label, errs[:2]))
                    check(z["first"] == "SPY" and z["rows"] == 41 and z["hero"] == 16 and z["moves"] > 2 and z["from"] == "1998-01" and z["years"] >= 27 and z["pumping"] > 1 and z["dumping"] > 1 and z["groups"] == 4 and z["follow"] == 4, "%s: every part drawn, the S&P 500 first" % label)
                    check(z["wide"] <= 0, "%s: nothing off the side" % label)
                    check(z["live"] > 0 or time.gmtime().tm_wday > 4, "%s: today's prices on %d names" % (label, z["live"]))
                    shot(page, label, True)
                    page.click("#xp-kind [data-k=etf]")
                    page.click("#xp-sort [data-k=dump]")
                    page.fill("#xp-q", "gdxj")
                    page.click("#xp-form button")
                    page.wait_for_timeout(2500)
                    y = page.evaluate(STATE)
                    check(y["one"] == "GDXJ" and y["first"] == "SPY" and by[y["second"]]["kind"] == "etf" and y["moves"] > 100 and not y["bad"], "%s: ETFs by biggest dump (%s first), GDXJ opened with %d moves" % (label, y["second"], y["moves"]))
                    page.click("#xp-fresh [data-k=new]")
                    ages = [int(q.split(" day")[0]) for q in page.evaluate("() => [...document.querySelectorAll('#xp-pumping .xp-mv p')].map(x => x.textContent).filter(x => / days? in/.test(x))")]
                    check(len(ages) > 3 and ages == sorted(ages), "%s: the moves that just started come first on request %s" % (label, ages))
                    page.click("#xp-kind [data-k=geared]")
                    for k in ("stock:yoy", "etf:count", "etf:yoy", "stock:count"):
                        page.click("#xp-mk [data-k='%s']" % k)
                    page.click("#xp-tk [data-k=etf]")
                    page.wait_for_timeout(2500)
                    y = page.evaluate(STATE)
                    check(by[y["second"]]["kind"] == "geared" and not y["bad"] and not errs, "%s: leveraged funds, the market's views and the ETF test pressed" % label)
                    shot(page, label + "-geared")
                    page.click("#xp-kind [data-k=stock]")
                    page.click("#xp-size [data-k=big]")
                    page.click("#xp-table tbody tr:nth-child(2)")
                    page.wait_for_timeout(2500)
                    y = page.evaluate(STATE)
                    check(y["one"] == y["second"] and by[y["one"]]["cap"] >= 10000, "%s: a press on %s in the big list opens it" % (label, y["one"]))
                    shot(page, label + "-big")
                    ctx.close()
                ctx, page, errs = open_page({"width": 1440, "height": 900}, "/carry-trade.html?n=%d" % time.time(), "() => !!window.JHToolCats && document.querySelectorAll('.jhnav-tile').length > 5", 30)
                tiles = page.evaluate("() => [...document.querySelectorAll('.jhnav-tile')].map(x => x.textContent.trim().slice(0, 28))")
                check(any("Most explosive" in t for t in tiles), "side menu icons: %s" % tiles[:16])
                page.evaluate("() => { const b = document.querySelector('.jhnav-handle'); if (b) b.click(); }")
                page.wait_for_timeout(1200)
                shot(page, "icon")
                ctx.close()
                ctx, page, errs = open_page({"width": 1440, "height": 900}, "/bb-go.html?n=%d" % time.time(), "() => document.body.innerHTML.includes('EXPLO')", 30)
                check(page.evaluate("() => document.body.innerHTML.includes('EXPLO')"), "the GO page shows EXPLO")
                ctx.close()
                browser.close()
        except Exception as ex:  # noqa: BLE001
            check(False, "stopped at %d s: %s" % (time.time() - t0, repr(ex)[:300]))
        signal.alarm(0)
        r.kv(problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
