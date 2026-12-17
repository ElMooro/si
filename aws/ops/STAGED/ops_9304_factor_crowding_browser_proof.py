#!/usr/bin/env python3
"""ops 9304 - live proof of the factor risk model page (factor-model.html) and the hedge fund crowding page
(hf-crowding.html), desktop and phone width, in a real browser (Khalid, 2026-12-17: "I like these build all of them",
items 1 + 6).  Read only.  Waits up to 30 minutes for each engine's first document; a page whose engine has not
published yet is reported as waiting, not failed.  Screenshots in the report (SHOT blocks)."""
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

NAME = "ops_9304_factor_crowding_browser_proof"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
S3 = "https://justhodl-dashboard-live.s3.amazonaws.com/"

FM_LOOK = """() => { const A = window.jhFactorModel; if (!A) return {};
  const st = A.state(); const q = (s) => document.querySelectorAll(s).length;
  const r = document.querySelector('#fm-ret tbody tr[data-f]'); const s = document.querySelector('#fm-stocks tbody tr[data-t]');
  return { loaded: st.loaded, stocks: st.stocks, status: (document.getElementById('fm-status') || {}).textContent,
    first: r && r.getAttribute('data-f'), rows: q('#fm-ret tr[data-f]'), crowd: q('#fm-crowd svg'), cum: q('#fm-cum path'),
    tilt: q('#fm-sptilt path'), long: q('#fm-long path'), years: q('#fm-years tbody tr'), corr: q('#fm-corr td'),
    list: q('#fm-stocks tbody tr[data-t]'), firstStock: s && s.getAttribute('data-t'), firstSp: !!(s && s.querySelector('.fm-badge')),
    stock: ((document.getElementById('fm-stock') || {}).innerHTML || '').length,
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth }; }"""
HC_LOOK = """() => { const A = window.jhHfCrowding; if (!A) return {};
  const st = A.state(); const q = (s) => document.querySelectorAll(s).length;
  const l = document.querySelector('#hc-longs tbody tr[data-t]');
  return { loaded: st.loaded, history: st.history, status: (document.getElementById('hc-status') || {}).textContent,
    sp: q('#hc-sp .hc-box'), longs: q('#hc-longs tbody tr'), shorts: q('#hc-shorts tbody tr'), firstLong: l && l.getAttribute('data-t'),
    basket: q('#hc-basket path'), years: q('#hc-years tbody tr'), quarters: q('#hc-qtable tbody tr'), sectors: q('#hc-sectors td'),
    funds: q('#hc-funds .hc-fund'), stock: ((document.getElementById('hc-stock') || {}).innerHTML || '').length,
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth }; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}),
                                timeout=30) as resp:
        return resp.read().decode("utf-8", "replace")


def doc(key):
    try:
        return json.loads(fetch(S3 + key + "?t=%d" % (time.time() * 1000)))
    except Exception:  # noqa: BLE001
        return None


def main():
    from ops_report import report
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.section("1. engines published and the site serves the pages")
        have = {}
        t_end = time.time() + 3 * 60   # rerun once the engines have published
        while time.time() < t_end:
            fm, cb = doc("data/factor-model.json"), doc("data/crowding-board.json")
            have = {"factor-model.html": bool(fm and fm.get("factors")), "hf-crowding.html": bool(cb and cb.get("summary"))}
            if all(have.values()):
                break
            time.sleep(60)
        r.kv(**{k.replace(".html", "").replace("-", "_"): ("published" if v else "waiting") for k, v in have.items()})
        for pg, js in (("factor-model.html", "jhFactorModel"), ("hf-crowding.html", "jhHfCrowding")):
            ok = False
            for _ in range(30):
                try:
                    html = fetch(BASE + "/" + pg + "?t=%d" % (time.time() * 1000))
                    src = fetch(BASE + "/jh-" + pg.replace(".html", ".js") + "?t=%d" % (time.time() * 1000))
                    if "jh-" + pg.replace(".html", ".js") in html and js in src:
                        ok = True
                        break
                except Exception:  # noqa: BLE001
                    pass
                time.sleep(20)
            check(ok, "%s is served with its script" % pg)
        pages = [p for p, v in have.items() if v]
        for p, v in have.items():
            if not v:
                r.warn("%s: its engine has not published yet; the page says so and fills in after the first run" % p)
        if not pages:
            r.kv(problems=len(fails))
            return

        A = load("ops_6846")
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)

            def look(page, js):
                for _ in range(6):
                    try:
                        return page.evaluate(js)
                    except Exception:  # noqa: BLE001
                        page.wait_for_timeout(800)
                return {}

            def until(page, js, test, tries=90, step=500):
                x = look(page, js)
                for _ in range(tries):
                    if test(x):
                        return x
                    page.wait_for_timeout(step)
                    x = look(page, js)
                return x

            def snap(page, name, sec=None, quality=55):
                if sec:
                    page.evaluate("(s) => { const e = document.getElementById(s); if (e) e.scrollIntoView({ block: 'start' }); }", sec)
                else:
                    page.evaluate("() => scrollTo(0, 0)")
                page.wait_for_timeout(700)
                shots[name] = page.screenshot(type="jpeg", quality=quality)

            r.section("2. desktop and phone")
            for label, vp in (("desktop", {"width": 1440, "height": 900}), ("phone", {"width": 390, "height": 844})):
                for pg in pages:
                    ctx = browser.new_context(viewport=vp, user_agent=UA, device_scale_factor=2 if label == "phone" else 1)
                    page = ctx.new_page()
                    errs = []
                    page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
                    page.goto("%s/%s?nocache=%d" % (BASE, pg, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                    tag = "%s-%s" % (label, pg.replace(".html", ""))
                    q = 55 if label == "desktop" else 50
                    if pg == "factor-model.html":
                        x = until(page, FM_LOOK, lambda x: x.get("loaded") and (x.get("stocks") or 0) > 0 and (x.get("list") or 0) > 0)
                        r.log("%s factor model: %s" % (label, json.dumps(x)[:1500]))
                        check(x.get("first") == "market" and (x.get("rows") or 0) >= 15, "%s factor model: returns table, market first (%s rows)" % (label, x.get("rows")))
                        check((x.get("crowd") or 0) >= 4 and (x.get("cum") or 0) >= 2, "%s factor model: crowding gauges and growth chart draw" % label)
                        check((x.get("years") or 0) >= 25 and (x.get("long") or 0) >= 1, "%s factor model: each style since 1996 (%s years)" % (label, x.get("years")))
                        check(x.get("firstSp"), "%s factor model: S&P 500 members first in the stock list (%s)" % (label, x.get("firstStock")))
                        check((x.get("wide") or 0) <= 0, "%s factor model: nothing off the side (%s px)" % (label, x.get("wide")))
                        snap(page, tag + "-1-top", None, q)
                        snap(page, tag + "-2-crowding", "s-crowd", q)
                        if label == "desktop":
                            snap(page, tag + "-3-sp500", "s-sp", q)
                            snap(page, tag + "-4-since-1996", "s-long", q)
                        t = x.get("firstStock") or "AAPL"
                        page.evaluate("(t) => window.jhFactorModel.open(t)", t)
                        page.wait_for_timeout(800)
                        y = look(page, FM_LOOK)
                        check((y.get("stock") or 0) > 300, "%s factor model: %s opens its exposures and attribution" % (label, t))
                        snap(page, tag + "-5-stock", "fm-stock", q)
                    else:
                        x = until(page, HC_LOOK, lambda x: x.get("loaded") and x.get("history"))
                        r.log("%s crowding: %s" % (label, json.dumps(x)[:1500]))
                        check((x.get("sp") or 0) >= 3, "%s crowding: S&P 500 block first" % label)
                        check((x.get("longs") or 0) >= 50 and (x.get("shorts") or 0) >= 20, "%s crowding: long and short boards (%s / %s)" % (label, x.get("longs"), x.get("shorts")))
                        check((x.get("basket") or 0) >= 2 and (x.get("years") or 0) >= 3, "%s crowding: basket record and years draw (%s years)" % (label, x.get("years")))
                        check((x.get("quarters") or 0) >= 8 and (x.get("sectors") or 0) >= 20, "%s crowding: quarters and sector heat map (%s quarters)" % (label, x.get("quarters")))
                        check((x.get("funds") or 0) >= 20, "%s crowding: fund cards (%s)" % (label, x.get("funds")))
                        check((x.get("wide") or 0) <= 0, "%s crowding: nothing off the side (%s px)" % (label, x.get("wide")))
                        snap(page, tag + "-1-top", None, q)
                        snap(page, tag + "-2-longs", "s-long", q)
                        if label == "desktop":
                            snap(page, tag + "-3-basket", "s-basket", q)
                            snap(page, tag + "-4-sectors", "s-sectors", q)
                        t = x.get("firstLong")
                        if t:
                            page.evaluate("(t) => window.jhHfCrowding.open(t)", t)
                            page.wait_for_timeout(800)
                            y = look(page, HC_LOOK)
                            check((y.get("stock") or 0) > 200, "%s crowding: %s opens its quarters" % (label, t))
                            snap(page, tag + "-5-stock", "hc-stock", q)
                    check(not errs, "%s %s: no script error%s" % (label, pg, (": " + "; ".join(errs[:3])) if errs else ""))
                    ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), screenshots=len(shots))
        if not fails:
            r.ok("pages work: " + ", ".join("%s/%s" % (BASE, p) for p in pages))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
