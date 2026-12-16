#!/usr/bin/env python3
"""ops 8132 - read only, re-runnable: the market reads and heat maps on smart-money-footprints.html, in a real browser.

Khalid, 2026-12-16 03:26 UTC: "Smart money footprints need heatmaps to help digest all this data easily also focus on
what kind of info this data would help us for ex: risk on, risk off. Panic, capitulation, extreme fear. Extreme bullish,
extreme bearish, caution ... to help guide us not only in the present but also in the future".

  1. the site serves the page with the reads and heat map sections and both scripts (waits for the Pages deploy)
  2. desktop: the tiles carry the engine's mood and weeks-ahead verdict; every read has a row with its S&P 500 record;
     clicking a read opens the other markets, both halves and its latest spells; the week-by-week strip, the mood years
     map since 1996 (and its change view) and the reads-by-year map are drawn; the shared heat maps draw (risk tiles,
     flows, years since 1996) and every heat map tab opens; a heat tile click opens that stock's footprints
  3. a phone's width: nothing off the side; no script error anywhere

Screenshots go in the report (SHOT blocks) to be LOOKED at. Nothing is written, nothing is invoked. The sign-in held in
the browser is made up (no account is touched).
"""
from pathlib import Path
import base64
import importlib.util
import json
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_8132_smart_money_reads_browser_proof"
BUCKET = "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
LOOK = """() => { const t = id => { const e = document.getElementById(id); return e ? e.innerText.replace(/\\s+/g, ' ').trim() : null; }, n = sel => document.querySelectorAll(sel).length,
  rows = sel => [...document.querySelectorAll(sel)].map(r => r.innerText.replace(/\\s+/g, ' ').trim());
  return { status: t('smr-status'), tiles: rows('#smr-tiles .fp-tile'), readRows: rows('#smr-reads tbody tr'), base: (rows('#smr-reads tr.smr-base')[0] || ''),
    detail: (t('smr-detail') || '').slice(0, 1500), detailRows: n('#smr-detail tbody tr'), analogs: (t('smr-analogs') || '').slice(0, 900),
    stripRects: n('#smr-strip svg rect[data-smr-tip]'), stripKey: n('#smr-strip-key span'), yearsRows: n('#smr-years tbody tr'), years0: (rows('#smr-years tbody tr').slice(-1)[0] || ''),
    years1: (rows('#smr-years tbody tr')[0] || ''), ryearsRows: n('#smr-ryears tbody tr'), gauges: n('#smr-gauges tbody tr'), tells: n('#smr-tells li'),
    hstatus: t('smh-status'), hrisk: n('#smh-risk .ws-tile'), hflows: n('#smh-flows tr'), hyears: n('#smh-years th'), hmmf: n('#smh-mmf tr'),
    hstocks: n('#smh-crowd-stocks .smh-tile'), hfunds: n('#smh-crowd-funds .smh-tile'), hboards: n('#smh-boards .smh-tile'), hmarkets: n('#smh-markets tr'),
    stock: ((document.querySelector('#fp-stock h2') || {}).innerText || '').replace(/\\s+/g, ' ').trim(),
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth, gate: document.documentElement.classList.contains('jh-landing-on') }; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=30) as resp:
        return resp.read().decode("utf-8", "replace")


def main():
    import boto3
    from ops_report import report
    A = load("ops_6846")
    s3 = boto3.client("s3", region_name="us-east-1")
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 8132 - market reads and heat maps on the live site, in a real browser (read only)")
        d = json.loads(s3.get_object(Bucket=BUCKET, Key="data/smart-money-reads.json")["Body"].read())
        r.log("reads doc: version %s, week %s, mood %s, outlook %s, active %s" % (d.get("version"), d["now"]["week"], d["now"]["mood"], d["outlook"]["verdict"], d["now"]["active"]))

        r.section("1. the site serves the page")
        page_ok = False
        for _ in range(45):
            try:
                html = fetch(BASE + "/smart-money-footprints.html?t=%d" % (time.time() * 1000))
                js = fetch(BASE + "/jh-smart-money-reads.js?t=%d" % (time.time() * 1000))
                if 'id="smr-host"' in html and 'id="smh-host"' in html and "10% fall odds" in js:
                    page_ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(page_ok, "the site serves the page with the reads and heat map sections, and the reads script"):
            r.kv(status="RED")
            sys.exit(1)

        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)

            def look(page):
                for _ in range(6):
                    try:
                        return page.evaluate(LOOK)
                    except Exception:  # noqa: BLE001
                        page.wait_for_timeout(800)
                return {}

            def until(page, test, tries=40, step=500):
                x = look(page)
                for _ in range(tries):
                    if test(x):
                        return x
                    page.wait_for_timeout(step)
                    x = look(page)
                return x

            def snap(page, name, sel=None, quality=60):
                if sel:
                    page.evaluate("(s) => { const e = document.querySelector(s); if (e) e.scrollIntoView({ block: 'start' }); }", sel)
                    page.wait_for_timeout(400)
                shots[name] = page.screenshot(type="jpeg", quality=quality)

            def click(page, sel):
                page.evaluate("(s) => { const e = document.querySelector(s); if (e) { e.scrollIntoView({ block: 'center' }); e.dispatchEvent(new MouseEvent('click', {bubbles: true})); } }", sel)
                page.wait_for_timeout(600)

            r.section("2. desktop")
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:180]))
            page.goto("%s/smart-money-footprints.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            x = until(page, lambda x: x.get("readRows") and x.get("yearsRows") and x.get("hrisk"))
            r.log("status: %s" % x.get("status"))
            for t in x.get("tiles") or []:
                r.log("   tile: %s" % t)
            tiles = " ".join(x.get("tiles") or [])
            mood = d["now"]["mood"]
            check(mood is not None and ("smart money mood %d" % int(mood + 0.5)) in tiles.lower(), "the mood tile reads %s" % mood)
            word = {"TAILWIND": "History leans up", "HEADWIND": "History leans down", "NO CLEAR EDGE": "No clear edge", "NOT ENOUGH HISTORY": "Not enough history"}[d["outlook"]["verdict"]]
            check(word in tiles, "the weeks-ahead tile says %s" % word)
            check(len(x.get("readRows") or []) == len(d["reads"]), "one row per read: %s on the page, %s in the doc" % (len(x.get("readRows") or []), len(d["reads"])))
            r.log("   yardstick: %s" % x.get("base"))
            for q in x.get("readRows") or []:
                r.log("   %s" % q[:240])
            check(not any("NaN" in q or "undefined" in q or "object Object" in q for q in (x.get("readRows") or []) + (x.get("tiles") or [])), "every read row reads in words and numbers")
            snap(page, "1-reads", "#smr-status")
            tested = [q for q in d["reads"] if (q.get("test") or {}).get("weeks")]
            pick = tested[0]["id"] if tested else d["reads"][0]["id"]
            click(page, '[data-smr-read="%s"]' % pick)
            y = until(page, lambda y: y.get("detailRows"))
            check((y.get("detailRows") or 0) >= 2 and "Does it hold up?" in (y.get("detail") or ""), "a click on %s opens its markets (%s rows), halves and spells" % (pick, y.get("detailRows")))
            r.log("   %s" % (y.get("detail") or "")[:900])
            snap(page, "2-read-detail", "#smr-detail")
            r.log("   analogs: %s" % (x.get("analogs") or "")[:700])
            check(x.get("stripRects", 0) > 0 and x.get("stripKey") == len(d["reads"]), "the week-by-week strip: %s cells, %s keys" % (x.get("stripRects"), x.get("stripKey")))
            check(x.get("yearsRows", 0) >= 30 and (x.get("years0") or "").startswith("1996"), "the mood map runs %s years back to 1996: last row %s" % (x.get("yearsRows"), (x.get("years0") or "")[:120]))
            r.log("   newest year: %s" % (x.get("years1") or "")[:200])
            snap(page, "3-strip", "#smr-strip")
            snap(page, "4-mood-years", "#smr-years")
            click(page, '[data-smr-years="yoy"]')
            y = look(page)
            check(y.get("years1") != x.get("years1"), "the change-vs-a-year view redraws the map: %s" % (y.get("years1") or "")[:160])
            snap(page, "5-mood-yoy", "#smr-years")
            check(x.get("ryearsRows", 0) >= 30, "the reads-by-year map: %s years" % x.get("ryearsRows"))
            check(x.get("gauges", 0) >= 4 and x.get("tells", 0) >= 1, "fear gauge parts %s, today's tells %s" % (x.get("gauges"), x.get("tells")))
            snap(page, "6-reads-years", "#smr-ryears")

            r.log("heat maps status: %s" % x.get("hstatus"))
            check(x.get("hrisk", 0) >= 2 and x.get("hflows", 0) > 2 and x.get("hyears", 0) > 25, "shared heat maps: %s risk tiles, %s flow rows, %s year columns" % (x.get("hrisk"), x.get("hflows"), x.get("hyears")))
            snap(page, "7-heat-risk", "#smh-status")
            seen = {}
            for v, key in (("stocks", "hstocks"), ("funds", "hfunds"), ("boards", "hboards"), ("markets", "hmarkets")):
                click(page, '[data-smh-view="%s"]' % v)
                y = until(page, lambda y, k=key: y.get(k), tries=12)
                seen[v] = y.get(key)
                snap(page, "8-heat-%s" % v, "#smh-host")
            r.log("   heat map tabs: %s" % seen)
            check(all(seen.values()), "every heat map tab draws: %s" % seen)
            click(page, '[data-smh-view="stocks"]')
            page.evaluate("() => { const t = document.querySelector('#smh-crowd-stocks [data-smh-link^=\"s=\"]'); if (t) t.dispatchEvent(new MouseEvent('click', {bubbles: true})); }")
            y = until(page, lambda y: y.get("stock"), tries=20)
            check(bool(y.get("stock")), "a heat map tile opens that stock's footprints: %s" % y.get("stock"))
            check(x.get("wide", 1) <= 0 and not x.get("gate"), "nothing off the side (%s px), no sign-in gate" % x.get("wide"))
            check(not errs, "no script error on the page%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("3. a phone's width")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs3 = []
            page.on("pageerror", lambda e: errs3.append(str(e)[:180]))
            page.goto("%s/smart-money-footprints.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            y = until(page, lambda y: y.get("readRows") and y.get("yearsRows") and y.get("hrisk"))
            check(y.get("wide", 1) <= 0, "on a phone nothing runs off the side (%s px); tables scroll inside their own box" % y.get("wide"))
            snap(page, "9-phone-tiles", "#smr-status", quality=55)
            snap(page, "10-phone-years", "#smr-years", quality=55)
            snap(page, "11-phone-heat", "#smh-status", quality=55)
            check(not errs3, "no script error on the phone%s" % ((": " + "; ".join(errs3[:3])) if errs3 else ""))
            ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), week=d["now"]["week"], screenshots=len(shots))
        if not fails:
            r.ok("market reads and heat maps work on the live site: %s/smart-money-footprints.html" % BASE)


if __name__ == "__main__":
    main()
