#!/usr/bin/env python3
"""ops 8562 - browser recheck (also: month map labels stay in view, S&P 500 row under each header) of the sector exposure heat maps on sector-tilt.html after the black background fix
(ops 8561 ran the engine and passed every check except html background rgb(11, 12, 14) from the design kit).
Read-only: desktop and phone, screenshots in the report (SHOT blocks).
"""
from datetime import datetime, timezone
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

NAME = "ops_8562_sector_exposure_browser_recheck"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED = "justhodl-sector-exposure", "justhodl-sector-exposure-daily"
DOC = "data/sector-exposure.json"
PUSHED = datetime(2026, 12, 16, 15, 50, 0, tzinfo=timezone.utc)
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()

LOOK = """() => { const n = s => document.querySelectorAll(s).length;
  const t = id => { const e = document.getElementById(id); return e ? e.innerText.replace(/\\s+/g, ' ').trim() : null; };
  const first = (sel) => { const r = document.querySelector(sel); return r ? r.getAttribute('data-s') : null; };
  const cv = document.getElementById('sx-mon');
  return { ready: document.getElementById('sx') && document.getElementById('sx').getAttribute('data-sx-ready'),
    read: (t('sx-read') || '').slice(0, 600), asof: t('sx-asof'), tiles: n('#sx-tiles .sx-tile'),
    gridRows: n('#sx-grid tr[data-s]'), gridFirst: first('#sx-grid tr[data-s]'), tm: n('#sx-tm .sx-box'),
    rot: n('#sx-rot svg circle[data-rot]'), years: n('#sx-years tr'), y96: /'96/.test(t('sx-years') || ''), yearsFirst: (document.querySelector('#sx-years tr.sx-b th') || {innerText: ''}).innerText,
    mon: cv ? cv.width : 0, rs: n('#sx-rs svg path'), corr: n('#sx-corr td'), risk: n('#sx-risk tr'), exp: (t('sx-exp') || '').slice(0, 300),
    oldSection: n('[data-sector-research="tilt"] table'),
    bg: getComputedStyle(document.body).backgroundColor, htmlBg: getComputedStyle(document.documentElement).backgroundColor,
    bAt: ['#sx-grid', '#sx-years'].map(s => { const tr = [].slice.call(document.querySelectorAll(s + ' tr')); return tr.findIndex(x => x.classList.contains('sx-b')); }),
    monLab: n('#sx-mon-lab b'), monLabSeen: (() => { const l = document.querySelector('#sx-mon-lab'); if (!l) return 0; const b = l.getBoundingClientRect(), w = document.getElementById('sx-mon-wrap').getBoundingClientRect(); return b.left >= w.left - 1 && b.width > 20 ? 1 : 0; })(),
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth }; }"""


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
    from ops_report import report
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.section("3. the live page in a real browser")
        page_ok = False
        for _ in range(45):
            try:
                html = fetch(BASE + "/sector-tilt.html?t=%d" % (time.time() * 1000))
                m = re.search(r'src="(/jh-sector-exposure-visuals\.js[^"]*)"', html)
                js = fetch(BASE + (m.group(1) if m else "/jh-sector-exposure-visuals.js") + ("&" if m and "?" in m.group(1) else "?") + "t=%d" % (time.time() * 1000))
                if 'id="sx"' in html and "JHSectorExposure" in js and "#000!important" in js and "sx-mon-lab" in js:
                    page_ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(page_ok, "the site serves sector-tilt.html with the visuals script (black background fix)"):
            sys.exit(1)
        A = load("ops_6846")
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

            def until(page, test, tries=80, step=500):
                x = look(page)
                for _ in range(tries):
                    if test(x):
                        return x
                    page.wait_for_timeout(step)
                    x = look(page)
                return x

            def snap(page, name, sel=None, quality=55):
                if sel:
                    page.evaluate("(s) => { const e = document.querySelector(s); if (e) e.scrollIntoView({ block: 'start' }); }", sel)
                    page.wait_for_timeout(500)
                shots[name] = page.screenshot(type="jpeg", quality=quality)

            for label, vp in (("desktop", {"width": 1440, "height": 900}), ("phone", {"width": 390, "height": 844})):
                ctx = browser.new_context(viewport=vp, user_agent=UA, device_scale_factor=2 if label == "phone" else 1)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
                page.goto("%s/sector-tilt.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                x = until(page, lambda x: x.get("ready") and x.get("gridRows") and x.get("rs"))
                r.log("%s: %s" % (label, json.dumps(x)[:2000]))
                check(x.get("gridFirst") == "SPY" and "S&P" in (x.get("yearsFirst") or ""), "%s: the S&P 500 is the first row" % label)
                check(x.get("gridRows") == 12 and (x.get("tm") or 0) >= 11 and (x.get("rot") or 0) >= 10 and x.get("y96") and (x.get("mon") or 0) > 300
                      and (x.get("rs") or 0) >= 1 and (x.get("corr") or 0) >= 100 and (x.get("tiles") or 0) >= 8,
                      "%s: grid, treemap, rotation, years since 1996, month map, RS chart, correlation, tiles all drawn" % label)
                check(x.get("bg") in ("rgb(0, 0, 0)", "rgba(0, 0, 0, 0)") and x.get("htmlBg") == "rgb(0, 0, 0)", "%s: black background (%s / %s)" % (label, x.get("bg"), x.get("htmlBg")))
                check(x.get("bAt") == [1, 1], "%s: the S&P 500 row sits right under the header in the grid and the years map (%s)" % (label, x.get("bAt")))
                check(x.get("monLab") == 11 and x.get("monLabSeen") == 1, "%s: the month map names every sector at the left (%s labels)" % (label, x.get("monLab")))
                check((x.get("wide") or 0) <= 0, "%s: nothing off the side (%s px)" % (label, x.get("wide")))
                if label == "desktop":
                    snap(page, "01-desktop-top", "#sx")
                    snap(page, "02-desktop-grid", "#sx-grid")
                    snap(page, "03-desktop-treemap", "#sx-tm-head")
                    page.evaluate("() => { const b = document.querySelector('#sx-tm .sx-box[data-tm]'); if (b) b.click(); }")
                    page.wait_for_timeout(600)
                    snap(page, "04-desktop-treemap-members", "#sx-tm-head")
                    snap(page, "05-desktop-rotation", "#sx-rot")
                    snap(page, "06-desktop-years", "#sx-years")
                    page.evaluate("() => { const b = document.querySelector('[data-ym=\"c\"]'); if (b) b.click(); }")
                    page.wait_for_timeout(500)
                    snap(page, "07-desktop-years-change", "#sx-years")
                    snap(page, "08-desktop-months", "#sx-mon-wrap")
                    snap(page, "09-desktop-rs", "#sx-rs-pick")
                    snap(page, "10-desktop-corr", "#sx-corr")
                    page.fill("input[name=XLK]", "10000")
                    page.fill("input[name=XLU]", "-5000")
                    page.wait_for_timeout(500)
                    e = look(page).get("exp") or ""
                    check("equivalent" in e and "$" in e, "desktop: your exposure draws from the form (%s)" % e[:160])
                    snap(page, "11-desktop-exposure", "#sx-exp")
                else:
                    snap(page, "21-phone-top", "#sx", quality=50)
                    snap(page, "22-phone-grid", "#sx-grid", quality=50)
                    snap(page, "23-phone-treemap", "#sx-tm-head", quality=50)
                    snap(page, "24-phone-rotation", "#sx-rot", quality=50)
                    snap(page, "25-phone-years", "#sx-years", quality=50)
                    snap(page, "26-phone-months", "#sx-mon-wrap", quality=50)
                check(not errs, "%s: no script error%s" % (label, (": " + "; ".join(errs[:3])) if errs else ""))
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
            r.ok("sector exposure heat maps live: %s/sector-tilt.html" % BASE)
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
