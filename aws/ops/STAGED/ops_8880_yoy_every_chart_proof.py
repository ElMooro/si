#!/usr/bin/env python3
"""ops 8880 - live proof of year-over-year change on every chart (Khalid, 2026-12-17: "Add percent change from a year
ago to all charts in my system including the visuals in the Fed sedurities held outright"). Read only.
  1. waits until the site serves the new code (heat module 1.1.0, chart switch 1.2.0, month-chart kit switch, desk bundle).
  2. real browser at desktop and phone width:
     - Fed securities held outright #fh: detail Level -> YoY %, mix and maturity Share -> YoY chg, pts
     - ICE BofA #fh: detail YoY chg, bp and YoY %, stress map YoY %, pairs YoY chg, bp
     - Macro desk (macro-economic-data.html): a strip's YoY button draws the year-ago line
     - month-by-month kit (unemployment.html, taiwan-revenue.html): each chart's Level / YoY switch
     - economic-surprise.html: the site-wide switch offers YoY chg, and pressing YoY % on a line across zero turns to YoY chg
     nothing off the side, no script error; screenshots in the report (SHOT blocks).
"""
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

NAME = "ops_8880_yoy_every_chart_proof"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()
NEED = {"/jh-fred-heat.js": "VERSION: '1.1.0'", "/jh-chart-modes.js": '"yoyd", "YoY chg"', "/jh-month-charts.js": "mc-views",
        "/assets/jh-workspaces.js": "static yoyPoints(", "/jh-surprise.js": "growth surprise' }]"}

COMMON = """() => ({ wide: document.documentElement.scrollWidth - document.documentElement.clientWidth })"""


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

        r.section("1. the site serves the new code")
        live = {}
        while time.time() - T0 < 30 * 60:
            for path, mark in NEED.items():
                if live.get(path):
                    continue
                try:
                    live[path] = mark in fetch("%s%s?nocache=%d" % (BASE, path, time.time() * 1000))
                except Exception:  # noqa: BLE001
                    live[path] = False
            if all(live.values()):
                break
            time.sleep(20)
        for path in NEED:
            check(live.get(path), "live: %s" % path)
        if not all(live.values()):
            sys.exit(1)

        A = load("ops_6846")
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)

            def ev(page, js, arg=None):
                for _ in range(6):
                    try:
                        return page.evaluate(js, arg) if arg is not None else page.evaluate(js)
                    except Exception:  # noqa: BLE001
                        page.wait_for_timeout(800)
                return None

            def until(page, js, tries=90, step=500, arg=None):
                x = ev(page, js, arg)
                for _ in range(tries):
                    if x:
                        return x
                    page.wait_for_timeout(step)
                    x = ev(page, js, arg)
                return x

            def snap(page, name, sel=None, q=55):
                if sel:
                    ev(page, "(s) => { const e = document.querySelector(s); if (e) e.scrollIntoView({ block: 'start' }); return 1; }", sel)
                    page.wait_for_timeout(500)
                shots[name] = page.screenshot(type="jpeg", quality=q)

            def press(page, sel):
                ok = ev(page, "(s) => { const b = document.querySelector(s); if (!b) return 0; b.click(); return 1; }", sel)
                page.wait_for_timeout(700)
                return ok

            def on(page, sel):
                return ev(page, "(s) => { const b = document.querySelector(s); return !!b && (b.classList.contains('on') || b.getAttribute('aria-pressed') === 'true'); }", sel)

            def text(page, sel):
                return ev(page, "(s) => { const e = document.querySelector(s); return e ? e.innerText.slice(0, 400) : ''; }", sel) or ""

            for label, vp in (("desktop", {"width": 1440, "height": 900}), ("phone", {"width": 390, "height": 844})):
                ctx = browser.new_context(viewport=vp, user_agent=UA, device_scale_factor=2 if label == "phone" else 1)
                d = label[0]

                def open_page(path, ready_js):
                    page = ctx.new_page()
                    errs = []
                    page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
                    page.goto("%s%s?nocache=%d" % (BASE, path, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                    ok = until(page, ready_js)
                    page.wait_for_timeout(2000)
                    return page, errs, ok

                def finish(page, errs, tag):
                    w = (ev(page, COMMON) or {}).get("wide", 99)
                    check(w <= 0, "%s %s: nothing off the side (%s px)" % (tag, label, w))
                    check(not errs, "%s %s: no script error%s" % (tag, label, (": " + "; ".join(errs[:3])) if errs else ""))
                    page.close()

                # Fed securities held outright
                page, errs, ok = open_page("/securities-held-outright.html", "() => document.getElementById('fh') && document.getElementById('fh').getAttribute('data-fh-ready') === '1' && !!document.querySelector('[data-vw=\"dc:yoy\"]')")
                if check(ok, "held outright %s: heat map ready with the view switches" % label):
                    snap(page, "1%s1-detail-level" % d, "#fh-dvb")
                    press(page, '[data-vw="dc:yoy"]')
                    check(on(page, '[data-vw="dc:yoy"]') and "year" in text(page, "#fh-dh").lower() + text(page, "#fh-dk").lower(),
                          "held outright %s: detail chart YoY %% (%s)" % (label, text(page, "#fh-dk")[:160]))
                    snap(page, "1%s2-detail-yoy" % d, "#fh-dvb")
                    for vk in ("mix", "mat"):
                        press(page, '[data-vw="%s:yoy"]' % vk)
                        check(on(page, '[data-vw="%s:yoy"]' % vk), "held outright %s: %s bars switch to YoY chg, pts" % (label, vk))
                    snap(page, "1%s3-mix-yoy" % d, '[data-vw="mix:yoy"]')
                finish(page, errs, "held outright")

                # ICE BofA
                page, errs, ok = open_page("/ice-bofa-indices.html", "() => document.getElementById('fh') && document.getElementById('fh').getAttribute('data-fh-ready') === '1' && !!document.querySelector('[data-vw=\"dc:bp\"]')")
                if check(ok, "ICE BofA %s: heat map ready with the view switches" % label):
                    for key in ("dc:bp", "dc:pct", "st:yoy", "pc:bp"):
                        press(page, '[data-vw="%s"]' % key)
                        check(on(page, '[data-vw="%s"]' % key), "ICE BofA %s: %s pressed and drawn" % (label, key))
                        if key in ("dc:bp", "st:yoy"):
                            snap(page, "2%s-%s" % (d, key.replace(":", "-")), '[data-vw="%s"]' % key)
                    r.log("ICE BofA %s stress note: %s" % (label, text(page, "#fh-sm")[:200]))
                finish(page, errs, "ICE BofA")

                # Macro desk strips
                page, errs, ok = open_page("/macro-economic-data.html", "() => document.querySelectorAll('.macro-hist [data-view=\"yoy\"]').length > 0")
                if check(ok, "macro desk %s: strips carry Level / YoY buttons (%s)" % (label, ev(page, "() => document.querySelectorAll('.macro-hist [data-view=\"yoy\"]').length"))):
                    press(page, '.macro-hist [data-view="yoy"]')
                    got = until(page, "() => { const b = document.querySelector('.macro-hist [data-view=\"yoy\"]'); const h = b && b.closest('.macro-hist'); return h && b.getAttribute('aria-pressed') === 'true' && /year ago/.test(h.innerText) ? h.innerText.slice(0, 300) : ''; }", tries=40)
                    check(bool(got), "macro desk %s: the first strip draws its change from a year ago (%s)" % (label, (got or "")[:200].replace("\n", " ")))
                    snap(page, "3%s-macro-yoy" % d, ".macro-hist")
                finish(page, errs, "macro desk")

                # month-by-month kit
                for path, tag in (("/unemployment.html", "unemployment"), ("/taiwan-revenue.html", "Taiwan revenue")):
                    page, errs, ok = open_page(path, "() => document.querySelectorAll('[data-mc-view$=\":yoy\"]').length > 0")
                    n = ev(page, "() => document.querySelectorAll('[data-mc-view$=\":yoy\"]').length")
                    if check(ok, "%s %s: month charts carry Level / YoY switches (%s)" % (tag, label, n)):
                        vid = ev(page, "() => document.querySelector('[data-mc-view$=\":yoy\"]').getAttribute('data-mc-view')")
                        press(page, '[data-mc-view="%s"]' % vid)
                        got = until(page, "(v) => { const b = document.querySelector('[data-mc-view=\"' + v + '\"]'); return b && b.getAttribute('aria-pressed') === 'true' ? (b.parentNode.parentNode.innerText || '').slice(0, 200) : ''; }", tries=30, arg=vid)
                        check(bool(got), "%s %s: %s pressed, chart redrawn as change from a year ago" % (tag, label, vid))
                        snap(page, "4%s-%s" % (d, tag.split()[0]), '[data-mc-view="%s"]' % vid)
                    finish(page, errs, tag)

                # site-wide switch on a line that crosses zero
                page, errs, ok = open_page("/economic-surprise.html", "() => !!document.querySelector('#si-chart .jhcm, #si-chart ~ .jhcm, .jhcm')")
                if check(ok, "economic surprise %s: the site-wide switch is on the chart" % label):
                    has = ev(page, "() => Array.from(document.querySelectorAll('.jhcm button')).map(b => b.textContent)")
                    check("YoY chg" in (has or []), "economic surprise %s: switch offers %s" % (label, has))
                    press(page, '.jhcm button[data-m="yoy"]')
                    got = until(page, "() => { const b = document.querySelector('.jhcm button[data-m=\"yoyd\"]'), n = document.querySelector('.jhcm .jhcm-n'); return b && b.classList.contains('on') ? (n ? n.textContent : 'on') : ''; }", tries=20)
                    check(bool(got), "economic surprise %s: YoY %% on a line across zero turns to YoY chg (%s)" % (label, got))
                    snap(page, "5%s-surprise" % d, "#si-chart")
                finish(page, errs, "economic surprise")
                ctx.close()
            browser.close()
        for k, img in sorted(shots.items()):
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), screenshots=len(shots))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
