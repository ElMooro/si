#!/usr/bin/env python3
"""ops 8361 - phone recheck of asset-performance.html after commit 88b2a738c (header scrolls away on phones, sections
clear the sticky bar on desktop, the year-over-year asset list names each asset once). Read-only: a real browser at
phone (390 px) and desktop width, screenshots in the report (SHOT blocks). Writes nothing.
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

NAME = "ops_8361_asset_performance_phone_recheck"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()

LOOK = """() => { const h = document.querySelector('header.ap-top');
  const hr = h ? h.getBoundingClientRect() : null; const s = document.getElementById('s-maps');
  const sr = s ? s.getBoundingClientRect() : null;
  const opts = [...document.querySelectorAll('#ap-yoy-sel option')].map(o => o.textContent);
  return { pos: h ? getComputedStyle(h).position : null, headBottom: hr ? Math.round(hr.bottom) : null,
    mapsTop: sr ? Math.round(sr.top) : null, rows: document.querySelectorAll('#ap-grid tbody tr').length,
    opts: opts.length, doubled: opts.filter(t => /^(.+) · \\1$/.test(t)).slice(0, 5), firstOpt: opts[0] || null,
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

        r.section("1. the fixed page is served")
        live = False
        while time.time() - T0 < 15 * 60:
            try:
                html = fetch("%s/asset-performance.html?t=%d" % (BASE, time.time() * 1000))
                if "position:static" in html and "scroll-margin-top" in html:
                    live = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(live, "the site serves the fixed asset-performance.html"):
            sys.exit(1)
        r.section("2. real browser")
        A = load("ops_6846")
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            for label, vp in (("phone", {"width": 390, "height": 844}), ("desktop", {"width": 1440, "height": 900})):
                ctx = browser.new_context(viewport=vp, user_agent=UA, device_scale_factor=2 if label == "phone" else 1)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
                page.goto("%s/asset-performance.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                x = {}
                for _ in range(80):
                    try:
                        x = page.evaluate(LOOK)
                    except Exception:  # noqa: BLE001
                        x = {}
                    if x.get("rows") and x.get("opts"):
                        break
                    page.wait_for_timeout(500)
                page.evaluate("() => { const e = document.getElementById('s-maps'); if (e) e.scrollIntoView({ block: 'start' }); }")
                page.wait_for_timeout(700)
                y = page.evaluate(LOOK)
                r.log("%s: %s / after scroll %s" % (label, json.dumps(x)[:600], json.dumps(y)[:600]))
                if label == "phone":
                    check(y.get("pos") == "static", "phone: header scrolls away with the page (position %s)" % y.get("pos"))
                    check((y.get("headBottom") or 0) <= (y.get("mapsTop") or 0) or (y.get("headBottom") or 0) <= 0,
                          "phone: nothing covers the heat map heading (header bottom %s, section top %s)" % (y.get("headBottom"), y.get("mapsTop")))
                    shots["21-phone-maps"] = page.screenshot(type="jpeg", quality=50)
                else:
                    check(y.get("pos") == "sticky", "desktop: header stays on top (position %s)" % y.get("pos"))
                    check((y.get("mapsTop") or 0) >= (y.get("headBottom") or 0),
                          "desktop: heat map heading clears the header (header bottom %s, section top %s)" % (y.get("headBottom"), y.get("mapsTop")))
                    shots["22-desktop-maps"] = page.screenshot(type="jpeg", quality=55)
                check(not y.get("doubled"), "%s: asset list names each asset once (first: %s)%s" % (label, y.get("firstOpt"), (" doubled: %s" % y.get("doubled")) if y.get("doubled") else ""))
                check((y.get("wide") or 0) <= 0, "%s: nothing off the side (%s px)" % (label, y.get("wide")))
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
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
