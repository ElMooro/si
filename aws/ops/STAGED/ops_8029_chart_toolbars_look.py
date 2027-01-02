#!/usr/bin/env python3
"""ops 8029 - read-only look at chart.html and chart-pro.html before the tool bars / chart switcher / search work
(Khalid, 2026-12-16 15:40 UTC: "add all tools and bottom and left to my chart and chart pro ... drop down menu ... switch betwen my
main chart and 2nd chart ... search bar ... designed like this search everything. Color tabs etc").
Screenshots of both charts, their left edge, and each search box open on "BTBT". Writes nothing but this report.
"""
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_8029_chart_toolbars_look"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131 Safari/537.36"

FACTS = """() => { const q = s => [...document.querySelectorAll(s)];
  const r = e => { const b = e.getBoundingClientRect(); return [Math.round(b.x), Math.round(b.y), Math.round(b.width), Math.round(b.height)]; };
  const out = { url: location.pathname, w: innerWidth, h: innerHeight };
  const rail = document.getElementById('rail');
  if (rail) { out.rail = r(rail); out.railBtns = q('#rail button, #rail [data-g], #rail [title]').map(e => (e.title || e.getAttribute('aria-label') || e.textContent || '').trim().slice(0, 30)).slice(0, 60); }
  out.bars = q('body > *, .row > *, .main > *').filter(e => { const b = e.getBoundingClientRect(); return b.height > 0 && b.height < 120; }).map(e => (e.id || e.className || e.tagName).toString().slice(0, 40) + ':' + r(e).join(',')).slice(0, 60);
  out.searchInputs = q('input[type=text],input[type=search],input:not([type])').filter(e => e.offsetParent).map(e => (e.id || '') + '|' + (e.placeholder || '').slice(0, 60) + '|' + r(e).join(','));
  out.pro = typeof State !== 'undefined' ? { charts: Object.keys(State._charts || {}), active: State.activeTicker, tf: State.tf && State.tf.label } : null;
  out.topText = (document.querySelector('header') || document.body).innerText.replace(/\\s+/g, ' ').slice(0, 600);
  out.bottom = q('*').filter(e => { const b = e.getBoundingClientRect(); return b.height > 10 && b.height < 60 && b.width > 300 && b.bottom > innerHeight - 80 && b.bottom <= innerHeight + 2; }).map(e => (e.id || e.className || e.tagName).toString().slice(0, 40) + ':' + r(e).join(',') + ':' + e.innerText.replace(/\\s+/g, ' ').slice(0, 120)).slice(0, 12);
  return out; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def main():
    from ops_report import report
    shots = {}
    with report(NAME) as r:
        A = load("ops_6846")
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            br = A.launch(p, r.log)
            for label, path in (("main", "/chart.html?s=SPY"), ("pro", "/chart-pro.html?s=SPY")):
                ctx = br.new_context(viewport={"width": 1600, "height": 900}, user_agent=UA)
                ctx.add_init_script("try { sessionStorage.setItem('jh-autohide-session', '0'); } catch (e) {}")
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:160]))
                page.goto(BASE + path + "&nocache=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                page.wait_for_timeout(14000)
                try:
                    r.log("%s facts: %s" % (label, json.dumps(page.evaluate(FACTS))[:6000]))
                except Exception as e:  # noqa: BLE001
                    r.warn("%s facts: %s" % (label, str(e)[:200]))
                shots["%s-1-full" % label] = page.screenshot(type="jpeg", quality=60)
                shots["%s-2-left" % label] = page.screenshot(type="jpeg", quality=70, clip={"x": 0, "y": 0, "width": 420, "height": 900})
                shots["%s-3-bottom" % label] = page.screenshot(type="jpeg", quality=70, clip={"x": 0, "y": 700, "width": 1600, "height": 200})
                try:
                    if label == "main":
                        page.evaluate("() => window.JHUniSearch && JHUniSearch.open({ q: 'BTBT' })")
                    else:
                        page.click("#search-input", timeout=5000)
                        page.keyboard.type("BTBT", delay=60)
                    page.wait_for_timeout(6000)
                    shots["%s-4-search" % label] = page.screenshot(type="jpeg", quality=65)
                    page.keyboard.press("Escape")
                    if label == "main":
                        page.evaluate("() => window.JHUniSearch && JHUniSearch.open({ q: '' })")
                        page.wait_for_timeout(4000)
                        shots["%s-5-search-empty" % label] = page.screenshot(type="jpeg", quality=65)
                except Exception as e:  # noqa: BLE001
                    r.warn("%s search: %s" % (label, str(e)[:200]))
                r.log("%s script errors: %s" % (label, errs[:5]))
                ctx.close()
            br.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(screenshots=len(shots))
        r.ok("looked at both charts")


if __name__ == "__main__":
    main()
