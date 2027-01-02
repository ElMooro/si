#!/usr/bin/env python3
"""ops 7063 - which part of data.html is wider than the window (READ-ONLY).

ops 7054 found data.html wider than the window once the world map was on it (521 px on a phone).  This op opens the live
page at a desktop and a phone width and says which elements reach past the right edge - with the map in place, and again
with the map taken out of the page in the browser - so the cause is known before anything is changed.
Nothing is deployed, invoked or written.  Re-runnable.
"""
from datetime import datetime, timezone
from pathlib import Path
import importlib.util
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7063_data_page_width_probe"
BASE = "https://justhodl.ai"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
PROBE = """() => { const W = document.documentElement.clientWidth, out = [];
  for (const e of document.querySelectorAll('body *')) { const r = e.getBoundingClientRect(); if (r.width > 0 && r.right > W + 1 && getComputedStyle(e).position !== 'fixed') {
    let inMap = !!e.closest('[data-jwm-desk]'), clipped = false; for (let p = e.parentElement; p && p !== document.body; p = p.parentElement) { const o = getComputedStyle(p).overflowX; if (o === 'auto' || o === 'hidden' || o === 'scroll') { clipped = true; break; } }
    out.push({ tag: e.tagName.toLowerCase(), id: e.id || '', cls: String(e.className && e.className.baseVal !== undefined ? e.className.baseVal : e.className).slice(0, 60), right: Math.round(r.right), width: Math.round(r.width), inMap, clipped,
               text: (e.childElementCount ? '' : (e.textContent || '').trim().slice(0, 50)) }); } }
  out.sort((a, b) => b.right - a.right);
  return { W, wide: document.documentElement.scrollWidth - W, body: document.body.scrollWidth, n: out.length, free: out.filter(x => !x.clipped).slice(0, 14), inMapFree: out.filter(x => x.inMap && !x.clipped).length }; }"""


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def main():
    from ops_report import report
    now = datetime.now(timezone.utc)
    A = load("ops_6846")
    with report(NAME) as r:
        def say(text, limit=2600):
            r.log(clean(text)[:limit])

        r.heading("7063 - data.html: what is wider than the window, %s (read-only)" % now.isoformat(timespec="minutes"))
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            for label, kw in (("desktop 1440", {"viewport": {"width": 1440, "height": 950}}), ("phone 390", {"viewport": {"width": 390, "height": 844}, "device_scale_factor": 2, "is_mobile": True, "has_touch": True})):
                r.section(label)
                ctx = browser.new_context(user_agent=UA, **kw)
                page = ctx.new_page()
                page.goto(BASE + "/data.html?t=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                try:
                    page.wait_for_selector("[data-jwm-desk='worlddata'][data-jwm-on='ready'] .jwm-map svg .jwm-land", timeout=45000)
                    page.wait_for_function("() => document.querySelectorAll('#g a.card').length > 20", timeout=45000)
                except Exception as exc:                 # noqa: BLE001
                    say("the page did not finish: %s" % str(exc)[:160])
                page.wait_for_timeout(2500)
                a = page.evaluate(PROBE)
                say("with the map: the window is %d px, the document %d px wider; %d elements reach past the right edge, %d of them inside the map and not inside a scrolling box" % (a["W"], a["wide"], a["n"], a["inMapFree"]))
                for x in a["free"]:
                    say("  %s" % json.dumps(x))
                page.evaluate("() => { const h = document.querySelector('[data-jwm-desk]'); if (h) h.remove(); }")
                page.wait_for_timeout(600)
                b = page.evaluate(PROBE)
                say("with the map taken out in the browser: the document is %d px wider than the window; %d elements reach past the right edge" % (b["wide"], b["n"]))
                for x in b["free"][:8]:
                    say("  %s" % json.dumps(x))
                ctx.close()
            browser.close()
        r.ok("probe complete; nothing was changed")


if __name__ == "__main__":
    main()
