#!/usr/bin/env python3
"""ops 9904 - why the asset picker runs off the side on a phone, with and without the sell chips.

Khalid, 2026-12-17 05:31 UTC: "And also we should add stratgies about when to sell not only when to buy".
  Asset picker, opportunity finder, portfolio builder and risk versus reward pages load jh-sell-rules.js with
  data-sell-auto: each listed row should carry a chip after its ticker. Counts chips, reads a few, screenshots each
  page at desktop width and one at a phone's width, and checks for script errors.
Screenshots go in the report (SHOT blocks). The sign-in held in the browser is made up (no account is touched).
Reads only. Measures only.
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
NAME = "ops_9904_sell_chip_phone_width"
BUCKET = "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
LOOK = """() => { const chips = [...document.querySelectorAll('.jh-sell-chip')];
  return { chips: chips.length, sample: chips.slice(0, 8).map(c => { const tr = c.closest('tr'); return (tr ? tr.innerText.replace(/\\s+/g, ' ').trim().slice(0, 70) : '') + ' => ' + c.textContent + ' | ' + (c.title || '').slice(0, 120); }),
    rows: document.querySelectorAll('tr[data-s]').length, trs: document.querySelectorAll('tr').length, script: !!window.JHSell,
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


WHO = """() => { const W = document.documentElement.clientWidth, out = [];
  const clipped = (e) => { for (let a = e.parentElement; a; a = a.parentElement) { const o = getComputedStyle(a).overflowX; if (o === 'auto' || o === 'hidden' || o === 'scroll') return true; } return false; };
  for (const e of document.querySelectorAll('body *')) { const r = e.getBoundingClientRect(); if (r.width && r.right > W + 1 && !clipped(e)) out.push(e.tagName.toLowerCase() + (e.id ? '#' + e.id : '') + (e.className && typeof e.className === 'string' ? '.' + e.className.split(' ').join('.') : '') + ' right ' + Math.round(r.right) + ' w ' + Math.round(r.width) + ' : ' + (e.innerText || '').replace(/\\s+/g, ' ').slice(0, 60)); }
  return out.slice(0, 25); }"""
WIDE = "() => document.documentElement.scrollWidth - document.documentElement.clientWidth"
BARE = """() => { document.querySelectorAll('.jh-sell-chip').forEach(c => c.remove()); return document.documentElement.scrollWidth - document.documentElement.clientWidth; }"""


def main():
    from ops_report import report
    shots = {}
    with report(NAME) as r:
        r.heading("ops 9904 - asset picker on a phone")
        A = load("ops_6846")
        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
        try:
            d = json.loads(fetch(BASE + "/data/opportunity-finder.json?t=%d" % (time.time() * 1000)))
            r.log("opportunity finder document: written %s, keys %s" % (d.get("generated_at") or d.get("generated"), list(d)[:12]))
        except Exception as e:  # noqa: BLE001
            r.log("opportunity finder document not served: %s" % str(e)[:160])
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            for label, block in (("with chips", False), ("chip script blocked", True)):
                ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2)
                ctx.add_init_script(held)
                if block:
                    ctx.route("**/jh-sell-rules.js*", lambda route: route.abort())
                page = ctx.new_page()
                page.goto("%s/asset-picker.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                for _ in range(40):
                    page.wait_for_timeout(500)
                    try:
                        if page.evaluate("() => document.querySelectorAll('tr[data-s]').length") > 50:
                            break
                    except Exception:  # noqa: BLE001
                        pass
                page.wait_for_timeout(4000)
                r.log("%s: page address %s" % (label, page.url))
                w = page.evaluate(WIDE)
                r.log("%s: off the side %s px, chips %s" % (label, w, page.evaluate("() => document.querySelectorAll('.jh-sell-chip').length")))
                for line in page.evaluate(WHO):
                    r.log("  " + line)
                if not block:
                    r.log("%s, chips taken out: off the side %s px" % (label, page.evaluate(BARE)))
                shots[label.replace(" ", "-")] = page.screenshot(type="jpeg", quality=50)
                ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")


if __name__ == "__main__":
    main()
