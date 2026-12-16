#!/usr/bin/env python3
"""ops 8785 - read only: what makes earnings.html wider than a phone screen (543 px in ops 8784) - the new beats
section (jh-earnings-beats.js) or the desk's own tables.  Lists the outermost elements that stick out past the screen,
then measures again with the beats section taken out."""
from pathlib import Path
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_8785_earnings_phone_width_probe"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"

PROBE = """() => { const W = document.documentElement.clientWidth, out = [];
  const path = e => { const p = []; for (let x = e; x && x !== document.body && p.length < 6; x = x.parentElement) p.unshift(x.tagName.toLowerCase() + (x.id ? '#' + x.id : '') + (x.className && typeof x.className === 'string' ? '.' + x.className.trim().split(/\\s+/).slice(0, 2).join('.') : '')); return p.join(' > '); };
  const clipped = e => { for (let x = e.parentElement; x && x !== document.documentElement; x = x.parentElement) { const s = getComputedStyle(x); if (s.overflowX !== 'visible' && x !== document.body) return true; } return false; };
  for (const e of document.body.querySelectorAll('*')) { const b = e.getBoundingClientRect(); if (b.right > W + 1 && b.width > 0 && !clipped(e)) { const p = e.parentElement; const pb = p ? p.getBoundingClientRect() : null; if (!pb || pb.right <= W + 1 || p === document.body) out.push({ path: path(e), right: Math.round(b.right), width: Math.round(b.width), pos: getComputedStyle(e).position }); } }
  return { W, scroll: document.documentElement.scrollWidth, offenders: out.slice(0, 15) }; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def main():
    from ops_report import report
    with report(NAME) as r:
        A = load("ops_6846")
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            for pg in ("earnings.html", "earnings-season.html"):
                ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2)
                page = ctx.new_page()
                page.goto("%s/%s?nocache=%d" % (BASE, pg, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                for _ in range(60):
                    if page.evaluate("() => !!window.jhEarningsBeats"):
                        break
                    page.wait_for_timeout(500)
                page.wait_for_timeout(4000)
                r.log("%s with the beats section: %s" % (pg, json.dumps(page.evaluate(PROBE))[:3500]))
                page.evaluate("() => { const e = document.getElementById('ebt'); if (e) e.remove(); }")
                page.wait_for_timeout(500)
                r.log("%s without it: %s" % (pg, json.dumps(page.evaluate(PROBE))[:3500]))
                ctx.close()
            browser.close()
        r.ok("probe done")


if __name__ == "__main__":
    main()
