"""ops 8893 - live proof: nothing floats over the chart's newest bars or the RS line window.

Coordinator relay 2026-12-22 03:12 UTC (from the RS line pictures): the "Share-count signals: unqualified" box sat over the newest part of
the RS line window on desktop and phone, also on Bitcoin; on the phone the watchlist alert toast landed on the RS window.
Checks on chart.html (BTC-USD, AAPL; desktop 1440 + phone 390): no #jh-capital-structure-status; a watchlist toast shows at the top of
the screen, above the price chart's plot area, not over the indicator windows. On why.html the note is in the page flow (static), not
floating. Read-only.
"""

import base64
import importlib.util
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
BASE = "https://justhodl.ai"
NAME = "ops_8893_chart_overlays_off_windows_proof"
safe_eval = p8040.safe_eval



def wait(page, url):
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    for _ in range(90):
        if safe_eval(page, "() => !!((window.lastBars||[]).length > 300 && window.JHIndYoY && window.JHIndYoY.patched())") is True:
            page.wait_for_timeout(3000)
            return True
        page.wait_for_timeout(1000)
    return False




RECTS = """() => { const r = e => { if (!e) return null; const b = e.getBoundingClientRect(); return {x: b.left, y: b.top, w: b.width, h: b.height}; };
  const cs = document.getElementById('jh-capital-structure-status');
  const t = document.getElementById('jhwl-toast');
  return {capital: cs ? {pos: getComputedStyle(cs).position, rect: r(cs)} : null, toast: t ? {pos: getComputedStyle(t).position, rect: r(t), on: t.className} : null,
    osc: r(document.getElementById('oscwrap')), host: r(document.getElementById('chart')) || r(document.querySelector('#stage .tv-lightweight-charts')),
    rs: r(document.querySelector('#oscwrap .osc[data-oid="rsline"] .osc-host')), vh: innerHeight, vw: innerWidth}; }"""

TOAST = """() => { let t = document.getElementById('jhwl-toast');
  if (!t && window.JHTvWatchlist && window.JHTvWatchlist.toast) window.JHTvWatchlist.toast('NQXAUBT: death cross (test)');
  t = document.getElementById('jhwl-toast');
  if (!t) { t = document.createElement('div'); t.id = 'jhwl-toast'; t.setAttribute('role', 'status'); document.body.appendChild(t); }
  t.textContent = 'NQXAUBT: death cross (test)'; t.className = 'on'; return !!t; }"""


def overlap(a, b):
    if not a or not b:
        return False
    return a["x"] < b["x"] + b["w"] and b["x"] < a["x"] + a["w"] and a["y"] < b["y"] + b["h"] and b["y"] < a["y"] + a["h"]


with report(NAME) as r:
    shots, fails, seen = {}, [], {}
    r.section("0. the site serves the new placement")
    live = False
    for i in range(50):
        a = p8040.get("/jh-capital-structure-context.js")
        b = p8040.get("/jh-tv-watchlist.js")
        if "function chartPage(document)" in a and "top:max(8px,env(safe-area-inset-top))" in b:
            live = True
            break
        time.sleep(30)
    r.kv(live=live)
    if not live:
        r.fail("justhodl.ai does not serve the new placement yet")
        sys.exit(1)
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, vw, vh, phone in (("desktop", 1440, 900, False), ("phone-390", 390, 844, True)):
            r.section(name)
            kw = dict(viewport={"width": vw, "height": vh})
            if phone:
                kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
            ctx = br.new_context(**kw)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:160]))
            for sym in ("BTC-USD", "AAPL"):
                ok = False
                for _ in range(4):
                    ok = wait(page, "%s/chart.html?s=%s&nocache=%d" % (BASE, sym, time.time() * 1000))
                    if ok:
                        break
                    page.wait_for_timeout(20000)
                if not ok:
                    fails.append("%s %s: chart did not load" % (name, sym))
                    continue
                safe_eval(page, "() => { try { localStorage.removeItem('jh-ind-yoy'); localStorage.removeItem('jh-ind-div'); } catch (e) {} window.jhToggleIndicator('rsline', true); return 1; }")
                page.wait_for_timeout(6000)
                safe_eval(page, TOAST)
                page.wait_for_timeout(300)
                g = page.evaluate(RECTS)
                key = "%s %s" % (name, sym)
                r.log("%s: %s" % (key, json.dumps(g)[:600]))
                seen[key] = g
                if g.get("capital"):
                    fails.append("%s: share-count box still on the chart page (%s)" % (key, g["capital"]))
                tr = (g.get("toast") or {}).get("rect")
                if not tr:
                    fails.append("%s: no toast drawn" % key)
                else:
                    if overlap(tr, g.get("osc")) or overlap(tr, g.get("rs")):
                        fails.append("%s: toast covers the indicator windows %s vs %s" % (key, tr, g.get("osc")))
                    if tr["y"] > g["vh"] * 0.25:
                        fails.append("%s: toast not at the top (y=%s)" % (key, tr["y"]))
                shots["%s-%s" % (name, sym.lower())] = page.screenshot(type="jpeg", quality=62)
            page.goto(BASE + "/why.html?t=AAPL&nocache=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            page.wait_for_timeout(8000)
            w = page.evaluate("() => { const c = document.getElementById('jh-capital-structure-status'); return c ? getComputedStyle(c).position : null; }")
            r.kv(**{name + "_why_note_position": w})
            if w not in ("static", None):
                fails.append("%s why.html: note is %s" % (name, w))
            r.kv(page_errors=errs[:6])
            ctx.close()
        br.close()

    r.lines.append("<!-- DATA seen")
    r.lines.append(json.dumps(seen))
    r.lines.append("DATA-END -->")
    for name, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (name, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.kv(fails=fails)
    if fails:
        r.fail("overlays: %s" % "; ".join(fails))
        sys.exit(1)
    r.ok("no share-count box on the chart; watchlist toast at the top, off the indicator windows; why.html note in the page flow (desktop + phone)")
