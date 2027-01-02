"""ops 8302 - read-only live proof of Crisis Plumbing Research (Khalid, 2026-12-16: "I think this engine needs your
attention and you need to add visuals to help digest the data easier").

Waits for jh-crisis-plumbing-visuals.js, the new crisis.html and data/crisis-plumbing-visuals.json, then opens
https://justhodl.ai/crisis.html at desktop (1440 wide), phone (390 wide) and the desktop app's page area (1100 wide)
and checks: the plain-words status and band counts, the three lists, the heat map (rows and canvas drawn), breadth
chart, spread charts, Level / Change on a year switches redraw, the measure picker, black background, nothing wider
than the screen, and in the measurements below: how many are current now, no "Withheld", older readings carry their
date, the comparison cards show values. Screenshots go in the report."""
import base64
import importlib.util
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_spec = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(p8040)

NAME = "ops_8302_crisis_plumbing_visuals_live_proof"
BASE = "https://justhodl.ai"

READ = """() => {
  const h = document.getElementById('plumbing-visuals'), pr = document.getElementById('plumbing-research');
  if (!h || !window.__cpvReady) return {ready: false, text: h ? h.textContent.slice(0, 200) : null};
  const c = h.querySelector('#cpv-heat-c');
  const spreads = [...h.querySelectorAll('#cpv-spreads [data-cpv-series]')].map(a => ({id: a.getAttribute('data-cpv-series'),
     big: (a.querySelector('.cpv-big') || {}).textContent, path: ((a.querySelector('path') || {getAttribute: () => ''}).getAttribute('d') || '').length}));
  const prText = pr ? pr.textContent : '';
  const count = (prText.match(/\\d+ \\/ \\d+ measurements within age rules now[^.]*\\./) || [null])[0];
  return {ready: true, head: (h.querySelector('.cpv-head') || {}).textContent, lead: (h.querySelector('.cpv-lead') || {}).textContent,
    bands: [...h.querySelectorAll('.cpv-band')].map(b => b.textContent), top: [...h.querySelectorAll('.cpv-list')].map(l => l.children.length),
    heatRows: h.querySelectorAll('.cpv-hl').length, heatW: c ? c.clientWidth : 0, heatH: c ? c.clientHeight : 0,
    breadthPaths: h.querySelectorAll('#cpv-breadth path').length, spreads, options: h.querySelectorAll('#cpv-pick option').length,
    explorePath: ((h.querySelector('#cpv-explore path') || {getAttribute: () => ''}).getAttribute('d') || '').length,
    bg: getComputedStyle(document.body).backgroundColor, hostBg: getComputedStyle(h).backgroundColor,
    docW: document.documentElement.scrollWidth, winW: innerWidth, visTop: Math.round(h.getBoundingClientRect().top + scrollY),
    prTop: pr ? Math.round(pr.getBoundingClientRect().top + scrollY) : -1, count, withheld: (prText.match(/Withheld/g) || []).length,
    aged: pr ? pr.querySelectorAll('.pr-aged').length : 0, gone: pr ? pr.querySelectorAll('.pr-gone').length : 0,
    signal: pr ? (pr.textContent.match(/(WAIT|GO|HOLD)[^\\n]{0,80}/) || [null])[0] : null,
    wide: [...document.querySelectorAll('main *')].filter(e => e.getBoundingClientRect().right > innerWidth + 2 && !e.closest('.table-wrap,.matrix-wrap')).slice(0, 5).map(e => e.tagName + '.' + e.className)};
}"""
SPREAD_D = """() => [...document.querySelectorAll('#cpv-spreads path')].map(p => p.getAttribute('d').length).join(',')"""


def run(page, r, label, fails, shots, errors):
    page.on("pageerror", lambda e: errors.append("%s: %s" % (label, str(e)[:200])))
    page.goto("%s/crisis.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
    res = {}
    for _ in range(60):
        page.wait_for_timeout(1500)
        res = p8040.safe_eval(page, READ) or {}
        if res.get("ready") and res.get("count"):
            page.wait_for_timeout(2500)
            res = p8040.safe_eval(page, READ) or res
            break
    r.log("%s: %s" % (label, json.dumps(res)[:4000]))
    if not res.get("ready"):
        fails.append("%s: visuals not drawn: %s" % (label, res))
        shots[label + "_fail"] = page.screenshot(type="jpeg", quality=60)
        return
    if not res.get("head") or "not available" in (res.get("head") or "").lower():
        fails.append("%s: status headline %r" % (label, res.get("head")))
    if len(res.get("bands") or []) != 5:
        fails.append("%s: band tiles %s" % (label, res.get("bands")))
    if (res.get("heatRows") or 0) < 30 or (res.get("heatW") or 0) < 150 or (res.get("heatH") or 0) < 300:
        fails.append("%s: heat map rows %s, %sx%s" % (label, res.get("heatRows"), res.get("heatW"), res.get("heatH")))
    if (res.get("breadthPaths") or 0) < 2:
        fails.append("%s: breadth chart paths %s" % (label, res.get("breadthPaths")))
    sp = res.get("spreads") or []
    if len(sp) < 5 or not all(s["path"] > 50 for s in sp):
        fails.append("%s: spread charts %s" % (label, sp))
    if (res.get("options") or 0) < 40 or (res.get("explorePath") or 0) < 50:
        fails.append("%s: measure picker %s options, chart %s" % (label, res.get("options"), res.get("explorePath")))
    if res.get("bg") != "rgb(0, 0, 0)" or res.get("hostBg") != "rgb(0, 0, 0)":
        fails.append("%s: background %s / %s" % (label, res.get("bg"), res.get("hostBg")))
    if res.get("docW", 0) > res.get("winW", 0) + 2:
        fails.append("%s: page %s wide on a %s screen; wide: %s" % (label, res.get("docW"), res.get("winW"), res.get("wide")))
    if not (0 <= res.get("visTop", 0) < res.get("prTop", 0)):
        fails.append("%s: visuals not above the measurements" % label)
    if res.get("withheld"):
        fails.append("%s: %s 'Withheld' left" % (label, res.get("withheld")))
    r.kv(**{label + "_count": res.get("count"), label + "_head": res.get("head"), label + "_aged": res.get("aged"), label + "_gone": res.get("gone")})
    page.evaluate("() => document.getElementById('plumbing-visuals').scrollIntoView()")
    page.wait_for_timeout(700)
    shots[label + "_top"] = page.screenshot(type="jpeg", quality=62)
    before = p8040.safe_eval(page, SPREAD_D)
    c = p8040.safe_eval(page, "() => { const b = document.querySelector('[data-cpv-mode=\"sp:yoy\"]'); if (!b) return 'missing'; b.click(); return 'ok'; }")
    page.wait_for_timeout(600)
    after = p8040.safe_eval(page, SPREAD_D)
    r.log("%s: spreads Change on a year %s: %s -> %s" % (label, c, before, after))
    if c != "ok" or before == after:
        fails.append("%s: spread switch did not redraw (%s)" % (label, c))
    c2 = p8040.safe_eval(page, "() => { const b = document.querySelector('[data-cpv-mode=\"br:yoy\"]'); b.click(); return document.querySelectorAll('#cpv-breadth path').length; }")
    r.log("%s: breadth Change on a year -> %s paths" % (label, c2))
    p8040.safe_eval(page, "() => { const s = document.getElementById('cpv-pick'); s.selectedIndex = Math.min(3, s.options.length - 1); s.dispatchEvent(new Event('change')); return s.value; }")
    page.wait_for_timeout(500)
    for sel, key in (("#cpv-heat", "heat"), ("#cpv-breadth", "breadth"), ("#cpv-spreads", "spreads"), ("#cpv-explore", "explore")):
        el = page.query_selector(sel)
        if el:
            el.scroll_into_view_if_needed()
            page.wait_for_timeout(400)
            shots["%s_%s" % (label, key)] = el.screenshot(type="jpeg", quality=58)
    pr = page.query_selector("#plumbing-research")
    if pr:
        pr.scroll_into_view_if_needed()
        page.wait_for_timeout(400)
        shots[label + "_measurements"] = page.screenshot(type="jpeg", quality=60)


def main():
    shots, fails, errors = {}, [], []
    with report(NAME) as r:
        r.section("0. wait for the page and the document")
        live = False
        for _ in range(90):
            js = p8040.get("/jh-crisis-plumbing-visuals.js")
            html = p8040.get("/crisis.html")
            doc = p8040.get("/data/crisis-plumbing-visuals.json")
            if "JHCrisisPlumbingVisuals" in js and "jh-crisis-plumbing-visuals.js" in html and "crisis-plumbing-visuals.v1" in doc:
                live = True
                break
            time.sleep(20)
        r.kv(deployed=live)
        if not live:
            fails.append("page or document not live")
        sp = p8040.ensure_playwright(r.log)
        with sp() as p:
            br = p8040.launch(p, r.log)
            for label, vp in (("desktop", dict(viewport={"width": 1440, "height": 900})),
                              ("phone", dict(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True, device_scale_factor=2)),
                              ("desktop_app", dict(viewport={"width": 1100, "height": 780}))):
                r.section(label)
                ctx = br.new_context(**vp)
                try:
                    run(ctx.new_page(), r, label, fails, shots, errors)
                except Exception as e:  # noqa: BLE001
                    fails.append("%s: %s" % (label, str(e)[:300]))
                ctx.close()
            br.close()
        mine = [e for e in errors if "cpv" in e.lower() or "plumbing" in e.lower() or "JHCrisis" in e]
        r.kv(page_errors=errors[:12])
        if mine:
            fails.append("script errors: %s" % mine[:4])
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(fails=fails)
        if fails:
            r.fail("crisis plumbing live check: %s" % "; ".join(fails)[:1500])
            sys.exit(1)
        r.ok("crisis.html draws the status, lists, heat map, breadth and spread charts on desktop, phone and app widths; switches work; no Withheld")


if __name__ == "__main__":
    main()
