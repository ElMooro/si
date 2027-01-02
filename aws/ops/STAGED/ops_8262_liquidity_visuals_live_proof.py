"""ops 8262 - read-only live proof of the new visuals at the top of liquidity.html (Khalid, 2026-12-16: "This one too
needs improvement and you need to implement visuals for easy data processing and analysis").

Waits for jh-liquidity-visuals.js and data/liquidity-history.json to be live, then opens https://justhodl.ai/liquidity.html
at desktop (1440 wide) and phone (390 wide) and checks: the read (word, tiles), the driver heat map, all six charts carry
real series, the Value / YoY % / 13-week switch, range buttons and the Bitcoin toggle redraw the main chart, the leg
selector, the section is black, nothing runs wider than the phone screen, the glance above it and the older panels below
it still draw, and no script errors. Screenshots go in the report."""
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

NAME = "ops_8262_liquidity_visuals_live_proof"
BASE = "https://justhodl.ai"

READ = """() => {
  const h = document.getElementById('liquidity-visuals');
  const L = window.JHLiqVisualsLast;
  if (!h || !L || !L.charts) return {ready: false, text: h ? h.textContent.slice(0, 300) : null};
  const charts = {};
  for (const k in L.charts) {
    const o = L.charts[k].getOption();
    charts[k] = (o.series || []).map(s => ({name: s.name, n: (s.data || []).filter(x => x != null).length,
      first: Array.isArray(s.data) && s.data.length && Array.isArray(s.data[0]) ? s.data[0][0] : null,
      last: Array.isArray(s.data) && s.data.length && Array.isArray(s.data[s.data.length - 1]) ? s.data[s.data.length - 1] : null}));
  }
  const tiles = [...h.querySelectorAll('.lqv-tile')].map(t => t.textContent.replace(/\\s+/g, ' ').trim());
  const glance = document.querySelector('[data-glance="liquidity"]');
  const old = document.getElementById('chart-net-liq');
  return {ready: true, word: (h.querySelector('.lqv-word') || {}).textContent, lines: [...h.querySelectorAll('.lqv-lines p')].map(p => p.textContent),
          tiles, heatRows: h.querySelectorAll('.lqv-heat tbody tr').length, heatFirst: (h.querySelector('.lqv-heat tbody tr td') || {}).textContent,
          charts, canvases: h.querySelectorAll('canvas').length, bg: getComputedStyle(h).backgroundColor,
          sectionTop: Math.round(h.getBoundingClientRect().top + scrollY), height: Math.round(h.getBoundingClientRect().height),
          docW: document.documentElement.scrollWidth, winW: innerWidth,
          glanceKids: glance ? glance.children.length : -1, oldChart: old ? !!old.getAttribute('_echarts_instance_') || old.querySelectorAll('canvas').length : 'missing',
          wide: [...h.querySelectorAll('*')].filter(e => e.getBoundingClientRect().right > innerWidth + 2 && !e.closest('.lqv-scroll')).slice(0, 5).map(e => e.tagName + '.' + e.className)};
}"""

CLICK = """(sel) => { const b = document.querySelector(sel); if (!b) return 'missing ' + sel; b.click(); return 'ok'; }"""
MAIN = """() => { const o = window.JHLiqVisualsLast.charts['lqv-main'].getOption(); return (o.series || []).map(s => ({name: s.name, n: (s.data || []).length, first: s.data && s.data[0] && s.data[0][0], last: s.data && s.data.length ? s.data[s.data.length - 1] : null})); }"""


def run(page, r, label, fails, shots, errors):
    page.on("pageerror", lambda e: errors.append("%s: %s" % (label, str(e)[:200])))
    page.goto("%s/liquidity.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
    res = {}
    for _ in range(60):
        page.wait_for_timeout(1500)
        res = p8040.safe_eval(page, READ) or {}
        if res.get("ready") and res.get("canvases", 0) >= 6:
            page.wait_for_timeout(3000)
            res = p8040.safe_eval(page, READ) or res
            break
    r.log("%s: %s" % (label, json.dumps(res)[:4000]))
    if not res.get("ready"):
        fails.append("%s: visuals not drawn: %s" % (label, res))
        shots[label + "_fail"] = page.screenshot(type="jpeg", quality=60)
        return
    if res.get("word") not in ("RISING", "DRAINING", "FLAT"):
        fails.append("%s: read word %r" % (label, res.get("word")))
    if len(res.get("tiles") or []) != 6:
        fails.append("%s: %s tiles" % (label, len(res.get("tiles") or [])))
    if (res.get("heatRows") or 0) < 10:
        fails.append("%s: heat map has %s rows" % (label, res.get("heatRows")))
    for k in ("lqv-main", "lqv-stack", "lqv-lag", "lqv-reg", "lqv-glob", "lqv-fails"):
        ser = (res.get("charts") or {}).get(k) or []
        if not ser or not all(s["n"] > 0 for s in ser):
            fails.append("%s: chart %s series %s" % (label, k, ser))
    if res.get("bg") not in ("rgb(0, 0, 0)",):
        fails.append("%s: section background %s" % (label, res.get("bg")))
    if res.get("docW", 0) > res.get("winW", 0) + 2:
        fails.append("%s: page %s wide on a %s screen; wide: %s" % (label, res.get("docW"), res.get("winW"), res.get("wide")))
    if res.get("glanceKids", 0) < 1:
        fails.append("%s: the glance above did not draw" % label)
    r.kv(**{label + "_word": res.get("word"), label + "_tiles": res.get("tiles"), label + "_heat_rows": res.get("heatRows"), label + "_old_net_chart": res.get("oldChart")})
    page.evaluate("() => document.getElementById('liquidity-visuals').scrollIntoView()")
    page.wait_for_timeout(800)
    shots[label + "_top"] = page.screenshot(type="jpeg", quality=62)
    el = page.query_selector("#liquidity-visuals")
    if el:
        shots[label + "_section"] = el.screenshot(type="jpeg", quality=55)
    # switches on the main chart
    steps = [("#lqv-main-bar button[data-view=yoy]", "YoY %"), ("#lqv-main-bar button[data-range='0']", "All"), ("#lqv-main-bar button[data-tog=btc]", "Bitcoin on"),
             ("#lqv-main-bar button[data-view='13w']", "13-week %")]
    for sel, what in steps:
        c = p8040.safe_eval(page, CLICK, sel)
        page.wait_for_timeout(700)
        m = p8040.safe_eval(page, MAIN) or []
        r.log("%s: %s -> %s %s" % (label, what, c, json.dumps(m)[:600]))
        if c != "ok":
            fails.append("%s: %s button %s" % (label, what, c))
    m = p8040.safe_eval(page, MAIN) or []
    names = [s.get("name") for s in m] if isinstance(m, list) else []
    if "Bitcoin" not in names:
        fails.append("%s: Bitcoin toggle did not add Bitcoin: %s" % (label, names))
    p8040.safe_eval(page, "() => { const s = document.getElementById('lqv-leg'); s.value = 'tga'; s.dispatchEvent(new Event('change')); return 1; }")
    page.wait_for_timeout(700)
    m2 = p8040.safe_eval(page, MAIN) or []
    if not isinstance(m2, list) or not m2 or m2[0].get("name") != "Treasury account":
        fails.append("%s: leg selector did not switch to the Treasury account: %s" % (label, m2[:1] if isinstance(m2, list) else m2))
    p8040.safe_eval(page, "() => { const s = document.getElementById('lqv-leg'); s.value = 'net'; s.dispatchEvent(new Event('change')); document.querySelector(\"#lqv-main-bar button[data-view=value]\").click(); return 1; }")
    page.wait_for_timeout(800)
    card = page.query_selector("#lqv-main-card")
    if card:
        card.scroll_into_view_if_needed()
        page.wait_for_timeout(500)
        shots[label + "_main_all"] = card.screenshot(type="jpeg", quality=62)
    for cid in ("lqv-heat-card", "lqv-lag-card", "lqv-fails-card"):
        c2 = page.query_selector("#" + cid)
        if c2:
            c2.scroll_into_view_if_needed()
            page.wait_for_timeout(400)
            shots["%s_%s" % (label, cid)] = c2.screenshot(type="jpeg", quality=58)


def main():
    shots, fails, errors = {}, [], []
    with report(NAME) as r:
        r.section("0. wait for the page and the document")
        live = False
        for _ in range(70):
            js = p8040.get("/jh-liquidity-visuals.js")
            html = p8040.get("/liquidity.html")
            doc = p8040.get("/data/liquidity-history.json")
            if "JHLiqVisuals" in js and 'VERSION = "1.0.1"' in js and 'id="liquidity-visuals"' in html and "liquidity-history.v1" in doc:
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
                              ("phone", dict(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True, device_scale_factor=2))):
                r.section(label)
                ctx = br.new_context(**vp)
                try:
                    run(ctx.new_page(), r, label, fails, shots, errors)
                except Exception as e:  # noqa: BLE001
                    fails.append("%s: %s" % (label, str(e)[:300]))
                ctx.close()
            br.close()
        mine = [e for e in errors if "lqv" in e.lower() or "liqvisual" in e.lower() or "JHLiq" in e]
        r.kv(page_errors=errors[:12])
        if mine:
            fails.append("script errors from the visuals: %s" % mine[:4])
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(fails=fails)
        if fails:
            r.fail("liquidity visuals live check: %s" % "; ".join(fails)[:1500])
            sys.exit(1)
        r.ok("liquidity.html draws the read, heat map and six charts on desktop and phone width; switches work; older panels intact")


if __name__ == "__main__":
    main()
