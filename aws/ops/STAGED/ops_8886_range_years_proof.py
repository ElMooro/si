"""ops 8886 - live proof: the main chart's range row reads ... 5Y 10Y 20Y 30Y All, with no tools, clock or time line.

Waits for the engine with 10Y/20Y/30Y and jh-chart-quickbar 1.2.0, then on chart.html (desktop 1440, phone 390) checks the
row order, that #jhqb is gone and the status line is hidden, that each new button shows that many years (SPY), and that a
short record (COIN) falls back to all bars. Read-only.
"""

import base64
import importlib.util
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
BASE = "https://justhodl.ai"
NAME = "ops_8886_range_years_proof"
safe_eval = p8040.safe_eval


ROW = """() => { const r = document.getElementById('rngbar'); if (!r) return null; const f = document.querySelector('.foot');
  const t = x => typeof x === 'number' ? x : Date.UTC(x.year, x.month - 1, x.day) / 1000;
  const b = window.lastBars || []; let span = null, first = null;
  try { const l = window.jhDeskChart.timeScale().getVisibleLogicalRange(); const i = Math.max(0, Math.ceil(l.from)); first = i;
    span = Math.round((t(b[b.length - 1].time) - t(b[i].time)) / 3155760) / 10; } catch (e) {}
  const on = r.querySelector('.on');
  return {row: [].map.call(r.querySelectorAll('[data-view]'), x => x.textContent).join(' '), qb: !!document.getElementById('jhqb'),
    foot: f ? getComputedStyle(f).display : 'none', allTitle: (r.querySelector('[data-view=all]') || {}).title || '',
    on: on ? on.textContent : '', span: span, first: first, bars: b.length,
    since: b.length ? new Date(t(b[0].time) * 1000).toISOString().slice(0, 10) : null,
    overflow: r.parentNode ? r.parentNode.scrollWidth - r.parentNode.clientWidth : null}; }"""


def wait(page, url):
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    for _ in range(90):
        if safe_eval(page, "() => !!((window.lastBars||[]).length > 50 && document.querySelector('#rngbar [data-view]'))") is True:
            page.wait_for_timeout(4000)
            return True
        page.wait_for_timeout(1000)
    return False


with report(NAME) as r:
    shots, fails = {}, []
    r.section("0. the site serves the new range row")
    live = False
    for i in range(50):
        if 'function fitBarFloor(cnt)' in p8040.get("/jh-chart-engine.js") and 'VERSION: "1.2.0"' in p8040.get("/jh-chart-quickbar.js"):
            live = True
            break
        time.sleep(30)
    r.kv(live=live)
    if not live:
        r.fail("justhodl.ai does not serve the new engine and quickbar 1.2.0 yet")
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
            for sym, years in (("SPY", (10, 20, 30)), ("COIN", (10,))):
                ok = False
                for _ in range(4):
                    ok = wait(page, "%s/chart.html?s=%s&nocache=%d" % (BASE, sym, time.time() * 1000))
                    if ok and '10Y' in (safe_eval(page, ROW) or {}).get("row", ""):
                        break
                    page.wait_for_timeout(20000)
                g = safe_eval(page, ROW) or {}
                r.log("%s %s row: %s" % (name, sym, json.dumps(g)))
                if not g.get("row", "").endswith("5Y 10Y 20Y 30Y All"):
                    fails.append("%s %s: row reads %r" % (name, sym, g.get("row")))
                if g.get("qb"):
                    fails.append("%s: tools strip still in the row" % name)
                if g.get("foot") != "none":
                    fails.append("%s: status line still shows (%s)" % (name, g.get("foot")))
                if "bars" not in g.get("allTitle", ""):
                    fails.append("%s: All button has no bar count (%r)" % (name, g.get("allTitle")))
                # the bottom row hides until hover (desktop) or until the pencil tab is tapped (phone), as Khalid set on Dec 17
                if phone:
                    if not safe_eval(page, "() => document.documentElement.classList.contains('jhrk-tools')"):
                        try:
                            page.tap("#jhrk-tab", timeout=8000)
                        except Exception as e:  # noqa: BLE001
                            r.log("pencil tab: %s" % str(e).split("\n")[0][:100])
                else:
                    page.mouse.move(vw / 2, vh - 2)
                page.wait_for_timeout(800)
                for y in years:
                    sel = "#rngbar [data-view='%dy']" % y
                    try:
                        page.evaluate("s => document.querySelector(s).scrollIntoView({inline:'center', block:'nearest'})", sel)
                        if not phone:
                            page.mouse.move(vw / 2, vh - 2)
                            page.wait_for_timeout(500)
                        (page.tap if phone else page.click)(sel, timeout=8000)
                        how = "pressed"
                    except Exception as e:  # noqa: BLE001
                        r.log("%s %dY real press failed (%s), pressing by script" % (name, y, str(e).split("\n")[0][:80]))
                        safe_eval(page, "() => { const b = document.querySelector(\"%s\"); if (b) b.click(); return !!b; }" % sel)
                        how = "script"
                    page.wait_for_timeout(2500)
                    if not phone:
                        page.mouse.move(vw / 2, vh - 2)
                        page.wait_for_timeout(600)
                    v = safe_eval(page, ROW) or {}
                    r.log("%s %s %dY (%s): on=%s span=%s years, first bar %s of %s (record since %s)" % (name, sym, y, how, v.get("on"), v.get("span"), v.get("first"), v.get("bars"), v.get("since")))
                    good = v.get("on") == "%dY" % y and v.get("span") is not None and (abs(v["span"] - y) < 0.6 or (v.get("first") == 0 and v["span"] < y))
                    if not good:
                        fails.append("%s %s %dY: %s" % (name, sym, y, v))
                    if sym == "SPY" and (y == 20 or (phone and y == 10)) or sym == "COIN":
                        shots["%s-%s-%dy" % (name, sym.lower(), y)] = page.screenshot(type="jpeg", quality=60)
            r.kv(page_errors=errs[:6])
            ctx.close()
        br.close()

    for name, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (name, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.kv(fails=fails)
    if fails:
        r.fail("range row: %s" % "; ".join(fails))
        sys.exit(1)
    r.ok("range row reads 5Y 10Y 20Y 30Y All on desktop and phone; no tools, clock or time line; each shows its years or all of a shorter record")
