"""ops 10621 - live proof of jh-chart-yoyturn.js 1.0.0 and the Turns icon line (jh-fred-ui 1.4.1: Accel, Copp, 3M-Y, YoY Z, Fcst
right under the year-ago icons; Khalid 2026-12-18 22:51 "Add all 4 and put icons for them right below yoy icons for easy access"), the chart pane "YoY turn forecast" (Khalid, 2026-12-18: "I like the
change over year % change bcs it shows me trend Reversal. Is there any similar mathematical that you can add to my system
that would enhance it and help it predict future moves?").

chart.html in a real browser (desktop 1440 and phone 390): the Indicators menu lists "YoY turn forecast" inside CORE SIX, a
real press turns the pane on, it draws the phase-coloured YoY with the 3- and 6-month forecast, a readout and the tested
record on hover. S&P 500 first, then NVDA, CPI (FRED:CPIAUCSL, economy record), bitcoin, and SPY hourly (plain note: needs
a year of bars). The page's own calc on its bars is logged beside the readout. Screenshots in SHOT blocks. Changes nothing
on the site but the proof browser's own saved layout.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
safe_eval = p8040.safe_eval

NAME = "ops_10621_yoy_turn_live"
BASE = "https://justhodl.ai"
T0 = time.time()

PANE = """() => { const p = document.querySelector(".osc[data-oid='xyoy']"); if (!p) return null;
  const h = p.querySelector('.osc-host'), v = p.querySelector('.osc-v');
  return {read: v ? v.textContent : '', tip: v ? (v.title || '') : '', h: h ? Math.round(h.getBoundingClientRect().height) : 0,
          vh: v ? Math.round(v.getBoundingClientRect().height) : 0, canvas: p.querySelectorAll('canvas').length,
          calc: (window.JHYoYTurn && window.lastBars) ? (function(){ const c = window.JHYoYTurn.calc(window.lastBars); return c.live; })() : null}; }"""
TURNS = """() => { const t = document.querySelector('#legend .jhfu-t'), q = document.querySelector('#legend .jhfu-q:not(.jhfu-p):not(.jhfu-t)');
  if (!t) return null; const b = [].slice.call(t.querySelectorAll('[data-q]'));
  const tr = t.getBoundingClientRect(), qr = q ? q.getBoundingClientRect() : null;
  return {icons: b.map(x => x.textContent), below: !!qr && tr.top >= qr.bottom - 2 && tr.top - qr.bottom < 40,
          titles: b.every(x => /Tested since 1996/.test(x.title || '')), top: Math.round(tr.top), qbottom: qr ? Math.round(qr.bottom) : null}; }"""
MENU = """() => { const m = document.getElementById('menu'); if (!m) return null;
  const kids = [].slice.call(m.children); const lab = kids.findIndex(x => (x.textContent || '').trim() === 'CORE SIX');
  const row = m.querySelector("[data-tog='xyoy']"), all = m.querySelector('[data-six-all]');
  const ri = row ? kids.indexOf(row.closest('#menu > *') || row) : -1, ai = all ? kids.indexOf(all) : -1;
  return {lab: [].map.call(m.querySelectorAll('.lab'), x => x.textContent), row: row ? row.textContent.trim() : null,
          inSix: lab >= 0 && ri > lab && (ai < 0 || ri < ai)}; }"""


def wait(page, url):
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    for _ in range(90):
        if safe_eval(page, "() => !!((window.lastBars||[]).length > 100 && window.JHYoYTurn && window.jhToggleIndicator)") is True:
            page.wait_for_timeout(2500)
            return True
        page.wait_for_timeout(1000)
    return False


with report(NAME) as r:
    fails, shots = [], {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    r.section("1. chart.html in a real browser")
    live = False
    for _ in range(60):
        try:
            if 'VERSION="1.0.0"' in p8040.get("/jh-chart-yoyturn.js") and 'else if(o.k==="yoyf"){' in p8040.get("/jh-chart-engine.js") \
                    and "jh-chart-yoyturn.js" in p8040.get("/chart.html") and '__jhFredUi = "1.4.1"' in p8040.get("/jh-fred-ui.js") \
                    and '"yzs"' in p8040.get("/jh-fred-units.js"):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(30)
    if not check(live, "justhodl.ai serves jh-chart-yoyturn.js and the engine with the xyoy pane"):
        sys.exit(1)
    readings = {}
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
            views = [("^GSPC", "")] if phone else [("^GSPC", ""), ("NVDA", ""), ("FRED:CPIAUCSL", ""), ("BTC-USD", ""), ("SPY", "&tf=1h")]
            for k, (sym, tf) in enumerate(views):
                ok = False
                for _ in range(3):
                    ok = wait(page, "%s/chart.html?s=%s%s&nocache=%d" % (BASE, sym.replace("^", "%5E"), tf, time.time() * 1000))
                    if ok:
                        break
                    page.wait_for_timeout(15000)
                if not ok:
                    fails.append("%s %s%s: chart did not load bars" % (name, sym, tf))
                    continue
                if k == 0:
                    safe_eval(page, "() => window.jhToggleIndicator('xyoy', false)")
                    page.wait_for_timeout(800)
                    how = "script"
                    try:
                        if not phone:
                            page.mouse.move(720, 60)
                            page.wait_for_timeout(300)
                            page.mouse.move(720, 2)
                            page.wait_for_timeout(900)
                        (page.tap if phone else page.click)("#btn-ind", timeout=8000)
                        page.wait_for_timeout(900)
                        menu = safe_eval(page, MENU) or {}
                        r.log("%s menu: %s" % (name, json.dumps(menu)))
                        check(bool(menu.get("row")) and menu.get("inSix"), "%s: YoY turn forecast sits in the CORE SIX block (%s)" % (name, menu.get("row")))
                        page.evaluate("() => document.querySelector(\"#menu [data-tog='xyoy']\").scrollIntoView({block:'center'})")
                        shots["%s-menu" % name] = page.screenshot(type="jpeg", quality=60)
                        (page.tap if phone else page.click)("#menu [data-tog='xyoy']", timeout=8000)
                        how = "pressed"
                    except Exception as e:  # noqa: BLE001
                        r.log("%s real press failed (%s); turning on by script" % (name, str(e).replace("\n", " | ")[:500]))
                        fails.append("%s: real press on the menu row failed" % name)
                    r.kv(**{"%s_turn_on" % name: how})
                    page.wait_for_timeout(1500)
                    safe_eval(page, "() => { const m = document.getElementById('menu'); if (m && m.classList.contains('on')) { const b = document.getElementById('btn-ind'); if (b) b.click(); } return 1; }")
                if sym.startswith("FRED:"):
                    # observation charts show no indicator panes: Fcst writes the forecast beside the Turns icons; 3M-Y draws the line
                    page.wait_for_timeout(2500)
                    try:
                        page.click("#legend .jhfu-t [data-q='x:yoyf']", timeout=8000)
                        page.wait_for_timeout(2500)
                        fc = safe_eval(page, "() => ({fc: window.jhFredUnits && window.jhFredUnits.fcst ? window.jhFredUnits.fcst() : null, mode: (window.jhGetView ? window.jhGetView() : {}).mode, tip: (document.querySelector('#legend .jhfu-fc') || {}).title || ''})") or {}
                        r.log("%s %s Fcst: %s" % (name, sym, json.dumps(fc)[:900]))
                        ok = (fc.get("fc") or {}).get("obs") and (fc.get("fc") or {}).get("text", "").startswith("3M ahead") and fc.get("mode") == "fu_pc1" and "36 monthly US economic series" in fc.get("tip", "")
                        if check(ok, "%s %s: Fcst shows %s on the YoY line, economy record on hover" % (name, sym, (fc.get("fc") or {}).get("text"))):
                            readings.setdefault(sym, {"read": (fc.get("fc") or {}).get("text"), "tip": fc.get("tip")})
                        page.click("#legend .jhfu-t [data-q='unit:c3y']", timeout=8000)
                        page.wait_for_timeout(2500)
                        st = safe_eval(page, "() => { const L = window.jhFredUnits.last(); return {mode: (window.jhGetView ? window.jhGetView() : {}).mode, n: L && L.points ? L.points.length : 0, last: L && L.points && L.points.length ? L.points[L.points.length - 1].value : null}; }") or {}
                        check(st.get("mode") == "fu_c3y" and (st.get("n") or 0) > 300, "%s %s: 3M-Y draws (%s points, last %s)" % (name, sym, st.get("n"), st.get("last")))
                        shots["%s-cpi-c3y" % name] = page.screenshot(type="jpeg", quality=60)
                        safe_eval(page, "() => { const b = document.querySelector(\"#legend [data-q='x:reset']\"); if (b) b.click(); return 1; }")
                    except Exception as e:  # noqa: BLE001
                        fails.append("%s %s: %s" % (name, sym, str(e)[:200]))
                    continue
                if k == 0:
                    # Turns line: right under the year-ago icons; a real press on each of the four views, then R
                    page.wait_for_timeout(1500)
                    tl = safe_eval(page, TURNS) or {}
                    r.log("%s Turns line: %s" % (name, json.dumps(tl)[:900]))
                    check(tl.get("icons") == ["Accel", "Copp", "3M\u2212Y", "YoY Z", "Fcst"] and tl.get("below") is True and tl.get("titles") is True,
                          "%s: Turns icons sit right under the year-ago icons with their tested record (%s)" % (name, tl.get("icons")))
                    for q, lab in (("unit:yac", "YoY accel"), ("unit:cop", "Coppock"), ("unit:c3y", "3M"), ("unit:yzs", "YoY Z")):
                        try:
                            (page.tap if phone else page.click)("#legend .jhfu-t [data-q='%s']" % q, timeout=8000)
                        except Exception as e:  # noqa: BLE001
                            fails.append("%s: press on %s failed (%s)" % (name, q, str(e)[:160]))
                            continue
                        page.wait_for_timeout(2500)
                        st = safe_eval(page, "() => { const v = window.jhGetView ? window.jhGetView() : {}; const u = window.jhFredUnits ? window.jhFredUnits.get() : {}; const b = document.querySelector(\"#legend .jhfu-t [data-q='%s']\"); const L = window.jhFredUnits && window.jhFredUnits.last ? window.jhFredUnits.last() : null; return {mode: v.mode, unit: u.unit, on: !!(b && b.classList.contains('on')), n: L && L.points ? L.points.length : 0, last: L && L.points && L.points.length ? L.points[L.points.length - 1].value : null}; }" % q) or {}
                        r.log("%s ^GSPC %s: %s" % (name, q, json.dumps(st)))
                        check(st.get("mode") == "fu_" + q.split(":")[1] and st.get("on") and (st.get("n") or 0) > 1000, "%s: %s draws the main chart (%s points, last %s)" % (name, lab, st.get("n"), st.get("last")))
                        if not phone and q in ("unit:yac", "unit:c3y"):
                            shots["%s-gspc-%s" % (name, q.split(":")[1])] = page.screenshot(type="jpeg", quality=60)
                    safe_eval(page, "() => { const b = document.querySelector(\"#legend [data-q='x:reset']\"); if (b) b.click(); return 1; }")
                    page.wait_for_timeout(2000)
                    safe_eval(page, "() => window.jhToggleIndicator('xyoy', false)")
                    page.wait_for_timeout(1200)
                    try:
                        (page.tap if phone else page.click)("#legend .jhfu-t [data-q='x:yoyf']", timeout=8000)
                        how = "pressed Fcst"
                    except Exception as e:  # noqa: BLE001
                        r.log("%s Fcst press failed (%s)" % (name, str(e)[:200]))
                    page.wait_for_timeout(1500)
                if not safe_eval(page, "() => window.jhIndicatorOn('xyoy')"):
                    safe_eval(page, "() => window.jhToggleIndicator('xyoy', true)")
                    if k == 0:
                        fails.append("%s: the press left the pane off" % name)
                p = None
                for _ in range(40):
                    p = safe_eval(page, PANE)
                    if p and p.get("read") and "loading" not in p["read"]:
                        break
                    page.wait_for_timeout(1000)
                r.log("%s %s%s pane: %s" % (name, sym, tf, json.dumps(p)[:1500]))
                readings.setdefault(sym + tf, p)
                rd = (p or {}).get("read") or ""
                if tf:
                    bad = not ("needs more than a year of bars" in rd or (rd.startswith("YoY ") and "phase" in rd))
                else:
                    bad = (not p) or (not rd.startswith("YoY ")) or any(w in rd + (p.get("tip") or "") for w in ("could not", "NaN", "undefined"))
                    if p and phone and p.get("vh", 0) > 30:
                        bad = True
                    if p and not phone and "Rule set on 1996-2010: called the YoY" not in p.get("tip", ""):
                        bad = True
                    if p and sym.startswith("FRED:") and "36 monthly US economic series" not in p.get("tip", ""):
                        bad = True
                    if p and sym == "^GSPC" and not phone and "the S&P 500, month-end" not in p.get("tip", ""):
                        bad = True
                if bad or not p or p.get("canvas", 0) < 1 or p.get("h", 0) < 30:
                    fails.append("%s %s%s: %s" % (name, sym, tf, json.dumps(p)[:300]))
                else:
                    r.ok("%s %s%s: %s" % (name, sym, tf, p["read"]))
                if not tf:
                    page.evaluate("() => { const p = document.querySelector(\".osc[data-oid='xyoy']\"); if (p) p.scrollIntoView({block:'end'}); }")
                    page.wait_for_timeout(600)
                    shots["%s-%s%s" % (name, sym.replace("^", "").replace(":", "-").lower(), tf.replace("&tf=", "-"))] = page.screenshot(type="jpeg", quality=60)
            r.kv(page_errors=errs[:6])
            if [e for e in errs if "YoYTurn" in e or "yoyturn" in e.lower()]:
                fails.append("%s: page errors from the pane %s" % (name, errs[:3]))
            safe_eval(page, "() => window.jhToggleIndicator('xyoy', false)")
            ctx.close()
        br.close()

    r.section("records on hover (S&P 500)")
    r.log(((readings.get("^GSPC") or {}).get("tip") or "").replace("\n", " | ")[:1500])
    for nm, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (nm, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.kv(problems=len(fails), fails=fails[:12], screenshots=len(shots))
    if fails:
        r.fail("YoY turn forecast: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("YoY turn forecast live: pane draws on chart.html desktop and phone with its forecast and tested record")
