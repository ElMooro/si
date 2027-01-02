"""ops 19102 - live proof of Z and YoY Z beside Copp (jh-fred-ui 1.9.0, jh-fred-units zsc to date; Khalid 2026-12-28 01:06 UTC "Add a permanent icon next to copp for Zscore vs own History and another ucon fit Yoy Zscore vs Its own history (to date)"), on top of ops 19101's Copp checks (jh-fred-ui 1.8.0; Khalid 2026-12-27 23:32 UTC: "add a permanent icon for copp
next to yoy and %yoy"). chart.html in a real browser: desktop 1440 shows Delta YoY, %YoY, Copp side by side on the ticker line and
Copp draws the classic monthly Coppock curve (the Turns-line one, unit cop); phones 390 and 360 wide, icon rows folded (the default),
still show the three on the ticker line, inside the screen, and a tap draws Copp; opening the rows hides the pinned three so nothing
shows twice. Screenshots in SHOT blocks. Changes nothing on the site.
"""
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
from ops_report import report  # noqa: E402
import door_browser as DOOR  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
safe_eval = p8040.safe_eval

NAME = "ops_19102_zscore_icons_live"
BASE = "https://justhodl.ai"

ICONS = """(sel) => { const vw = window.innerWidth; return [].slice.call(document.querySelectorAll(sel)).map(b => { const r = b.getBoundingClientRect(),
  cs = getComputedStyle(b), pc = getComputedStyle(b.parentNode); return {t: b.textContent, q: b.getAttribute('data-q'), x: Math.round(r.left), r: Math.round(r.right),
  y: Math.round(r.top), w: Math.round(r.width), h: Math.round(r.height), shown: r.width > 0 && r.height > 0 && cs.visibility !== 'hidden' && pc.display !== 'none',
  inside: r.left >= 0 && r.right <= vw + 0.5, title: (b.title || '').slice(0, 80)}; }); }"""
STATE = """() => { const v = window.jhGetView ? window.jhGetView() : {}; const L = window.jhFredUnits && window.jhFredUnits.last ? window.jhFredUnits.last() : null;
  return {mode: v.mode, n: L && L.points ? L.points.length : 0, last: L && L.points && L.points.length ? L.points[L.points.length - 1].value : null,
  folded: document.documentElement.classList.contains('jhfu-folded'), ver: window.__jhFredUi}; }"""


def icons(page, sel):
    v = safe_eval(page, ICONS, sel)
    return v if isinstance(v, list) else []


def wait(page, url):
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    for _ in range(60):
        if safe_eval(page, "() => !!((window.lastBars||[]).length > 100 && window.jhFredUnits && document.querySelector('#legend .jhfu-pin'))") is True:
            page.wait_for_timeout(2500)
            return True
        page.wait_for_timeout(1000)
    return False


def legend_shot(page, phone):
    try:
        box = page.evaluate("() => { const l = document.getElementById('legend'); const r = l.getBoundingClientRect(); return [r.left, r.top, r.width, r.height]; }")
        h = min(max(box[3] + 16, 140), 360)
        return page.screenshot(type="jpeg", quality=70, clip={"x": 0, "y": max(0, box[1] - 8), "width": page.viewport_size["width"], "height": h})
    except Exception:  # noqa: BLE001
        return page.screenshot(type="jpeg", quality=60)


REVX = ["xcrsi", "xwt", "xstc", "xspk", "xelder", "xqqe", "xlag"]
PANE = """(id) => { const p = document.querySelector(".osc[data-oid='" + id + "']"); if (!p) return null; const v = p.querySelector('.osc-v'), h = p.querySelector('.osc-host');
  return {read: v ? v.textContent : '', tip: v ? (v.title || '') : '', h: h ? Math.round(h.getBoundingClientRect().height) : 0, canvas: p.querySelectorAll('canvas').length,
          lib: !!window.JHRevX, ver: window.JHRevX ? window.JHRevX.version : null}; }"""


def revx_check(page, name, phone):
    """Indicators menu: the TREND REVERSAL block lists seven rows; a real press on Connors RSI loads jh-chart-revx.js and draws it;
    then every pane draws with its verdict and tested record on hover (six panes at a time at most)."""
    for oid in REVX:
        safe_eval(page, "(i) => window.jhToggleIndicator(i, false)", oid)
    safe_eval(page, "() => { ['xyoy','xbeta'].forEach(i => window.jhToggleIndicator(i, false)); return 1; }")
    page.wait_for_timeout(800)
    how = "script"
    try:
        if not phone:
            page.mouse.move(720, 60); page.wait_for_timeout(300); page.mouse.move(720, 2); page.wait_for_timeout(900)
        (page.tap if phone else page.click)("#btn-ind", timeout=8000)
        page.wait_for_timeout(900)
        menu = safe_eval(page, """() => { const m = document.getElementById('menu'); if (!m) return null; const kids = [].slice.call(m.children);
          const lab = kids.findIndex(x => /TREND REVERSAL/.test(x.textContent || '') && x.classList.contains('lab'));
          const rows = ['xcrsi','xwt','xstc','xspk','xelder','xqqe','xlag'].map(i => { const b = m.querySelector("[data-tog='" + i + "']"); return b ? b.textContent.replace(/★|⚙/g, '').trim() : null; });
          return {lab: lab, rows: rows}; }""") or {}
        rows = menu.get("rows") or []
        check(menu.get("lab", -1) >= 0 and all(rows) and len(rows) == 7, "%s: Indicators menu has the TREND REVERSAL block with seven rows (%s)" % (name, rows))
        page.evaluate("() => document.querySelector(\"#menu [data-tog='xcrsi']\").scrollIntoView({block:'center'})")
        shots["%s-revx-menu" % name] = page.screenshot(type="jpeg", quality=60)
        (page.tap if phone else page.click)("#menu [data-tog='xcrsi']", timeout=8000)
        how = "pressed"
    except Exception as e:  # noqa: BLE001
        r.log("%s menu press failed (%s)" % (name, str(e).replace("\n", " | ")[:400]))
        fails.append("%s: real press on Connors RSI failed" % name)
    page.wait_for_timeout(1500)
    safe_eval(page, "() => { const m = document.getElementById('menu'); if (m && m.classList.contains('on')) { const b = document.getElementById('btn-ind'); if (b) b.click(); } return 1; }")
    if not safe_eval(page, "() => window.jhIndicatorOn('xcrsi')"):
        safe_eval(page, "() => window.jhToggleIndicator('xcrsi', true)")
        fails.append("%s: the press left Connors RSI off" % name)
    groups = [REVX[:1]] if phone else [REVX[:4], REVX[4:]]
    for gi, grp in enumerate(groups):
        if gi:
            for oid in REVX:
                safe_eval(page, "(i) => window.jhToggleIndicator(i, false)", oid)
        for oid in grp:
            safe_eval(page, "(i) => { if (!window.jhIndicatorOn(i)) window.jhToggleIndicator(i, true); return 1; }", oid)
        page.wait_for_timeout(1500)
        for oid in grp:
            p = None
            for _ in range(40):
                p = safe_eval(page, PANE, oid)
                if isinstance(p, dict) and p.get("read") and "loading" not in p["read"]:
                    break
                page.wait_for_timeout(1000)
            r.log("%s %s: %s" % (name, oid, json.dumps(p)[:900]))
            ok = isinstance(p, dict) and p.get("ver") == "1.0.0" and p.get("canvas", 0) >= 1 and p.get("h", 0) >= 30 and "Tested since 1996" in (p.get("tip") or "") \
                and not any(w in (p.get("read") or "") for w in ("could not", "NaN", "undefined"))
            if ok and not phone:
                ok = (p["read"].endswith("tested edge") if oid == "xcrsi" else p["read"].endswith("no edge, reference"))
            check(ok, "%s ^GSPC %s draws: %s" % (name, oid, (p or {}).get("read") if isinstance(p, dict) else p))
        page.evaluate("() => { const p = document.querySelector('.osc'); if (p) p.scrollIntoView({block:'start'}); }")
        page.wait_for_timeout(700)
        shots["%s-revx-%d" % (name, gi + 1)] = page.screenshot(type="jpeg", quality=60)
    for oid in REVX:
        safe_eval(page, "(i) => window.jhToggleIndicator(i, false)", oid)


READ = {}


def zs_check(page, tag, phone, box):
    """Z and YoY Z: a real press on each draws the view (to date), the -2/+2 lines sit on the chart, and today's reading is kept."""
    if phone:
        safe_eval(page, "() => { if (!document.documentElement.classList.contains('jhfu-folded')) { const f = document.querySelector('#legend .jhfu-fold'); if (f) f.click(); } return 1; }")
        page.wait_for_timeout(800)
    for unit, lab in (("zsc", "Z"), ("yzs", "YoY Z")):
        sel = "%s [data-q='unit:%s']" % (box, unit)
        try:
            (page.tap if phone else page.click)(sel, timeout=8000)
        except Exception as e:  # noqa: BLE001
            check(False, "%s: press on %s failed (%s)" % (tag, lab, str(e)[:200]))
            continue
        st = {}
        for _ in range(20):
            page.wait_for_timeout(700)
            st = safe_eval(page, STATE) or {}
            if st.get("mode") == "fu_" + unit and (st.get("n") or 0) > 50:
                break
        lines = safe_eval(page, "(u) => { const T = window.JHChartTransforms; const d = T && T.DEF && T.DEF['fu_' + u]; return d && d.lines ? d.lines.slice() : null; }", unit)
        tip = safe_eval(page, "(s) => (document.querySelector(s) || {}).title || ''", sel) or ""
        ok = st.get("mode") == "fu_" + unit and (st.get("n") or 0) > 50 and lines == [-2, 2] and "Tested since 1996" in tip and "Verdict:" in tip
        check(ok, "%s: %s draws (%s points, today %s, lines %s)" % (tag, lab, st.get("n"), st.get("last"), lines))
        READ["%s %s" % (tag, lab)] = st.get("last")
        shots["%s-%s" % (tag, unit)] = page.screenshot(type="jpeg", quality=60)
        safe_eval(page, "() => { const b = document.querySelector(\"#legend [data-q='x:reset']\"); if (b) b.click(); return 1; }")
        page.wait_for_timeout(1000)


with report(NAME) as r:
    fails, shots = [], {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    r.section("1. justhodl.ai serves jh-fred-ui 1.8.0")
    live = False
    for _ in range(60):
        try:
            js = p8040.get("/jh-fred-ui.js")
            if '__jhFredUi = "1.9.0"' in js and "jhfu-pin" in js and "fdO.lines" in p8040.get("/jh-chart-engine.js") \
                    and "zModeOf" in p8040.get("/jh-fred-units.js"):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(30)
    if not check(live, "jh-fred-ui.js 1.9.0 (pinned YoY, %YoY, Copp, Z, YoY Z), zsc to date and the engine's -2/+2 lines are live"):
        sys.exit(1)
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, vw, vh, phone in (("desktop", 1440, 900, False), ("phone-390", 390, 844, True), ("phone-360", 360, 780, True)):
            r.section(name)
            kw = dict(viewport={"width": vw, "height": vh})
            if phone:
                kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
            ctx = br.new_context(**kw)
            ctx.add_cookies([DOOR.cookie()])
            ctx.route("**/*", DOOR.as_the_app())
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:160]))
            for sym in (("^GSPC", "FRED:CPIAUCSL") if not phone else ("^GSPC",)):
                ok = False
                for _ in range(3):
                    ok = wait(page, "%s/chart.html?s=%s&nocache=%d" % (BASE, sym.replace("^", "%5E"), time.time() * 1000))
                    if ok:
                        break
                    r.log("%s %s not ready: %s" % (name, sym, json.dumps(safe_eval(page, "() => ({url: location.href, title: document.title, bars: (window.lastBars||[]).length, fu: !!window.jhFredUnits, pin: !!document.querySelector('#legend .jhfu-pin'), ver: window.__jhFredUi || null})"))[:400]))
                    page.wait_for_timeout(5000)
                if not check(ok, "%s %s: chart loaded" % (name, sym)):
                    continue
                tag = "%s-%s" % (name, sym.replace("^", "").replace(":", "-").lower())
                if not phone:
                    ic = icons(page, "#legend .jhfu-q [data-q^='unit:']")
                    r.log("%s ticker line: %s" % (tag, json.dumps(ic)[:1200]))
                    lab = [x["t"] for x in ic if x["shown"]]
                    near = len(ic) >= 5 and all(ic[i + 1]["x"] - ic[i]["r"] < 12 and abs(ic[i + 1]["y"] - ic[i]["y"]) < 4 for i in range(4))
                    check(lab[:5] == ["\u0394YoY", "%YoY", "Copp", "Z", "YoY Z"] and near, "%s: \u0394YoY, %%YoY, Copp, Z and YoY Z sit side by side on the ticker line (%s)" % (tag, lab[:6]))
                    pin = icons(page, "#legend .jhfu-pin [data-q]")
                    check(not any(x["shown"] for x in pin), "%s: the phone-only pinned copy stays hidden on a wide screen" % tag)
                    shots[tag + "-before"] = legend_shot(page, phone)
                    sel = "#legend .jhfu-q [data-q='unit:cop']"
                else:
                    st = safe_eval(page, STATE) or {}
                    check(st.get("folded") is True, "%s: icon rows folded by default (%s)" % (tag, st.get("folded")))
                    pin = icons(page, "#legend .jhfu-pin [data-q]")
                    r.log("%s pinned: %s" % (tag, json.dumps(pin)[:1200]))
                    lab = [x["t"] for x in pin if x["shown"]]
                    check(lab == ["\u0394YoY", "%YoY", "Copp", "Z", "YoY Z"] and all(x["inside"] for x in pin) and all(x["h"] >= 14 for x in pin),
                          "%s: folded, the ticker line still shows \u0394YoY, %%YoY, Copp, Z and YoY Z inside the screen (%s, right edge %s of %s)"
                          % (tag, lab, max([x["r"] for x in pin] or [0]), vw))
                    other = icons(page, "#legend .jhfu-q [data-q='unit:cop']")
                    check(not any(x["shown"] for x in other), "%s: the folded rows don't show a second Copp" % tag)
                    shots[tag + "-folded"] = legend_shot(page, phone)
                    sel = "#legend .jhfu-pin [data-q='unit:cop']"
                try:
                    (page.tap if phone else page.click)(sel, timeout=8000)
                except Exception as e:  # noqa: BLE001
                    check(False, "%s: press on Copp failed (%s)" % (tag, str(e)[:200]))
                    continue
                st = {}
                for _ in range(20):
                    page.wait_for_timeout(700)
                    st = safe_eval(page, STATE) or {}
                    if st.get("mode") == "fu_cop" and (st.get("n") or 0) > 50:
                        break
                lit = safe_eval(page, "(s) => { const b = document.querySelector(s); return !!(b && b.classList.contains('on')); }", sel)
                check(st.get("mode") == "fu_cop" and (st.get("n") or 0) > 50 and lit,
                      "%s: Copp draws the Coppock curve (%s points, last %s, lit %s)" % (tag, st.get("n"), st.get("last"), lit))
                shots[tag + "-copp"] = page.screenshot(type="jpeg", quality=60)
                if phone:
                    try:
                        page.tap("#legend .jhfu-fold", timeout=8000)
                        page.wait_for_timeout(1200)
                        st2 = safe_eval(page, STATE) or {}
                        pin2 = icons(page, "#legend .jhfu-pin [data-q]")
                        rows = icons(page, "#legend .jhfu-q [data-q^='unit:']")
                        check(st2.get("folded") is False and not any(x["shown"] for x in pin2) and [x["t"] for x in rows if x["shown"]][:5] == ["\u0394YoY", "%YoY", "Copp", "Z", "YoY Z"],
                              "%s: rows opened, the pinned three step aside and the full row shows \u0394YoY, %%YoY, Copp" % tag)
                        shots[tag + "-open"] = legend_shot(page, phone)
                        page.tap("#legend .jhfu-fold", timeout=8000)
                    except Exception as e:  # noqa: BLE001
                        check(False, "%s: opening the rows failed (%s)" % (tag, str(e)[:200]))
                safe_eval(page, "() => { const b = document.querySelector(\"#legend [data-q='x:reset']\"); if (b) b.click(); return 1; }")
                page.wait_for_timeout(1200)
                zs_check(page, tag, phone, "#legend .jhfu-pin" if phone else "#legend .jhfu-q")
            r.kv(**{"%s_page_errors" % name: errs[:6]})
            if [e for e in errs if "fred" in e.lower() or "jhfu" in e.lower()]:
                fails.append("%s: page errors %s" % (name, errs[:3]))
            ctx.close()
        br.close()
    for nm, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (nm, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.kv(readings=json.dumps(READ))
    r.kv(problems=len(fails), fails=fails[:12], screenshots=len(shots))
    if fails:
        r.fail("Z icons: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("Z and YoY Z sit after Copp on desktop and on folded phones 390 and 360 wide, and draw against history to date")
