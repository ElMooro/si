"""ops 19103 - live proof of the invert chart tool (jh-fred-ui 1.10.0 Inv, engine jhSetInvert and Alt+I, chart-pro Inv; Khalid 2026-12-28
02:05 UTC "Also add invert chart tool to my chart"): desktop 1440, phones 390 and 360 with rows folded, a FRED chart, a new ticker resets,
chart-pro. Screenshots in SHOT blocks. Changes nothing on the site."""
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

NAME = "ops_19103_invert_live"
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



INV = """() => ({inv: !!(window.jhGetView && window.jhGetView().invert), cls: document.documentElement.classList.contains('jh-inverted'),
  badge: (function () { const all = [].slice.call(document.querySelectorAll('#legend .jhfu-invb')); const b = all.filter(x => getComputedStyle(x).display !== 'none' && x.getBoundingClientRect().width > 0)[0] || all[0]; if (!b) return null; const r = b.getBoundingClientRect(); return {shown: getComputedStyle(b).display !== 'none' && r.width > 0, r: Math.round(r.right), t: b.textContent}; })(),
  vw: window.innerWidth, opt: (function () { try { return !!window.jhDeskChart.priceScale('right').options().invertScale; } catch (e) { return null; } })(),
  axis: (function () { try { return Math.round(window.jhDeskChart.priceScale('right').width()); } catch (e) { return 60; } })(),
  pins: [].slice.call(document.querySelectorAll('#legend .jhfu-pin > button')).filter(b => getComputedStyle(b).display !== 'none' && b.getBoundingClientRect().width > 0).map(b => [b.textContent, Math.round(b.getBoundingClientRect().right), Math.round(b.getBoundingClientRect().top)])})"""


with report(NAME) as r:
    fails, shots = [], {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    live = False
    for _ in range(60):
        try:
            if "mkInv" in p8040.get("/jh-fred-ui.js") and "invertScale:" in p8040.get("/jh-chart-engine.js") \
                    and "invertPane" in p8040.get("/jh-chart-pro-bbg.js"):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(30)
    if not check(live, "jh-fred-ui 1.10.0 (Inv), the engine's jhSetInvert and chart-pro's Inv are live"):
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
            ok = False
            for _ in range(3):
                ok = wait(page, "%s/chart.html?s=%%5EGSPC&nocache=%d" % (BASE, time.time() * 1000))
                if ok:
                    break
                page.wait_for_timeout(5000)
            if not check(ok, "%s: chart loaded" % name):
                ctx.close()
                continue
            st = safe_eval(page, INV) or {}
            check(st.get("inv") is False and not (st.get("badge") or {}).get("shown"), "%s: opens the right way up, no badge (%s)" % (name, json.dumps(st)))
            if not phone:
                safe_eval(page, "() => { window.jhToggleIndicator('xcrsi', true); return 1; }")
                page.wait_for_timeout(2500)
                shots["desktop-before"] = page.screenshot(type="jpeg", quality=60)
            try:
                if phone:
                    page.tap("#legend .jhfu-fold", timeout=8000)
                    page.wait_for_timeout(800)
                (page.tap if phone else page.click)("#legend .jhfu-p [data-q='x:inv']", timeout=8000)
                page.wait_for_timeout(1200)
                if phone:
                    page.tap("#legend .jhfu-fold", timeout=8000)
                    page.wait_for_timeout(800)
            except Exception as e:  # noqa: BLE001
                check(False, "%s: press on Inv failed (%s)" % (name, str(e)[:200]))
            st = safe_eval(page, INV) or {}
            b = st.get("badge") or {}
            if phone:
                pins = st.get("pins") or []
                b = {"shown": any("\u21c5" in x[0] for x in pins), "r": max([x[1] for x in pins] or [9999])}
                check(len(pins) == 6 and b["r"] <= vw - (st.get("axis") or 60), "%s: folded, the five icons and the badge sit on their own line clear of the price axis (%s, axis %s)" % (name, pins, st.get("axis")))
            check(st.get("opt") is True, "%s: the chart's price scale really is inverted (invertScale %s)" % (name, st.get("opt")))
            check(st.get("inv") is True and st.get("cls") is True and b.get("shown") is True and (b.get("r") or 9999) <= vw,
                  "%s: Inv flips the scale and the lit Inverted badge shows%s (%s)" % (name, " with the rows folded" if phone else "", json.dumps(st)))
            lit = safe_eval(page, "() => { const b = document.querySelector(\"#legend .jhfu-p [data-q='x:inv']\"); return !!(b && b.classList.contains('on')); }")
            check(lit is True, "%s: the Inv button is lit while inverted" % name)
            shots["%s-inverted" % name] = page.screenshot(type="jpeg", quality=60)
            if not phone:
                osc = safe_eval(page, "() => { const p = document.querySelector(\".osc[data-oid='xcrsi'] .osc-v\"); return p ? p.textContent : null; }")
                r.log("desktop Connors pane while inverted: %s" % osc)
                page.keyboard.press("Alt+i")
                page.wait_for_timeout(1000)
                st = safe_eval(page, INV) or {}
                check(st.get("inv") is False and not (st.get("badge") or {}).get("shown"), "desktop: Alt+I turns it back (%s)" % json.dumps(st))
                page.keyboard.press("Alt+i")
                page.wait_for_timeout(800)
                st = safe_eval(page, INV) or {}
                check(st.get("inv") is True, "desktop: Alt+I inverts again")
                safe_eval(page, "() => { window.jhGoSymbol('NVDA'); return 1; }")
                okn = False
                for _ in range(40):
                    page.wait_for_timeout(1000)
                    v = safe_eval(page, "() => ({s: window.jhGetView().symbol, n: (window.lastBars||[]).length, inv: window.jhGetView().invert})") or {}
                    if v.get("s") == "NVDA" and (v.get("n") or 0) > 100:
                        okn = True
                        break
                check(okn and v.get("inv") is False, "desktop: a new ticker (NVDA) opens the right way up (%s)" % json.dumps(v))
                safe_eval(page, "() => { window.jhToggleIndicator('xcrsi', false); return 1; }")
                # FRED chart
                wait(page, "%s/chart.html?s=FRED:CPIAUCSL&nocache=%d" % (BASE, time.time() * 1000))
                page.wait_for_timeout(1500)
                page.click("#legend .jhfu-p [data-q='x:inv']", timeout=8000)
                page.wait_for_timeout(1200)
                st = safe_eval(page, INV) or {}
                check(st.get("inv") is True and (st.get("badge") or {}).get("shown"), "desktop FRED:CPIAUCSL: Inv works on a FRED chart")
                shots["desktop-fred-inverted"] = page.screenshot(type="jpeg", quality=60)
                safe_eval(page, "() => window.jhSetInvert(false)")
                # chart-pro
                try:
                    page.goto("%s/chart-pro.html?s=SPY&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                    got = False
                    for _ in range(60):
                        page.wait_for_timeout(1000)
                        if safe_eval(page, "() => !!document.querySelector('.jhb-rng button.inv')") is True:
                            got = True
                            break
                    if check(got, "chart-pro: the Inv button sits beside Rec"):
                        page.click(".jhb-rng button.inv", timeout=8000)
                        page.wait_for_timeout(1000)
                        pv = safe_eval(page, "() => { const b = document.querySelector('.jhb-rng button.inv'); return {on: b.classList.contains('on'), t: b.textContent}; }") or {}
                        check(pv.get("on") is True and "Inverted" in (pv.get("t") or ""), "chart-pro: Inv flips the pane and lights up (%s)" % json.dumps(pv))
                        shots["chart-pro-inverted"] = page.screenshot(type="jpeg", quality=60)
                except Exception as e:  # noqa: BLE001
                    check(False, "chart-pro: %s" % str(e)[:200])
            else:
                try:
                    page.tap("#legend .jhfu-invb", timeout=8000)
                    page.wait_for_timeout(1000)
                    st = safe_eval(page, INV) or {}
                    check(st.get("inv") is False, "%s: a tap on the badge turns it back" % name)
                except Exception as e:  # noqa: BLE001
                    check(False, "%s: badge tap failed (%s)" % (name, str(e)[:200]))
            r.kv(**{"%s_page_errors" % name: errs[:6]})
            ctx.close()
        br.close()
    for nm, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (nm, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.kv(problems=len(fails), fails=fails[:12], screenshots=len(shots))
    if fails:
        r.fail("Invert: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("Invert live: chart (desktop, phones folded, FRED), Alt+I, new ticker resets, chart-pro")
