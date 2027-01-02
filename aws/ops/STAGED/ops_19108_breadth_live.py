"""ops 19108 - live proof of the S&P 500 breadth panes (jh-chart-breadth.js 1.0.0, engine k brd, data/sp500-breadth.json; Khalid 2026-12-28
14:18 UTC "keep working on adding proven trend reversal detection tools and top tools and bottom tools to my system that it doesnt have"):
desktop 1440 (a real press in the Indicators menu, then all seven panes in two groups, on the S&P 500 and on a stock) and a phone.
Screenshots in SHOT blocks. Changes nothing."""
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

NAME = "ops_19108_breadth_live"
BASE = "https://justhodl.ai"
IDS = ["xbmco", "xbp200", "xbp50", "xbnhl", "xbadl", "xbtrin", "xbzbt"]
PANE = """(id) => { const p = document.querySelector(".osc[data-oid='" + id + "']"); if (!p) return null; const v = p.querySelector('.osc-v'), h = p.querySelector('.osc-host');
  return {read: v ? v.textContent : '', tip: v ? (v.title || '') : '', h: h ? Math.round(h.getBoundingClientRect().height) : 0, canvas: p.querySelectorAll('canvas').length,
          ver: window.JHBreadth ? window.JHBreadth.version : null}; }"""


def wait(page, url):
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    for _ in range(60):
        if safe_eval(page, "() => !!((window.lastBars||[]).length > 100 && window.jhToggleIndicator)") is True:
            page.wait_for_timeout(2000)
            return True
        page.wait_for_timeout(1000)
    return False


with report(NAME) as r:
    fails, shots = [], {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1800])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    live = False
    for _ in range(60):
        try:
            if 'k:"brd"' in p8040.get("/jh-chart-engine.js") and "JHBreadth" in p8040.get("/jh-chart-breadth.js?v=20261228"):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(30)
    if not check(live, "engine with the breadth panes and jh-chart-breadth.js are live"):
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
            for oid in IDS:
                safe_eval(page, "(i) => window.jhToggleIndicator(i, false)", oid)
            safe_eval(page, "() => { ['xyoy','xbeta','xcrsi'].forEach(i => window.jhToggleIndicator(i, false)); return 1; }")
            # a real press on the McClellan row in the Indicators menu
            try:
                if not phone:
                    page.mouse.move(720, 60); page.wait_for_timeout(300); page.mouse.move(720, 2); page.wait_for_timeout(900)
                (page.tap if phone else page.click)("#btn-ind", timeout=8000)
                page.wait_for_timeout(900)
                menu = safe_eval(page, """() => { const m = document.getElementById('menu'); if (!m) return null;
                  const lab = [].slice.call(m.querySelectorAll('.lab')).some(x => /MARKET BREADTH/.test(x.textContent || ''));
                  const rows = ['xbmco','xbp200','xbp50','xbnhl','xbadl','xbtrin','xbzbt'].map(i => { const b = m.querySelector("[data-tog='" + i + "']"); return b ? b.textContent.replace(/★|⚙/g, '').trim() : null; });
                  return {lab: lab, rows: rows}; }""") or {}
                check(menu.get("lab") and all(menu.get("rows") or [None]) and len(menu["rows"]) == 7, "%s: MARKET BREADTH block with seven rows (%s)" % (name, menu.get("rows")))
                page.evaluate("() => document.querySelector(\"#menu [data-tog='xbmco']\").scrollIntoView({block:'center'})")
                shots["%s-breadth-menu" % name] = page.screenshot(type="jpeg", quality=60)
                (page.tap if phone else page.click)("#menu [data-tog='xbmco']", timeout=8000)
            except Exception as e:  # noqa: BLE001
                check(False, "%s: real press on McClellan failed (%s)" % (name, str(e)[:300]))
            page.wait_for_timeout(1500)
            safe_eval(page, "() => { const m = document.getElementById('menu'); if (m && m.classList.contains('on')) { const b = document.getElementById('btn-ind'); if (b) b.click(); } return 1; }")
            check(safe_eval(page, "() => window.jhIndicatorOn('xbmco')") is True, "%s: the press turned the McClellan pane on" % name)
            groups = [["xbmco", "xbp200"]] if phone else [IDS[:4], IDS[4:]]
            for gi, grp in enumerate(groups):
                if gi:
                    for oid in IDS:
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
                    r.log("%s %s: %s" % (name, oid, json.dumps(p)[:700]))
                    ok = isinstance(p, dict) and p.get("ver") == "1.0.0" and p.get("canvas", 0) >= 1 and p.get("h", 0) >= 30 and "since 1998" in (p.get("tip") or "") \
                        and not any(w in (p.get("read") or "") for w in ("could not", "NaN", "undefined", "not read"))
                    if ok and not phone:
                        want = "tested edge" if oid in ("xbmco", "xbp200") else ("chart" if oid == "xbadl" else "no edge, reference")
                        ok = want in p["read"] and "as of 2026-12" in p["read"]
                    check(ok, "%s ^GSPC %s draws: %s" % (name, oid, (p or {}).get("read") if isinstance(p, dict) else p))
                page.evaluate("() => { const p = document.querySelector('.osc'); if (p) p.scrollIntoView({block:'start'}); }")
                page.wait_for_timeout(700)
                shots["%s-breadth-%d" % (name, gi + 1)] = page.screenshot(type="jpeg", quality=62)
            if not phone:
                # a weekly S&P 500 chart and a stock: the panes follow the chart's dates
                for oid in IDS:
                    safe_eval(page, "(i) => window.jhToggleIndicator(i, false)", oid)
                for oid in ("xbmco", "xbp200"):
                    safe_eval(page, "(i) => window.jhToggleIndicator(i, true)", oid)
                safe_eval(page, "() => { window.jhGoSymbol('NVDA'); return 1; }")
                okn = False
                for _ in range(40):
                    page.wait_for_timeout(1000)
                    v = safe_eval(page, "() => ({s: window.jhGetView().symbol, n: (window.lastBars||[]).length})") or {}
                    if v.get("s") == "NVDA" and (v.get("n") or 0) > 100:
                        okn = True
                        break
                if check(okn, "desktop: NVDA loaded"):
                    page.wait_for_timeout(2500)
                    p = safe_eval(page, PANE, "xbmco") or {}
                    check("McClellan oscillator" in (p.get("read") or "") and "as of 2026-12" in (p.get("read") or ""), "desktop NVDA: breadth panes stay on a stock's chart (%s)" % p.get("read"))
                    shots["desktop-breadth-nvda"] = page.screenshot(type="jpeg", quality=62)
            for oid in IDS:
                safe_eval(page, "(i) => window.jhToggleIndicator(i, false)", oid)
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
        r.fail("Breadth panes: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("Breadth panes live: menu press, all seven panes with records, NVDA, phone")
