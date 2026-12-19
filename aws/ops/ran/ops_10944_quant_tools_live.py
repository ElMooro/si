"""ops 10944 - live proof (rerun of 10943: the chart shows 6 panes at most, so CVaR is checked on its own) of the quant tools (Khalid 2026-12-19 02:23 "Test and add all 8": 12-1 momentum, vol targeting,
GARCH, regimes, Hurst, carry, Kalman trend, CVaR).

chart.html in a real browser (desktop 1440 and phone 390): the Quant icon line sits under the Turns icons with each tool's
tested record on hover; a real press on GARCH and Regime turns their panes on; all seven panes draw on the S&P 500 with a
readout; the Kalman trend line turns on; carry on EURUSD reads the euro's rate gap. Then quant-tools.html renders every
section (data-qt-ready=1) with S&P 500 first on the board. Screenshots in SHOT blocks. Changes nothing on the site.
"""
from pathlib import Path
import base64
import importlib.util
import json
import re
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

NAME = "ops_10944_quant_tools_live"
BASE = "https://justhodl.ai"
PANES = ["xmom", "xvt", "xgarch", "xreg", "xhurst", "xcarry", "xcvar"]

PANE = """(id) => { const p = document.querySelector(".osc[data-oid='" + id + "']"); if (!p) return null;
  const h = p.querySelector('.osc-host'), v = p.querySelector('.osc-v');
  return {read: v ? v.textContent : '', tip: v ? (v.title || '') : '', h: h ? Math.round(h.getBoundingClientRect().height) : 0,
          canvas: p.querySelectorAll('canvas').length}; }"""
QLINE = """() => { const q = document.querySelector('#legend .jhfu-qt'), t = document.querySelector('#legend .jhfu-t:not(.jhfu-qt)');
  if (!q) return null; const b = [].slice.call(q.querySelectorAll('[data-q]')); const qr = q.getBoundingClientRect(), tr = t ? t.getBoundingClientRect() : null;
  return {icons: b.map(x => x.textContent), below: !!tr && qr.top >= tr.top - 2, shown: qr.height > 0 && getComputedStyle(q).display !== 'none',
          titles: b.every(x => /Tested since 1996/.test(x.title || '') && /Verdict/.test(x.title || ''))}; }"""


def wait(page, url):
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    for _ in range(90):
        if safe_eval(page, "() => !!((window.lastBars||[]).length > 100 && window.JHQuant && window.jhToggleIndicator)") is True:
            page.wait_for_timeout(2500)
            return True
        page.wait_for_timeout(1000)
    return False


def read_pane(page, pid):
    p = None
    for _ in range(40):
        p = page.evaluate(PANE, pid)
        if p and p.get("read") and "loading" not in p["read"]:
            break
        page.wait_for_timeout(1000)
    return p


with report(NAME) as r:
    fails, shots, readings = [], {}, {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    r.section("1. site serves the new files")
    live = False
    for _ in range(60):
        try:
            if 'VERSION="1.0.0"' in p8040.get("/jh-chart-quant.js") and 'o.k==="quant"' in p8040.get("/jh-chart-engine.js") \
                    and "jh-chart-quant.js" in p8040.get("/chart.html") and '__jhFredUi = "1.5.0"' in p8040.get("/jh-fred-ui.js") \
                    and "jh-quant-tools.js" in p8040.get("/quant-tools.html"):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(30)
    if not check(live, "justhodl.ai serves jh-chart-quant.js, the engine with the Quant panes and quant-tools.html"):
        sys.exit(1)

    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, vw, vh, phone in (("desktop", 1440, 900, False), ("phone-390", 390, 844, True)):
            r.section(name + " chart")
            kw = dict(viewport={"width": vw, "height": vh})
            if phone:
                kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
            ctx = br.new_context(**kw)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:160]))
            ok = False
            for _ in range(3):
                ok = wait(page, "%s/chart.html?s=%%5EGSPC&nocache=%d" % (BASE, time.time() * 1000))
                if ok:
                    break
                page.wait_for_timeout(15000)
            if not check(ok, "%s: chart.html loaded the S&P 500" % name):
                ctx.close()
                continue
            for pid in PANES + ["kalm"]:
                safe_eval(page, "() => window.jhToggleIndicator('%s', false)" % pid)
            page.wait_for_timeout(1500)
            ql = safe_eval(page, QLINE) or {}
            r.log("%s Quant line: %s" % (name, json.dumps(ql)[:900]))
            check(ql.get("icons") == ["Mom", "VolT", "GARCH", "Regime", "Hurst", "Carry", "Kalman", "CVaR"] and ql.get("below") and ql.get("shown") and ql.get("titles"),
                  "%s: Quant icons sit under the Turns icons with each tool's tested record (%s)" % (name, ql.get("icons")))
            for q in ("ind:xgarch", "ind:xreg"):
                try:
                    (page.tap if phone else page.click)("#legend .jhfu-qt [data-q='%s']" % q, timeout=8000)
                    page.wait_for_timeout(1500)
                except Exception as e:  # noqa: BLE001
                    fails.append("%s: press on %s failed (%s)" % (name, q, str(e)[:160]))
                check(safe_eval(page, "() => window.jhIndicatorOn('%s')" % q.split(":")[1]) is True, "%s: pressing %s turned its pane on" % (name, q))
            for pid in PANES[:6]:
                if not safe_eval(page, "() => window.jhIndicatorOn('%s')" % pid):
                    safe_eval(page, "() => window.jhToggleIndicator('%s', true)" % pid)
                    page.wait_for_timeout(700)
            for pid in PANES:
                if pid == "xcvar":
                    page.evaluate("() => { const p = document.querySelector(\".osc[data-oid='xreg']\"); if (p) p.scrollIntoView({block:'end'}); }")
                    page.wait_for_timeout(700)
                    shots["%s-gspc-panes" % name] = page.screenshot(type="jpeg", quality=60)
                    for q in PANES[:6]:
                        safe_eval(page, "() => window.jhToggleIndicator('%s', false)" % q)
                    page.wait_for_timeout(800)
                    safe_eval(page, "() => window.jhToggleIndicator('xcvar', true)")
                    page.wait_for_timeout(1500)
                p = read_pane(page, pid)
                rd = (p or {}).get("read") or ""
                bad = (not p) or (not rd) or any(w in rd for w in ("could not", "NaN", "undefined", "needs")) or p.get("canvas", 0) < 1 or p.get("h", 0) < 30
                if not phone and p and not re.search(r"Tested|tested", p.get("tip") or ""):
                    bad = True
                if check(not bad, "%s ^GSPC %s: %s" % (name, pid, rd[:240] if p else "no pane")):
                    readings.setdefault(pid, p)
            page.evaluate("() => { const p = document.querySelector(\".osc[data-oid='xcvar']\"); if (p) p.scrollIntoView({block:'end'}); }")
            page.wait_for_timeout(700)
            shots["%s-gspc-cvar" % name] = page.screenshot(type="jpeg", quality=60)
            for pid in PANES:
                safe_eval(page, "() => window.jhToggleIndicator('%s', false)" % pid)
            try:
                (page.tap if phone else page.click)("#legend .jhfu-qt [data-q='ind:kalm']", timeout=8000)
                page.wait_for_timeout(1500)
            except Exception as e:  # noqa: BLE001
                fails.append("%s: press on Kalman failed (%s)" % (name, str(e)[:160]))
            kl = safe_eval(page, "() => { const L = window.JHQuant.kalmanLine(window.lastBars); const x = L[L.length-1]; return {on: window.jhIndicatorOn('kalm'), n: L.length, bars: window.lastBars.length, last: x}; }") or {}
            r.log("%s Kalman: %s" % (name, json.dumps(kl)[:500]))
            check(kl.get("on") and (kl.get("n") or 0) > 1000, "%s: Kalman trend line on (%s points)" % (name, kl.get("n")))
            page.evaluate("() => window.scrollTo(0, 0)")
            shots["%s-gspc-kalman" % name] = page.screenshot(type="jpeg", quality=60)
            safe_eval(page, "() => window.jhToggleIndicator('kalm', false)")
            if not phone:
                ok = wait(page, "%s/chart.html?s=EURUSD%%3DX&nocache=%d" % (BASE, time.time() * 1000))
                if check(ok, "desktop: chart.html loaded EURUSD"):
                    safe_eval(page, "() => window.jhToggleIndicator('xcarry', true)")
                    p = read_pane(page, "xcarry")
                    rd = (p or {}).get("read") or ""
                    r.log("EURUSD carry: %s" % json.dumps(p)[:900])
                    check("EUR short rate" in rd, "desktop EURUSD carry: %s" % rd[:240])
                    shots["desktop-eurusd-carry"] = page.screenshot(type="jpeg", quality=60)
                    safe_eval(page, "() => window.jhToggleIndicator('xcarry', false)")
            r.kv(**{"%s_page_errors" % name: errs[:6]})
            if [e for e in errs if "quant" in e.lower()]:
                fails.append("%s: page errors from the quant panes %s" % (name, errs[:3]))

            r.section(name + " quant-tools.html")
            page.goto("%s/quant-tools.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            st = None
            for _ in range(60):
                st = safe_eval(page, "() => document.documentElement.getAttribute('data-qt-ready')")
                if st:
                    break
                page.wait_for_timeout(1000)
            info = safe_eval(page, """() => { const rows = [].slice.call(document.querySelectorAll('#qt-board tbody tr'));
              return {ready: document.documentElement.getAttribute('data-qt-ready'), first: rows.length ? rows[0].textContent.slice(0, 60) : '',
                      rows: rows.length, charts: document.querySelectorAll('canvas').length,
                      verdicts: [].map.call(document.querySelectorAll('.qt-v'), x => x.textContent).slice(0, 12),
                      wide: document.documentElement.scrollWidth > window.innerWidth + 4}; }""") or {}
            r.log("%s page: %s" % (name, json.dumps(info)[:900]))
            check(info.get("ready") == "1" and "S&P 500" in (info.get("first") or "") and (info.get("rows") or 0) >= 38 and (info.get("charts") or 0) >= 6,
                  "%s: quant-tools.html ready, S&P 500 first, %s rows, %s charts" % (name, info.get("rows"), info.get("charts")))
            if phone:
                check(not info.get("wide"), "phone: page fits the screen width")
            shots["%s-page-top" % name] = page.screenshot(type="jpeg", quality=60)
            page.evaluate("() => { const e = document.getElementById('qt-reg-chart'); if (e) e.scrollIntoView({block:'center'}); }")
            page.wait_for_timeout(600)
            shots["%s-page-regime" % name] = page.screenshot(type="jpeg", quality=60)
            ctx.close()
        br.close()

    r.section("records on hover (S&P 500, desktop)")
    for pid in PANES:
        r.log("%s: %s" % (pid, ((readings.get(pid) or {}).get("tip") or "").replace("\n", " | ")[:700]))
    for nm, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (nm, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.kv(problems=len(fails), fails=fails[:12], screenshots=len(shots))
    if fails:
        r.fail("quant tools: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("quant tools live on chart.html desktop and phone and on quant-tools.html")
