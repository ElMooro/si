"""ops 8892 - live proof: the RS line vs SPY (rollover) window is the indicator again; the red divergence is an add-on.

Khalid 2026-12-22 02:03 UTC: "On RS line vs SPY (rollover) you should bring back the indicator. Tbe divergence is just an add on to
the indicator exactly as the YOY". On BTC-USD (daily: default view, 1Y, All; weekly All) and AAPL (daily 1Y), desktop 1440 and phone
390: the window opens with the line, its RS roll arrows with words (thinned only where they would overlap), the readout and its hover
warning, no red shading and an unlit Div button; pressing Div adds the shading without taking anything away; dates still match the
price chart. Read-only (clears its own picks).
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
NAME = "ops_8892_rs_line_indicator_restore_proof"
safe_eval = p8040.safe_eval



def wait(page, url):
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    for _ in range(90):
        if safe_eval(page, "() => !!((window.lastBars||[]).length > 300 && window.JHIndYoY && window.JHIndYoY.patched())") is True:
            page.wait_for_timeout(3000)
            return True
        page.wait_for_timeout(1000)
    return False



READ = """() => { const t = window.jhDeskChart.timeScale(), v = t.getVisibleRange();
  const d = x => typeof x === 'number' ? new Date(x * 1000).toISOString().slice(0, 10) : (x && x.year ? x.year + '-' + String(x.month).padStart(2, '0') + '-' + String(x.day).padStart(2, '0') : String(x));
  const p = document.querySelector('#oscwrap .osc[data-oid="rsline"]'); const ve = p ? p.querySelector('.osc-v') : null; const Y = window.JHIndYoY;
  const db = p ? p.querySelector('.jhiy-b[data-jhiy="div"]') : null;
  return {version: Y ? Y.version : null, main: v ? {from: d(v.from), to: d(v.to)} : null, pane: Y && Y.paneRange ? Y.paneRange('rsline') : null,
    head: ve ? ve.textContent : null, title: ve ? (ve.title || '').slice(0, 260) : null, div: db ? {text: db.textContent, lit: db.classList.contains('on')} : null,
    chip: p && p.querySelector('.jhiy-dv') ? p.querySelector('.jhiy-dv').textContent : null, st: Y ? Y.divState('rsline') : null, marks: Y && Y.marks ? Y.marks('rsline') : null,
    yoy: Y ? Y.state('rsline') : null, freq: window.jhFredUnits ? window.jhFredUnits.get().freq || '' : ''}; }"""


def days(a, b):
    try:
        return abs((datetime.strptime(a, "%Y-%m-%d") - datetime.strptime(b, "%Y-%m-%d")).days)
    except Exception:  # noqa: BLE001
        return 99999


def judge(tag, g, fails, shaded):
    if not g:
        fails.append("%s: nothing read" % tag)
        return
    if g.get("yoy"):
        fails.append("%s: window opened in a year-ago view" % tag)
    m, p = g.get("main"), g.get("pane")
    if not m or not p or days(m["from"], p["from"]) > 10 or days(m["to"], p["to"]) > 10:
        fails.append("%s: dates differ %s vs %s" % (tag, m, p))
    if not (g.get("head") or "").strip()[:1].isdigit():
        fails.append("%s: readout %r" % (tag, g.get("head")))
    if "Price " not in (g.get("title") or "") or "RS line" not in (g.get("title") or ""):
        fails.append("%s: hover lost the rollover read (%r)" % (tag, g.get("title")))
    mk = g.get("marks") or {}
    if not mk.get("arrows") or not mk.get("words"):
        fails.append("%s: RS roll arrows/words missing %s" % (tag, mk))
    dv = g.get("div") or {}
    if dv.get("text") != "Div" or dv.get("lit") != shaded:
        fails.append("%s: Div button %s (want lit=%s)" % (tag, dv, shaded))
    if shaded and not (g.get("chip") and (g.get("st") or {}).get("stretches", 0) >= 1):
        fails.append("%s: Div pressed but no shading %s" % (tag, g.get("st")))
    if not shaded and (g.get("chip") or not (g.get("st") or {}).get("off")):
        fails.append("%s: shading drawn without Div (%s, %s)" % (tag, g.get("chip"), g.get("st")))


VIEW = "() => { const a = document.querySelector('#rngbar [data-view=\"%s\"]'); if (a) a.click(); return !!a; }"

with report(NAME) as r:
    shots, fails, seen = {}, [], {}
    r.section("0. the site serves jh-chart-indyoy 1.4.2")
    live = False
    for i in range(50):
        if 'VERSION = "1.4.2"' in p8040.get("/jh-chart-indyoy.js"):
            live = True
            break
        time.sleep(30)
    r.kv(live=live)
    if not live:
        r.fail("justhodl.ai does not serve jh-chart-indyoy 1.4.2 yet")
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
            for sym, steps in (("BTC-USD", [("d-screen", VIEW % "screen"), ("d-1y", VIEW % "1y"), ("d-all", VIEW % "all"),
                                            ("w-all", "() => { const q = document.querySelector(\"#legend [data-q='freq:wem']\"); if (q) q.click(); else window.jhFredUnits.set({unit:'lin',freq:'wem'}); const a = document.querySelector('#rngbar [data-view=\"all\"]'); if (a) setTimeout(() => a.click(), 1500); return 1; }")]),
                               ("AAPL", [("d-1y", VIEW % "1y")])):
                ok = False
                for _ in range(4):
                    ok = wait(page, "%s/chart.html?s=%s&nocache=%d" % (BASE, sym, time.time() * 1000))
                    if ok:
                        break
                    page.wait_for_timeout(20000)
                if not ok:
                    fails.append("%s %s: chart did not load" % (name, sym))
                    continue
                safe_eval(page, "() => { try { localStorage.removeItem('jh-ind-yoy'); localStorage.removeItem('jh-ind-div'); } catch (e) {} if (window.jhFredUnits) window.jhFredUnits.set({unit:'lin',freq:''}); window.jhToggleIndicator('rsline', true); return 1; }")
                page.wait_for_timeout(5000)
                for tag, js in steps:
                    safe_eval(page, js)
                    page.wait_for_timeout(5500)
                    g = page.evaluate(READ)
                    key = "%s %s %s" % (name, sym, tag)
                    r.log("%s: %s" % (key, json.dumps(g)[:700]))
                    seen[key] = g
                    judge(key, g, fails, False)
                    shots["%s-%s-%s-plain" % (name, sym.lower(), tag)] = page.screenshot(type="jpeg", quality=62)
                # Div on, then off again
                sel = '#oscwrap .osc[data-oid="rsline"] .jhiy-b[data-jhiy="div"]'
                try:
                    (page.tap if phone else page.click)(sel, timeout=8000)
                except Exception:  # noqa: BLE001
                    safe_eval(page, "() => { const b = document.querySelector('%s'); if (b) b.click(); return !!b; }" % sel.replace("'", "\\'"))
                page.wait_for_timeout(5000)
                g = page.evaluate(READ)
                key = "%s %s div-on" % (name, sym)
                r.log("%s: %s" % (key, json.dumps(g)[:700]))
                seen[key] = g
                judge(key, g, fails, True)
                shots["%s-%s-div-on" % (name, sym.lower())] = page.screenshot(type="jpeg", quality=62)
                safe_eval(page, "() => { try { localStorage.removeItem('jh-ind-div'); localStorage.removeItem('jh-ind-yoy'); } catch (e) {} if (window.jhFredUnits) window.jhFredUnits.set({unit:'lin',freq:''}); return 1; }")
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
        r.fail("RS line indicator: %s" % "; ".join(fails))
        sys.exit(1)
    r.ok("RS line vs SPY window opens as the indicator (line, RS roll arrows with words, readout, rollover hover), Div adds the red shading, dates match the price chart; BTC-USD and AAPL, desktop and phone")
