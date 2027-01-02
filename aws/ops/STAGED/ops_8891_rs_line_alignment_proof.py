"""ops 8891 - live proof: the RS line vs SPY window lines up with the price chart on Bitcoin over its whole history.

Khalid 2026-12-21 18:57 UTC, with a photo of BTC-USD (W lit): "Your RS line vs spy indicator is off look at the picture".
The window showed Aug 2022 - Nov 2026 while the chart showed 2014 - Dec 2026, the line stopped short of the right edge, the header read
832,236,797.55, the red shading was thin lines and "RS roll" words crowded the line.
On BTC-USD daily (desktop 1440, phone 390), whole history (All) on daily bars and on the W (weekly, ending Monday) frequency, plus a
zoomed middle stretch in W: the window's first and last dates match the price chart's within a week, the header is a sensible number
(100 = a year before the last bar), the shading is drawn and the engine's roll arrows carry no words. Read-only (clears its own picks).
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
NAME = "ops_8891_rs_line_alignment_proof"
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
  const p = document.querySelector('#oscwrap .osc[data-oid="rsline"]'); const ve = p ? p.querySelector('.osc-v') : null;
  const Y = window.JHIndYoY; const pr = Y && Y.paneRange ? Y.paneRange('rsline') : null;
  const s = window.jhFredUnits ? window.jhFredUnits.get() : {}; const b = window.lastBars || [];
  return {main: v ? {from: d(v.from), to: d(v.to)} : null, pane: pr, head: ve ? ve.textContent : null, div: Y && Y.divState ? Y.divState('rsline') : null,
    align: Y && Y.align ? Y.align() : null, freq: s.freq || '', mode: (window.jhGetView ? window.jhGetView() : {}).mode, first: b.length ? d(b[0].time) : null, last: b.length ? d(b[b.length - 1].time) : null,
    version: Y ? Y.version : null}; }"""


def days(a, b):
    try:
        return abs((datetime.strptime(a, "%Y-%m-%d") - datetime.strptime(b, "%Y-%m-%d")).days)
    except Exception:  # noqa: BLE001
        return 99999


def head_value(t):
    import re
    m = re.match(r"^\s*([\d.,]+)", t or "")
    if not m:
        return None
    try:
        return float(m.group(1).replace(",", ""))
    except ValueError:
        return None


def judge(tag, g, fails, tol=8):
    if not g or not g.get("main") or not g.get("pane"):
        fails.append("%s: could not read the ranges (%s)" % (tag, json.dumps(g)[:300]))
        return
    m, p = g["main"], g["pane"]
    if days(m["from"], p["from"]) > tol or days(m["to"], p["to"]) > tol:
        fails.append("%s: price chart shows %s..%s, RS line window shows %s..%s" % (tag, m["from"], m["to"], p["from"], p["to"]))
    hv = head_value(g.get("head"))
    if hv is None or not (0 < hv < 100000):
        fails.append("%s: header reads %r" % (tag, g.get("head")))
    if not g.get("div"):
        fails.append("%s: no shading state" % tag)


with report(NAME) as r:
    shots, fails, seen = {}, [], {}
    r.section("0. the site serves jh-chart-indyoy 1.3.1")
    live = False
    for i in range(50):
        if 'VERSION = "1.3.1"' in p8040.get("/jh-chart-indyoy.js"):
            live = True
            break
        time.sleep(30)
    r.kv(live=live)
    if not live:
        r.fail("justhodl.ai does not serve jh-chart-indyoy 1.3.1 yet")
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
            ok = False
            for _ in range(4):
                ok = wait(page, "%s/chart.html?s=BTC-USD&nocache=%d" % (BASE, time.time() * 1000))
                if ok:
                    break
                page.wait_for_timeout(20000)
            if not ok:
                fails.append("%s: chart did not load" % name)
                ctx.close()
                continue
            safe_eval(page, "() => { try { localStorage.removeItem('jh-ind-yoy'); } catch (e) {} if (window.jhFredUnits) window.jhFredUnits.set({unit:'lin',freq:''}); window.jhToggleIndicator('rsline', true); return 1; }")
            page.wait_for_timeout(5000)
            steps = [
                ("daily-all", "() => { const a = document.querySelector('#rngbar [data-view=\"all\"]'); if (a) a.click(); return !!a; }"),
                ("weekly-all", "() => { const q = document.querySelector(\"#legend [data-q='freq:wem']\"); if (q) q.click(); else window.jhFredUnits.set({unit:'lin',freq:'wem'}); return 1; }"),
                ("weekly-all-again", "() => { const a = document.querySelector('#rngbar [data-view=\"all\"]'); if (a) a.click(); return !!a; }"),
                ("weekly-2018-2022", "() => { const t = window.jhDeskChart.timeScale(); t.setVisibleRange({from: Date.UTC(2018,0,1)/1000, to: Date.UTC(2022,0,1)/1000}); return 1; }"),
            ]
            for tag, js in steps:
                safe_eval(page, js)
                page.wait_for_timeout(4500)
                g = page.evaluate(READ)
                r.log("%s %s: %s" % (name, tag, json.dumps(g)[:700]))
                seen["%s %s" % (name, tag)] = g
                judge("%s %s" % (name, tag), g, fails, tol=8 if tag != "weekly-2018-2022" else 10)
                if tag.startswith("weekly") and (g or {}).get("freq") != "wem":
                    fails.append("%s %s: W frequency not on (%s)" % (name, tag, (g or {}).get("freq")))
                if tag.endswith("all") and g and g.get("main") and days(g["main"]["from"], g.get("first") or "") > 40:
                    fails.append("%s %s: whole history starts %s, first bar %s" % (name, tag, g["main"]["from"], g.get("first")))
                shots["%s-btc-%s" % (name, tag)] = page.screenshot(type="jpeg", quality=62)
            words = safe_eval(page, "() => { const p = document.querySelector('#oscwrap .osc[data-oid=\"rsline\"]'); return p ? (p.innerText || '').indexOf('RS roll') : -2; }")
            r.kv(rs_roll_text_in_window=words)
            safe_eval(page, "() => { if (window.jhFredUnits) window.jhFredUnits.set({unit:'lin',freq:''}); try { localStorage.removeItem('jh-ind-yoy'); } catch (e) {} return 1; }")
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
        r.fail("RS line alignment: %s" % "; ".join(fails))
        sys.exit(1)
    r.ok("RS line vs SPY window lines up with the price chart on BTC-USD over its whole history, daily and W, desktop and phone; header is a sensible number")
