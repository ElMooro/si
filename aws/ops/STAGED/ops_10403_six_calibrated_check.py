"""ops 10403 - live check of jh-chart-six.js 1.1.0 (calibrated against history: Run tiers, volatility and range forecasts,
price vs effort flags after a fall or a rise, 10-bar trend, tested record on hover) plus a crypto check computed in the page
from the chart's own coin bars (ETH, SOL, XRP, DOGE, ADA). Earlier: ops 10402 - recheck for jh-chart-six.js 1.0.2 (coin bars whose newest volume is in other units read the last comparable bar;
desktop presses go through the full-page chart's top sheet by pointing at the top edge first, as a person does). Earlier: ops 10401 - live recheck after jh-chart-six.js 1.0.1 (CORE SIX at the top of the menu, one-line reads on phones,
a forming bar with almost no volume reads the last full bar). Earlier: ops 10400 - live proof: chart.html's six new indicators (Run, Volatility, Choppiness, Spread, Price vs effort, Trend).

Waits for jh-chart-six.js 1.0.2 and the engine with the CORE SIX menu, then on chart.html (desktop 1440, phone 390):
opens the Indicators menu, checks the CORE SIX section, presses "Show all six", checks six panes draw with a readout,
records each pane's readout and JHSix.summary(lastBars) for the S&P 500 first, then NVDA, GLD, BTC-USD, TLT (desktop).
Read-only (the proof browser's own saved layout is the only thing that changes).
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
NAME = "ops_10403_six_calibrated_check"
safe_eval = p8040.safe_eval
IDS = ["xrun", "xvol", "xchop", "xspr", "xpve", "xtrend"]

PANES = """() => [].map.call(document.querySelectorAll('.osc[data-oid]'), p => {
  const h = p.querySelector('.osc-host'), v = p.querySelector('.osc-v'), n = p.querySelector('.osc-n');
  return {id: p.getAttribute('data-oid'), name: n ? n.textContent : '', read: v ? v.textContent : '', tip: v ? (v.title || '') : '',
          h: h ? Math.round(h.getBoundingClientRect().height) : 0, vh: v ? Math.round(v.getBoundingClientRect().height) : 0, canvas: p.querySelectorAll('canvas').length}; })"""
SUMMARY = """() => { try { return window.JHSix && window.lastBars ? window.JHSix.summary(window.lastBars) : null; } catch (e) { return 'err ' + e; } }"""
OFF_ALL = """(ids) => { (window.jhToggleIndicator && ids.forEach(id => window.jhToggleIndicator(id, false))); return true; }"""

CRYPTO = """async (syms) => {
  const S = window.JHSix, out = {};
  for (const sym of syms) {
    let d = null;
    try { d = await window.jhKlines(sym, '1d'); } catch (e) { out[sym] = 'err ' + e; continue; }
    d = (d || []).filter(b => b && b.close > 0 && b.high > 0);
    if (d.length < 500) { out[sym] = 'bars ' + d.length; continue; }
    const c = S.calc(d, {}), L = d.length, bpy = c.vol.bpy;
    let n = 0, e = 0, e0 = 0, m = 0, f = 0, f0 = 0, ab = 0, abUp = 0, ed = 0, edUp = 0, any = 0, anyUp = 0;
    for (let i = 260; i + 21 < L; i++) {
      let s2 = 0; for (let j = i + 1; j <= i + 21; j++) { const r = Math.log(d[j].close / d[j - 1].close); s2 += r * r; }
      const rv = Math.sqrt(s2 / 21 * bpy) * 100;
      if (c.vol.fc[i] > 0 && c.vol.v[i] > 0 && rv > 0) { n++; e += Math.abs(Math.log(c.vol.fc[i] / rv)); e0 += Math.abs(Math.log(c.vol.v[i] / rv)); }
      let r5 = 0; for (let j = i + 1; j <= i + 5; j++) r5 += c.spread.range[j]; r5 /= 5;
      if (c.spread.fc[i] > 0 && c.spread.avg[i] > 0 && r5 > 0) { m++; f += Math.abs(Math.log(c.spread.fc[i] / r5)); f0 += Math.abs(Math.log(c.spread.avg[i] / r5)); }
      const up = d[i + 21].close > d[i].close ? 1 : 0; any++; anyUp += up;
      if (c.run.state[i] === 'EXTREME DOWN') { ed++; edUp += up; }
      if (!c.pve.none && c.pve.flag[i] && c.pve.flag[i].kind === 'absorbing' && i + 10 < L) { ab++; abUp += d[i + 10].close > d[i].close ? 1 : 0; }
    }
    out[sym] = {bars: L, from: new Date((typeof d[0].time === 'number' ? d[0].time : Date.parse(d[0].time) / 1000) * 1000).toISOString().slice(0, 10),
      volMiss: n ? +(100 * (Math.exp(e / n) - 1)).toFixed(1) : null, volMissToday: n ? +(100 * (Math.exp(e0 / n) - 1)).toFixed(1) : null,
      rangeMiss: m ? +(100 * (Math.exp(f / m) - 1)).toFixed(1) : null, rangeMissAvg: m ? +(100 * (Math.exp(f0 / m) - 1)).toFixed(1) : null,
      extremeDown: ed, extremeDownUp21: ed ? Math.round(100 * edUp / ed) : null, anyUp21: Math.round(100 * anyUp / any),
      absorbing: ab, absorbingUp10: ab ? Math.round(100 * abUp / ab) : null};
  }
  return out;
}"""


def wait(page, url):
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    for _ in range(90):
        if safe_eval(page, "() => !!((window.lastBars||[]).length > 250 && window.JHSix && window.jhToggleIndicator)") is True:
            page.wait_for_timeout(3000)
            return True
        page.wait_for_timeout(1000)
    return False


with report(NAME) as r:
    shots, fails, readings = {}, [], {}
    r.section("0. the site serves the six indicators")
    live = False
    for i in range(50):
        if 'VERSION="1.1.0"' in p8040.get("/jh-chart-six.js") and 'else if(o.k==="six"){' in p8040.get("/jh-chart-engine.js") \
                and "jh-chart-six.js" in p8040.get("/chart.html"):
            live = True
            break
        time.sleep(30)
    r.kv(live=live)
    if not live:
        r.fail("justhodl.ai does not serve jh-chart-six.js 1.1.0 yet")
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
            syms = ("^GSPC",) if phone else ("^GSPC", "NVDA", "GLD", "BTC-USD", "TLT")
            for k, sym in enumerate(syms):
                ok = False
                for _ in range(3):
                    ok = wait(page, "%s/chart.html?s=%s&nocache=%d" % (BASE, sym.replace("^", "%5E"), time.time() * 1000))
                    if ok:
                        break
                    page.wait_for_timeout(15000)
                if not ok:
                    fails.append("%s %s: chart did not load bars" % (name, sym))
                    continue
                if k == 0:
                    # the menu: CORE SIX section and "Show all six"
                    safe_eval(page, OFF_ALL, IDS)
                    page.wait_for_timeout(800)
                    try:
                        if not phone:
                            # full-page chart: the tool rows slide in when the pointer reaches the top edge
                            page.mouse.move(720, 60)
                            page.wait_for_timeout(300)
                            page.mouse.move(720, 2)
                            page.wait_for_timeout(900)
                        (page.tap if phone else page.click)("#btn-ind", timeout=8000)
                        page.wait_for_timeout(900)
                        menu = safe_eval(page, "() => { const m = document.getElementById('menu'); return m ? {lab: [].map.call(m.querySelectorAll('.lab'), x => x.textContent), rows: [].map.call(m.querySelectorAll('[data-tog]'), x => x.getAttribute('data-tog')).slice(0, 12), all: !!m.querySelector('[data-six-all]'), top: (() => { const b = m.querySelector('[data-jh-findbar]'); const n = b ? b.nextElementSibling : m.firstElementChild; return !!n && (n.textContent || '').trim() === 'CORE SIX'; })()} : null; }") or {}
                        r.log("%s menu: %s" % (name, json.dumps(menu)))
                        if "CORE SIX" not in (menu.get("lab") or []) or not menu.get("all"):
                            fails.append("%s: menu has no CORE SIX section or Show all six (%s)" % (name, menu))
                        if not menu.get("top"):
                            fails.append("%s: CORE SIX is not right under the search box (%s)" % (name, menu.get("lab")))
                        if True:
                            shots["%s-menu" % name] = page.screenshot(type="jpeg", quality=60)
                        page.evaluate("() => document.querySelector('#menu [data-six-all]').scrollIntoView({block:'center'})")
                        (page.tap if phone else page.click)("#menu [data-six-all]", timeout=8000)
                        how = "pressed"
                    except Exception as e:  # noqa: BLE001
                        r.log("%s Show all six real press failed (%s); turning them on by script" % (name, str(e).replace("\n", " | ")[:600]))
                        fails.append("%s: real press on Show all six failed" % name)
                        safe_eval(page, "(ids) => ids.forEach(id => window.jhToggleIndicator(id, true))", IDS)
                        how = "script"
                    r.kv(**{"%s_show_all" % name: how})
                    page.wait_for_timeout(4000)
                on = safe_eval(page, "(ids) => ids.map(id => window.jhIndicatorOn(id))", IDS) or []
                if not all(on):
                    safe_eval(page, "(ids) => ids.forEach(id => window.jhToggleIndicator(id, true))", IDS)
                    page.wait_for_timeout(3000)
                    if k == 0:
                        fails.append("%s: Show all six left some off %s" % (name, on))
                panes = [p for p in (safe_eval(page, PANES) or []) if p.get("id") in IDS]
                summ = safe_eval(page, SUMMARY)
                r.log("%s %s panes: %s" % (name, sym, json.dumps([{x: p.get(x) for x in ("id", "read", "h", "vh", "canvas")} for p in panes])))
                r.log("%s %s summary: %s" % (name, sym, json.dumps(summ)))
                readings.setdefault(sym, {"panes": {p["id"]: p["read"] for p in panes}, "tips": {p["id"]: p["tip"] for p in panes}, "summary": summ})
                if len(panes) != 6:
                    fails.append("%s %s: %d of 6 panes (%s)" % (name, sym, len(panes), [p.get("id") for p in panes]))
                for p in panes:
                    bad = (not p.get("read")) or any(w in p["read"] for w in ("could not draw", "loading", "NaN", "undefined"))
                    if p["id"] == "xpve" and "no volume" in p.get("read", "") and sym in ("^GSPC", "BTC-USD"):
                        bad = False
                    if p["id"] == "xpve" and "effort 0.0x" in p.get("read", ""):
                        bad = True
                    if phone and p.get("vh", 0) > 30:
                        bad = True
                    if not phone and "Tested on history" not in p.get("tip", ""):
                        bad = True
                    if not phone and p["id"] == "xvol" and sym != "BTC-USD" and "next month" not in p.get("read", ""):
                        bad = True
                    if not phone and p["id"] == "xspr" and "next 5" not in p.get("read", ""):
                        bad = True
                    if bad or p.get("canvas", 0) < 1 or p.get("h", 0) < 30:
                        fails.append("%s %s %s: %s" % (name, sym, p["id"], p))
                if not isinstance(summ, dict):
                    fails.append("%s %s: summary %r" % (name, sym, summ))
                if k == 0 or sym == "NVDA":
                    shots["%s-%s" % (name, sym.replace("^", "").lower())] = page.screenshot(type="jpeg", quality=60)
            if not phone:
                try:
                    cr = page.evaluate(CRYPTO, ["ETH-USD", "SOL-USD", "XRP-USD", "DOGE-USD", "ADA-USD"])
                except Exception as e:  # noqa: BLE001
                    cr = "err %s" % str(e)[:300]
                readings["crypto"] = cr
                r.log("crypto check: %s" % json.dumps(cr))
            r.kv(page_errors=errs[:6])
            if [e for e in errs if "JHSix" in e or "six" in e.lower()]:
                fails.append("%s: page errors from the six %s" % (name, errs[:3]))
            safe_eval(page, OFF_ALL, IDS)
            ctx.close()
        br.close()

    r.section("readings")
    for sym, v in readings.items():
        if sym != "crypto":
            r.log("%s: %s" % (sym, json.dumps(v["panes"])))
    r.section("records on hover (S&P 500)")
    for pid, tip in (readings.get("^GSPC") or {}).get("tips", {}).items():
        r.log("%s: %s" % (pid, tip.replace("\n", " | ")[:900]))
    for name, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (name, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.kv(fails=fails)
    if fails:
        r.fail("six indicators: %s" % "; ".join(fails[:12]))
        sys.exit(1)
    r.ok("six calibrated indicators draw on desktop and phone with readouts and tested records: S&P 500, NVDA, GLD, BTC-USD, TLT")
