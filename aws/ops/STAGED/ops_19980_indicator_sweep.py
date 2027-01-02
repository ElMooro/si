"""ops 19980 - read-only sweep of every indicator on chart.html (Khalid 2027-01-01 17:00 UTC "review all the indicators and see if you can
improve any"): each overlay and each window is switched on by itself on an index, a stock, a coin and a currency (daily), a stock weekly and a
stock on 5 minutes. Kept: how many points were drawn, the last date, the time it took, the words of a window that says it has nothing. No price
or reading is printed. Nothing is saved: the browser is thrown away."""
from pathlib import Path
import importlib.util
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
from ops_report import report  # noqa: E402
import door_browser as DOOR  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
exec(compile(open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0], _s.origin, "exec"), p8040.__dict__)
CASES = [("%5EGSPC", "1d", 1), ("NVDA", "1d", 0), ("BTC-USD", "1d", 0), ("EURUSD=X", "1d", 0), ("NVDA", "1w", 0), ("NVDA", "5m", 0)]
READY = "() => !!((window.lastBars||[]).length > 60 && window.jhToggleIndicator && window.INDS && window.OSC && window.JHIndYoY)"
# every line is counted through the chart class: its points and its last date
SPY = """() => { if (window.__sw) return true; const S = window.__sw = {rows: [], errs: []}; window.addEventListener('error', e => S.errs.push(String(e.message).slice(0, 120)));
  const any = document.querySelector('.osc-host'); if (!any || !any.__jhChart) return false; const P = Object.getPrototypeOf(any.__jhChart);
  ['addLineSeries', 'addHistogramSeries', 'addAreaSeries', 'addBaselineSeries', 'addCandlestickSeries', 'addBarSeries'].forEach(k => { const f = P[k]; if (!f) return; P[k] = function () { const s = f.apply(this, arguments), c = this, row = {c, k, n: 0, last: 0, flat: true, marks: 0, price: 0}; S.rows.push(row);
    const sd = s.setData; s.setData = function (d) { let v0 = null; row.n = 0; row.flat = true; (d || []).forEach(p => { const v = p.value != null ? p.value : p.close; if (v == null || !isFinite(v)) { if (v != null) row.bad = 1; return; } row.n++; row.last = p.time; if (v0 === null) v0 = v; else if (v !== v0) row.flat = false; }); return sd.apply(this, arguments); };
    const sm = s.setMarkers; if (sm) s.setMarkers = function (m) { row.marks = (m || []).length; return sm.apply(this, arguments); };
    const pl = s.createPriceLine; if (pl) s.createPriceLine = function () { row.price++; return pl.apply(this, arguments); }; return s; }; });
  return true; }"""
BARS = """() => { const B = window.lastBars, h = {}; B.slice(-400).forEach(b => { const k = new Date(b.time * 1000).toISOString().slice(11, 16); h[k] = (h[k] || 0) + 1; });
  const gap = B.slice(-60).map((b, i, a) => i ? b.time - a[i - 1].time : 0).sort((x, y) => x - y)[30];
  return {n: B.length, first: new Date(B[0].time * 1000).toISOString(), last: new Date(B[B.length - 1].time * 1000).toISOString(), stamps: Object.entries(h).sort((a, b) => b[1] - a[1]).slice(0, 4), gap, vol: B.filter(b => b.volume > 0).length, tf: window.jhTf || ''}; }"""
WIN = """(ids) => ids.map(i => { const o = document.querySelector(".osc[data-oid='" + i + "']"); if (!o) return {i, none: 1}; const ch = o.querySelector('.osc-host').__jhChart, v = o.querySelector('.osc-v'), B = window.lastBars;
  const R = window.__sw.rows.filter(q => q.c === ch), M = R.filter(q => q.n > 1 && !q.flat), n = Math.max(0, ...M.map(q => q.n)), last = Math.max(0, ...M.map(q => +q.last || 0));
  return {i, n, lines: M.length, bad: R.some(q => q.bad), behind: last ? Math.round((B[B.length - 1].time - last) / 86400) : null, words: (v ? v.textContent : '').replace(/[-+]?[0-9.,]+/g, '#').slice(0, 90)}; })"""
OVER = """async (i) => { const S = window.__sw, e0 = S.errs.length, t = performance.now(); S.rows = []; if (i) window.jhToggleIndicator(i, true); else window.paint(window.lastBars); await new Promise(f => setTimeout(f, 400));
  const B = window.lastBars, M = S.rows.filter(q => q.n > 0), sum = {lines: M.length, pts: M.reduce((a, q) => a + q.n, 0), marks: M.reduce((a, q) => a + q.marks, 0), price: S.rows.reduce((a, q) => a + q.price, 0), bad: S.rows.some(q => q.bad), ahead: Math.round((Math.max(0, ...M.map(q => +q.last || 0)) - B[B.length - 1].time) / 86400), ms: Math.round(performance.now() - t - 400), er: S.errs.slice(e0)}; if (i) window.jhToggleIndicator(i, false); return sum; }"""

with report("ops_19980_indicator_sweep") as r:
    with p8040.ensure_playwright(r.log)() as pw:
        br = p8040.launch(pw, r.log)
        for sym, tf, full in CASES:
            ctx = br.new_context(viewport={"width": 1440, "height": 1000})
            ctx.add_cookies([DOOR.cookie()])
            ctx.route("**/*", DOOR.as_the_app())
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:140]))
            page.goto("https://justhodl.ai/chart.html?s=%s&tf=%s" % (sym, tf), wait_until="domcontentloaded", timeout=90000)
            for _ in range(45):
                if p8040.safe_eval(page, READY) is True:
                    break
                page.wait_for_timeout(2000)
            page.wait_for_timeout(4000)
            page.evaluate("() => { OSC.forEach(o => { if (o.externalPane !== true) o.on = 0; }); INDS.forEach(i => { i.on = 0; }); window.jhToggleIndicator('rsi', true); }")
            page.wait_for_timeout(1500)
            r.log("CASE %s %s spy %s bars %s" % (sym, tf, p8040.safe_eval(page, SPY), p8040.safe_eval(page, BARS)))
            page.evaluate("() => window.jhToggleIndicator('rsi', false)")
            lists = page.evaluate("() => [INDS.map(i => i.id), OSC.filter(o => o.externalPane !== true).map(o => [o.id, o.k || ''])]")
            base, out = None, []
            for i in [None] + lists[0]:
                try:
                    q = page.evaluate(OVER, i)
                except Exception as e:  # noqa: BLE001
                    out.append("%s FAILED %s" % (i, str(e)[:100]))
                    continue
                if i is None:
                    base = q
                    r.log("without any: %s" % q)
                    continue
                out.append("%s %+dl %+dp %+dm %+dh%s%s%s %dms" % (i, q["lines"] - base["lines"], q["pts"] - base["pts"], q["marks"] - base["marks"], q["price"] - base["price"], " ahead %d" % q["ahead"] if q["ahead"] else "", " BADNUMBER" if q["bad"] else "", " ERR " + "; ".join(q["er"]) if q["er"] else "", q["ms"]))
            r.log("overlays (lines, points, marks, levels): " + " | ".join(out))
            ids = [i for i, k in lists[1] if full or k not in ("spxb", "khal")]
            bad = []
            for a in range(0, len(ids), 6):
                part = ids[a:a + 6]
                try:
                    took = page.evaluate("(p) => { window.__sw.rows = []; OSC.forEach(o => { if (o.externalPane !== true) o.on = 0; }); p.forEach(i => { const o = OSC.find(x => x.id === i); o.on = 1; o.hide = false; }); const t = performance.now(); window.paint(window.lastBars); return Math.round(performance.now() - t); }", part)
                    page.wait_for_timeout(900)
                    got = page.evaluate(WIN, part)
                    if any(g.get("none") or g["n"] < 20 for g in got):
                        page.wait_for_timeout(7000)
                        got = page.evaluate(WIN, part)
                    for g in got:
                        if g.get("none"):
                            bad.append(g["i"] + " NO WINDOW")
                        elif full or g["n"] < 20 or g["bad"] or (g["behind"] or 0) > 10 or re.search("loading|could not|unavail|no overlap|stopped|ends ", g["words"], re.I):
                            bad.append("%s n%d l%d behind %s%s %s" % (g["i"], g["n"], g["lines"], g["behind"], " BADNUMBER" if g["bad"] else "", g["words"] if g["n"] < 20 or not full else ""))
                    if took > 1200:
                        bad.append("SLOW %dms: %s" % (took, ",".join(part)))
                except Exception as e:  # noqa: BLE001
                    bad.append("FAILED %s: %s" % (",".join(part), str(e)[:160]))
            r.log("windows looked at %d: %s" % (len(ids), " | ".join(bad) or "all drawn"))
            r.log("page errors: " + (" | ".join(sorted(set(errs)))[:600] or "none"))
            ctx.close()
        br.close()
