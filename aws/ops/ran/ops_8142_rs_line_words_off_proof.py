"""ops 8142 - read-only live proof after Khalid asked (Dec 16 21:18 UTC) to remove the "RS Line top" / "RS rolling" words: RS Line marks carry no words, keep their colours; and the RS Line indicator on the main chart (chart.html), desktop and phone width.

Khalid, 2026-12-16 03:51 UTC: "Check rsline and do deep research and see if you can improve it even further ... You might leave tbe old RS
live vs spy rollover and just create a new one call it RS Line". Turns RS Line on through Indicators (TREND REVERSAL), reads the pane:
the line, its markers (amber "RS rolling", red "RS Line top") and the market reading in the value's tooltip; checks the old
"RS line vs SPY (rollover)" is still listed. SPY (market mode: broad market vs S&P 500) and AAPL (stock vs S&P 500, market warnings).
Read-only; pictures go in the report.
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

_spec = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(p8040)

NAME = "ops_8142_rs_line_words_off_proof"
BASE = "https://justhodl.ai"

INIT = """(() => {
  window.__rsl = [];
  const wrap = (L) => {
    if (!L || !L.createChart || L.__jhw) return L;
    const oc = L.createChart;
    const W = Object.assign({}, L);
    W.__jhw = true;
    W.createChart = function () {
      const ch = oc.apply(this, arguments);
      const oa = ch.addLineSeries;
      if (oa) ch.addLineSeries = function (opt) {
        const s = oa.apply(this, arguments);
        if (opt && opt.title === 'RS Line') {
          const rec = {s, marks: []}; window.__rsl.push(rec);
          const om = s.setMarkers; if (om) s.setMarkers = function (m) { rec.marks = (m || []).map(x => ({t: x.time, text: x.text, color: x.color})); return om.apply(this, arguments); };
        }
        return s;
      };
      return ch;
    };
    return W;
  };
  let cur;
  Object.defineProperty(window, 'LightweightCharts', {configurable: true, get() { return cur; }, set(v) { cur = wrap(v); }});
})();"""

TURN_ON = """() => {
  if (document.querySelector(".osc[data-oid='rsl']")) return 'on';
  const b = document.getElementById('btn-ind'); if (!b) return '';
  let t = document.querySelector("#menu [data-tog='rsl']");
  if (!t) { b.click(); t = document.querySelector("#menu [data-tog='rsl']"); }
  if (!t) return '';
  const old = !!document.querySelector("#menu [data-tog='rsline']");
  t.click();
  const m = document.getElementById('menu');
  if (m && m.className.indexOf('on') >= 0 && m.querySelector('[data-tog]')) b.click();
  return 'clicked' + (old ? ' (old RS line row present)' : ' (old row MISSING)');
}"""

READ = """() => {
  const v = document.querySelector(".osc[data-oid='rsl'] .osc-v");
  const recs = (window.__rsl || []).map(r => { let d = []; try { d = r.s.data(); } catch (e) {}
    return {n: d.length, first: d.length ? [d[0].time, d[0].value] : null, last: d.length ? [d[d.length-1].time, d[d.length-1].value] : null, marks: r.marks}; })
    .filter(r => r.n);
  const osc = (window.OSC || []).filter(o => o.id === 'rsl' || o.id === 'rsline').map(o => ({id: o.id, n: o.n, on: !!o.on}));
  return {text: v ? v.textContent : null, title: v ? v.title : null, color: v ? v.style.color : null, recs: recs.slice(-1), osc, active: window.jhActive};
}"""


def check(page, r, label, sym, fails, shots):
    page.goto("%s/chart.html?s=%s&nocache=%d" % (BASE, sym, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
    on = ""
    for _ in range(60):
        page.wait_for_timeout(1500)
        on = p8040.safe_eval(page, TURN_ON) or ""
        if on:
            break
    r.log("%s: turn on -> %s" % (label, on))
    res = {}
    for _ in range(90):
        page.wait_for_timeout(1000)
        res = p8040.safe_eval(page, READ) or {}
        if res.get("title") and "Market on" in res["title"] and res.get("recs"):
            page.wait_for_timeout(2500)
            res = p8040.safe_eval(page, READ) or res
            break
    r.log("%s: %s" % (label, json.dumps(res)[:3000]))
    rec = (res.get("recs") or [{}])[-1]
    marks = rec.get("marks") or []
    r.kv(**{label + "_points": rec.get("n"), label + "_markers": len(marks), label + "_value": res.get("text"),
            label + "_red": sum(1 for m in marks if m.get("color") == "#ff1744"), label + "_amber": sum(1 for m in marks if m.get("color") == "#ffab00"),
            label + "_worded": sum(1 for m in marks if m.get("text"))})
    if any(m.get("text") for m in marks):
        fails.append("%s: RS Line marks still carry words: %s" % (label, sorted(set(m.get("text") for m in marks if m.get("text")))))
    if any(w in (res.get("text") or "") for w in ("RS rolling", "TOP WARNING")):
        fails.append("%s: RS Line readout still carries words: %s" % (label, res.get("text")))
    if not on or "MISSING" in on:
        fails.append("%s: could not turn RS Line on or the old row is gone (%s)" % (label, on))
    if not res.get("title") or "Market on" not in res["title"]:
        fails.append("%s: no market reading in the RS Line tooltip: %s" % (label, (res.get("title") or "")[:200]))
    elif "did not load" in res["title"] or "Not loaded" in res["title"]:
        r.warn("%s: a basket series did not load: %s" % (label, res["title"][-200:]))
    if not rec.get("n") or rec["n"] < 100:
        fails.append("%s: RS Line has %s points" % (label, rec.get("n")))
    if not marks:
        fails.append("%s: no RS Line markers" % label)
    want_who = "Broad market" if sym == "SPY" else sym + " vs S&P 500"
    if want_who not in (res.get("title") or ""):
        fails.append("%s: tooltip does not name %s" % (label, want_who))
    olds = [o for o in res.get("osc") or [] if o["id"] == "rsline"]
    if not olds or olds[0]["n"] != "RS line vs SPY (rollover)":
        fails.append("%s: old RS line entry changed: %s" % (label, olds))
    legs = p8040.safe_eval(page, "Array.prototype.slice.call(document.querySelectorAll('.leg-row[data-kind=pane]')).map(function(n){return (n.textContent||'').trim();})") or []
    r.kv(**{label + "_legend_pane_rows": legs})
    n_rsl = sum(1 for t in legs if "RS Line" in t)
    if n_rsl > 1:
        fails.append("%s: RS Line shows %d times in the legend" % (label, n_rsl))
    shots[label] = page.screenshot(type="jpeg", quality=62)


def main():
    shots, fails = {}, []
    with report(NAME) as r:
        r.section("0. wait for the deploy")
        live = False
        for _ in range(70):
            if 'n:"RS Line"' in p8040.get("/jh-chart-engine.js") and 'shape:"circle",text:""}' in p8040.get("/jh-chart-engine.js") and "rsl=20261216b" in p8040.get("/chart.html"):
                live = True
                break
            time.sleep(20)
        r.kv(deployed=live)
        if not live:
            fails.append("deploy not seen")
        sp = p8040.ensure_playwright(r.log)
        with sp() as p:
            br = p8040.launch(p, r.log)
            for label, vp, sym in (("desktop_spy", dict(viewport={"width": 1440, "height": 900}), "SPY"),
                                   ("desktop_aapl", dict(viewport={"width": 1440, "height": 900}), "AAPL"),
                                   ("phone_spy", dict(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True, device_scale_factor=2), "SPY")):
                r.section(label)
                ctx = br.new_context(**vp)
                ctx.add_init_script(INIT)
                try:
                    check(ctx.new_page(), r, label, sym, fails, shots)
                except Exception as e:  # noqa: BLE001
                    fails.append("%s: %s" % (label, e))
                ctx.close()
            br.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(fails=fails)
        if fails:
            r.fail("RS Line live check: %s" % "; ".join(fails))
            sys.exit(1)
        r.ok("RS Line marks carry no words, show once in the legend and read the market warning on desktop (SPY, AAPL) and phone width")


if __name__ == "__main__":
    main()
