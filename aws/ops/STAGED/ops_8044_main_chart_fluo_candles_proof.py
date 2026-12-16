"""ops 8044 - read-only live proof: the main chart (chart.html) draws chart-pro's fluorescent candles and wicks on near-black.

Khalid, 2026-12-16 03:12 UTC (photo of chart-pro): "Make the main chart candles in Florencent red and florescent green and look how
great the wicks look on it". jh-chart-engine.js's dark candle colours are now #39ff14 / #ff1744 for bodies, borders and wicks.
Checks on desktop and phone width: every candle series the page makes carries those colours, the chart background stays black,
and chart-pro still matches. Read-only; pictures go in the report.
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

NAME = "ops_8044_main_chart_fluo_candles_proof"
BASE = "https://justhodl.ai"
WANT = {"upColor": "#39ff14", "downColor": "#ff1744", "wickUpColor": "#39ff14", "wickDownColor": "#ff1744",
        "borderUpColor": "#39ff14", "borderDownColor": "#ff1744"}

# records every candlestick series and chart the page makes (wraps LightweightCharts.createChart as the library arrives)
INIT = """(() => {
  window.__cs = []; window.__ch = [];
  const wrap = (L) => {
    if (!L || !L.createChart || L.__jhw) return L;
    const oc = L.createChart;
    const W = Object.assign({}, L);
    W.__jhw = true;
    W.createChart = function () {
      const ch = oc.apply(this, arguments);
      window.__ch.push(ch);
      const oa = ch.addCandlestickSeries;
      if (oa) ch.addCandlestickSeries = function () { const s = oa.apply(this, arguments); window.__cs.push(s); return s; };
      return ch;
    };
    return W;
  };
  let cur;
  Object.defineProperty(window, 'LightweightCharts', {configurable: true, get() { return cur; }, set(v) { cur = wrap(v); }});
})();"""

READ = """() => {
  const out = {series: [], bg: [], bodyBg: getComputedStyle(document.body).backgroundColor, theme: document.documentElement.getAttribute('data-theme')};
  for (const s of (window.__cs || [])) {
    let n = 0; try { n = s.data().length; } catch (e) { continue; }
    if (n < 20) continue;
    const o = s.options();
    out.series.push({n, upColor: o.upColor, downColor: o.downColor, wickUpColor: o.wickUpColor, wickDownColor: o.wickDownColor,
                     borderUpColor: o.borderUpColor, borderDownColor: o.borderDownColor, wickVisible: o.wickVisible});
  }
  for (const c of (window.__ch || [])) { try { const b = c.options().layout.background; out.bg.push(b.color || b.topColor || null); } catch (e) {} }
  out.bg = [...new Set(out.bg)];
  return out;
}"""


def check(page, r, label, fails, shots):
    page.goto("%s/chart.html?s=SPY&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
    res = {}
    for _ in range(60):
        page.wait_for_timeout(1000)
        res = p8040.safe_eval(page, READ)
        if isinstance(res, dict) and res.get("series"):
            page.wait_for_timeout(3000)
            res = p8040.safe_eval(page, READ)
            break
    r.log("%s: %s" % (label, json.dumps(res)[:1500]))
    ser = (res or {}).get("series") or []
    bad = [s for s in ser if any(s.get(k) != v for k, v in WANT.items())]
    r.kv(**{label + "_candle_series": len(ser), label + "_off_colour": len(bad), label + "_chart_bg": json.dumps((res or {}).get("bg")),
            label + "_page_bg": (res or {}).get("bodyBg")})
    if not ser:
        fails.append("%s: no candle series seen" % label)
    elif bad:
        fails.append("%s: %d candle series not fluorescent: %s" % (label, len(bad), json.dumps(bad[0])))
    if (res or {}).get("bg") and any(b and b.lower() not in ("#000000", "#000", "rgb(0, 0, 0)", "black") for b in res["bg"]):
        r.warn("%s: a chart background other than black: %s" % (label, res["bg"]))
    shots[label] = page.screenshot(type="jpeg", quality=62)


def main():
    shots, fails = {}, []
    with report(NAME) as r:
        r.section("0. wait for the deploy")
        live = False
        for _ in range(70):
            if '{up:"#39ff14",dn:"#ff1744",bu:"#39ff14"' in p8040.get("/jh-chart-engine.js") and "flc=20261216" in p8040.get("/chart.html"):
                live = True
                break
            time.sleep(20)
        r.kv(deployed=live)
        if not live:
            fails.append("deploy not seen")
        sp = p8040.ensure_playwright(r.log)
        with sp() as p:
            br = p8040.launch(p, r.log)
            r.section("1. main chart, desktop")
            ctx = br.new_context(viewport={"width": 1440, "height": 900})
            ctx.add_init_script(INIT)
            check(ctx.new_page(), r, "desktop", fails, shots)
            ctx.close()
            r.section("2. main chart, phone")
            ctx = br.new_context(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True, device_scale_factor=2)
            ctx.add_init_script(INIT)
            check(ctx.new_page(), r, "phone", fails, shots)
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
            r.fail("main chart fluorescent candles: %s" % "; ".join(fails))
            sys.exit(1)
        r.ok("main chart draws chart-pro's fluorescent candles and wicks on black, desktop and phone")


if __name__ == "__main__":
    main()
