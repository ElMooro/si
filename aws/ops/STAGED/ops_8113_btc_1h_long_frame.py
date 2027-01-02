"""ops 8113 - which script makes the one remaining ~1 s stall while panning Bitcoin 1h on the main chart.

ops 8112 (engine smooth=20261216c): BTCUSD 4h, 12h and 1d had no task over 50 ms in 20 s of drag + wheel; 1h (17,518 bars) had one
1,064 ms task, with no repaint. This runs 3 x 20 s sessions on 1h and records Chrome's long-animation-frame entries over 250 ms
with their script attribution (file, function, invoker), the visible bar count and the JS heap at that moment. Read-only.
"""
import importlib.util
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8098", str(ROOT / "aws/ops/STAGED/ops_8098_timeframe_speed_proof.py"))
_t = importlib.util.spec_from_file_location("p8108", str(ROOT / "aws/ops/STAGED/ops_8108_smooth_pan_proof.py"))
NAME = "ops_8113_btc_1h_long_frame"
LOAF_JS = """() => { window.__loaf = []; try { new PerformanceObserver(l => l.getEntries().forEach(e => { if (e.duration < 250) return;
  let vis = null; try { const r = mainChart.timeScale().getVisibleLogicalRange(); vis = r ? Math.round(r.to - r.from) : null; } catch (x) {}
  window.__loaf.push({t: Math.round(e.startTime), ms: Math.round(e.duration), block: Math.round(e.blockingDuration || 0), render: Math.round((e.renderStart ? (e.startTime + e.duration - e.renderStart) : 0)),
    style: Math.round(e.styleAndLayoutStart ? (e.startTime + e.duration - e.styleAndLayoutStart) : 0), vis: vis,
    heap: performance.memory ? Math.round(performance.memory.usedJSHeapSize / 1048576) : null,
    scripts: (e.scripts || []).map(s => ({ms: Math.round(s.duration), fn: s.sourceFunctionName, url: String(s.sourceURL || '').split('?')[0].split('/').pop(), ch: s.sourceCharPosition, inv: s.invoker, type: s.invokerType, forced: Math.round(s.forcedStyleAndLayoutDuration || 0)}))}); })).observe({type: 'long-animation-frame', buffered: false}); return true; } catch (e) { return String(e); } }"""

with report(NAME) as r:
    sp = None
    g = {"__file__": _s.origin}
    exec(compile(Path(_s.origin).read_text().split("\nwith report(NAME)")[0], _s.origin, "exec"), g)
    exec(compile(Path(_t.origin).read_text().split("\nwith report(NAME)")[0], _t.origin, "exec"), g)
    p8040 = g["p8040"]
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        ctx = br.new_context(viewport={"width": 1600, "height": 900})
        page = ctx.new_page()
        r.log("opened: %s" % g["open_chart"](page, "BTCUSD"))
        r.log("observer: %s" % page.evaluate(LOAF_JS))
        page.evaluate(g["LT_JS"])
        for k, tf in enumerate(("1h", "4h", "1h", "1h")):
            res = g["load_tf"](page, tf)
            page.wait_for_timeout(2000)
            page.evaluate("() => { window.__loaf.length = 0; }")
            m = g["session"](page)
            loaf = page.evaluate("() => window.__loaf.slice(0, 12)")
            r.section("session %d: BTCUSD %s n=%s" % (k + 1, tf, res.get("n")))
            r.log("pan: %s" % m)
            for e in loaf:
                r.log("long frame: %s" % json.dumps(e)[:1400])
        ctx.close()
        br.close()
    r.ok("done")
