"""ops 8108 - live proof after commit 5585ec95 (Khalid, Dec 16 14:17 UTC: "4 hour chart is extremely slow to move").

Waits for chart.html to fetch the engine with &smooth=20261216, then on a desktop drags and wheels the chart for 20 s per time frame
(long enough for at least one live price tick) on BTCUSD 4h, 1h, 12h and 1d, with default studies and with the volume studies seen
on his screen, and SPY 4h for contrast. Records time spent in long tasks, the longest one, how often the chart repainted in full,
and whether the first bar still reaches years back. Before (ops 8107, 2 s windows): BTC 4h 3.5 s busy, 19.7 s with volume
studies; 1h 23.7 s / 85 s. Read-only.
"""
import importlib.util
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8098", str(ROOT / "aws/ops/STAGED/ops_8098_timeframe_speed_proof.py"))
NAME = "ops_8108_smooth_pan_proof"
MARK = "&smooth=20261216b"
LT_JS = """() => { window.__lt = []; try { new PerformanceObserver(l => l.getEntries().forEach(e => window.__lt.push(e.duration))).observe({type: 'longtask', buffered: false}); } catch (e) {} return true; }"""
WATCH_JS = """() => { window.__frames = 0; window.__ticks = 0; window.__lastRef = window.lastBars; window.__lastClose = null;
  clearInterval(window.__watchT); window.__watchT = setInterval(() => { const b = window.lastBars; if (b !== window.__lastRef) { window.__frames++; window.__lastRef = b; }
  const c = b && b.length ? b[b.length - 1].close : null; if (window.__lastClose !== null && c !== window.__lastClose) window.__ticks++; window.__lastClose = c; }, 100); return true; }"""


def session(page, seconds=20.0):
    page.evaluate("() => { window.__lt = window.__lt || []; window.__lt.length = 0; }")
    page.evaluate(WATCH_JS)
    t0, k = time.time(), 0
    while time.time() - t0 < seconds:
        page.mouse.move(800, 400)
        page.mouse.down()
        for i in range(20):
            page.mouse.move(800 + (i * 12 if k % 2 else -i * 12), 400)
        page.mouse.up()
        for i in range(4):
            page.mouse.wheel(0, -120 if (k % 2) else 120)
            page.wait_for_timeout(16)
        page.wait_for_timeout(120)
        k += 1
    lt = page.evaluate("() => (window.__lt || []).slice()")
    w = page.evaluate("() => ({frames: window.__frames, ticks: window.__ticks})")
    return {"secs": round(time.time() - t0, 1), "gestures": k, "long_ms": round(sum(lt)), "longest": round(max(lt) if lt else 0),
            "over200": sum(1 for x in lt if x > 200), "new_frames": w.get("frames"), "price_moves": w.get("ticks")}


with report(NAME) as r:
    src = Path(_s.origin).read_text().split("\nwith report(NAME)")[0]
    g = {"__file__": _s.origin}
    exec(compile(src, _s.origin, "exec"), g)
    p, p8040, load_tf, open_chart = g["p"], g["p8040"], g["load_tf"], g["open_chart"]
    r.section("chart.html carries the new engine")
    live = False
    for i in range(40):
        st, body = p.fetch(p.BASE + "/chart.html?cb=%d" % time.time())
        html = body.decode("utf-8", "replace") if isinstance(body, bytes) else str(body)
        if st == 200 and MARK in html:
            live = True
            break
        time.sleep(30)
    r.log("chart.html has %s: %s (after %d checks)" % (MARK, live, i + 1))
    if not live:
        r.fail("new engine not live yet")
    sp = p8040.ensure_playwright(r.log)
    worst = {}
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for label, inds in (("default studies", []), ("with volume studies", ["struct", "hvn", "voltape", "pvwap"])):
            ctx = br.new_context(viewport={"width": 1600, "height": 900})
            page = ctx.new_page()
            for sym, tfs in (("BTCUSD", ("4h", "1h", "12h", "1d")), ("SPY", ("4h",))):
                r.section("%s, %s" % (sym, label))
                r.log("opened: %s" % open_chart(page, sym))
                eng = p8040.safe_eval(page, "() => [...document.scripts].map(s => s.src).find(s => s.includes('jh-chart-engine.js')) || ''")
                r.log("engine smooth layer loaded: %s" % ("smooth=20261216b" in str(eng)))
                for i in inds:
                    r.log("indicator %s on: %s" % (i, p8040.safe_eval(page, "(i) => window.jhToggleIndicator(i, true)", i)))
                page.evaluate(LT_JS)
                for tf in tfs:
                    res = load_tf(page, tf)
                    page.wait_for_timeout(1500)
                    m = session(page)
                    worst[(sym, tf, label)] = m
                    r.log("%s %s n=%s first=%s: %s" % (sym, tf, res.get("n"), res.get("first"), m))
            ctx.close()
        br.close()
    r.section("Summary")
    bad = [k for k, m in worst.items() if k[0] == "BTCUSD" and k[2] == "default studies" and (m["longest"] > 400 or m["long_ms"] > 4000)]
    r.log("busy ms per 20 s: " + ", ".join("%s %s %s=%d (longest %d, new frames %s, price moves %s)" % (k[0], k[1], "vol" if "volume" in k[2] else "def", m["long_ms"], m["longest"], m["new_frames"], m["price_moves"]) for k, m in worst.items()))
    if bad:
        r.fail("still janky: %s" % bad)
    r.ok("proof done")
