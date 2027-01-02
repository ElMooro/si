"""ops 8107 - read-only probe: why the main chart pans and zooms slowly on 4h (Khalid, Dec 16 14:17 UTC: "4 hour chart is extremely slow to move").

Loads BTCUSD and SPY on 4h and 1d on a desktop, drags the chart and turns the mouse wheel the way a person does, and records the
time the page spends in scripts (long tasks) plus a CPU profile of the drag, summed by function. Runs once with the chart's
default studies and once with the volume studies seen on his screen. Read-only.
"""
import importlib.util
import json
import sys
import time
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8098", str(ROOT / "aws/ops/STAGED/ops_8098_timeframe_speed_proof.py"))
NAME = "ops_8107_four_hour_pan_profile"
LT_JS = """() => { window.__lt = []; try { new PerformanceObserver(l => l.getEntries().forEach(e => window.__lt.push(e.duration))).observe({type: 'longtask', buffered: false}); } catch (e) {} return true; }"""


def move(page, cdp):
    page.evaluate("() => { window.__lt = window.__lt || []; window.__lt.length = 0; }")
    cdp.send("Profiler.enable")
    cdp.send("Profiler.setSamplingInterval", {"interval": 200})
    cdp.send("Profiler.start")
    t0 = time.time()
    page.mouse.move(800, 400)
    page.mouse.down()
    for i in range(40):
        page.mouse.move(800 - i * 12, 400)
    page.mouse.up()
    drag = time.time() - t0
    t1 = time.time()
    for i in range(12):
        page.mouse.wheel(0, -120 if i < 6 else 120)
        page.wait_for_timeout(16)
    page.wait_for_timeout(400)
    wheel = time.time() - t1
    prof = cdp.send("Profiler.stop")["profile"]
    lt = page.evaluate("() => (window.__lt || []).slice()")
    by_id = {n["id"]: n for n in prof["nodes"]}
    self = Counter()
    dt = prof.get("timeDeltas") or []
    for sid, d in zip(prof.get("samples") or [], dt):
        n = by_id.get(sid)
        if not n:
            continue
        cf = n["callFrame"]
        key = "%s %s:%s" % (cf.get("functionName") or "(anon)", (cf.get("url") or "").split("/")[-1].split("?")[0], cf.get("lineNumber", 0) + 1)
        self[key] += d / 1000.0
    # inclusive time per function (walk parents)
    parent = {}
    for n in prof["nodes"]:
        for c in n.get("children", []):
            parent[c] = n["id"]
    incl = Counter()
    for sid, d in zip(prof.get("samples") or [], dt):
        seen, cur = set(), sid
        while cur in by_id:
            cf = by_id[cur]["callFrame"]
            key = "%s %s:%s" % (cf.get("functionName") or "(anon)", (cf.get("url") or "").split("/")[-1].split("?")[0], cf.get("lineNumber", 0) + 1)
            if key not in seen and cf.get("url"):
                incl[key] += d / 1000.0
                seen.add(key)
            cur = parent.get(cur)
    return {"drag_s": round(drag, 2), "wheel_s": round(wheel, 2), "long_tasks": len(lt), "long_ms": round(sum(lt)),
            "self": [(k, round(v)) for k, v in self.most_common(14)], "incl": [(k, round(v)) for k, v in incl.most_common(22)]}


with report(NAME) as r:
    src = Path(_s.origin).read_text().split("\nwith report(NAME)")[0]
    g = {"__file__": _s.origin}
    exec(compile(src, _s.origin, "exec"), g)
    p, p8040, load_tf, open_chart = g["p"], g["p8040"], g["load_tf"], g["open_chart"]
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for label, inds in (("default studies", []), ("with volume studies", ["struct", "hvn", "voltape", "pvwap"])):
            ctx = br.new_context(viewport={"width": 1600, "height": 900})
            page = ctx.new_page()
            cdp = ctx.new_cdp_session(page)
            for sym in ("BTCUSD", "SPY"):
                r.section("%s, %s" % (sym, label))
                r.log("opened: %s" % open_chart(page, sym))
                on = p8040.safe_eval(page, "() => (window.__jhOnList = (typeof INDS === 'undefined' ? null : null), true)")
                for i in inds:
                    r.log("indicator %s on: %s" % (i, p8040.safe_eval(page, "(i) => window.jhToggleIndicator(i, true)", i)))
                page.evaluate(LT_JS)
                for tf in ("1d", "4h", "1h", "12h"):
                    res = load_tf(page, tf)
                    page.wait_for_timeout(1500)
                    try:
                        page.evaluate("() => { try { window.jhChart && window.jhChart.timeScale().fitContent(); } catch (e) {} }")
                    except Exception:  # noqa: BLE001
                        pass
                    m = move(page, cdp)
                    r.log("%s %s n=%s: drag %.2f s, wheel %.2f s, long tasks %d = %d ms" % (sym, tf, res.get("n"), m["drag_s"], m["wheel_s"], m["long_tasks"], m["long_ms"]))
                    if tf in ("4h", "1d") and sym == "BTCUSD":
                        r.log("  self ms: " + json.dumps(m["self"]))
                        r.log("  inclusive ms: " + json.dumps(m["incl"]))
            ctx.close()
        br.close()
    r.ok("probe done")
