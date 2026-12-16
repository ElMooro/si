"""ops 8111 - where the two remaining stalls on BTCUSD 1h come from (Khalid, Dec 16 14:17 UTC: "4 hour chart is extremely slow to move").

ops 8108 rerun after 5e676314: no more full repaints on live ticks (new frames 0 on every time frame), 4h longest task 152 ms,
but 1h (17,519 bars) still had a 1,616 ms and an 823 ms task in 20 s of drag + wheel. This samples the JS profiler over the same
session on 1h (and 4h for contrast) and lists the functions holding the time, self and inclusive, with file and line. Read-only.
"""
import importlib.util
import sys
import time
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8098", str(ROOT / "aws/ops/STAGED/ops_8098_timeframe_speed_proof.py"))
_t = importlib.util.spec_from_file_location("p8108", str(ROOT / "aws/ops/STAGED/ops_8108_smooth_pan_proof.py"))
NAME = "ops_8111_btc_1h_pan_profile"
LT_JS = """() => { window.__lt2 = []; try { new PerformanceObserver(l => l.getEntries().forEach(e => window.__lt2.push([Math.round(e.startTime), Math.round(e.duration)]))).observe({type: 'longtask', buffered: false}); } catch (e) {} return true; }"""


def short(url):
    u = (url or "").split("?")[0]
    return u.rsplit("/", 1)[-1] or "(native)"


def analyse(prof, top=18):
    nodes = {n["id"]: n for n in prof["nodes"]}
    parent = {}
    for n in prof["nodes"]:
        for c in n.get("children", []) or []:
            parent[c] = n["id"]
    selft = defaultdict(float)
    for sid, dt in zip(prof.get("samples", []), prof.get("timeDeltas", [])):
        selft[sid] += dt / 1000.0
    by_self, by_incl = defaultdict(float), defaultdict(float)
    for nid, ms in selft.items():
        cf = nodes[nid]["callFrame"]
        by_self["%s %s:%d" % (cf["functionName"] or "(anon)", short(cf["url"]), cf["lineNumber"] + 1)] += ms
        seen, cur = set(), nid
        while cur is not None:
            cf = nodes[cur]["callFrame"]
            key = "%s %s:%d" % (cf["functionName"] or "(anon)", short(cf["url"]), cf["lineNumber"] + 1)
            if key not in seen and cf["url"]:
                by_incl[key] += ms
                seen.add(key)
            cur = parent.get(cur)
    return (sorted(by_self.items(), key=lambda x: -x[1])[:top], sorted(by_incl.items(), key=lambda x: -x[1])[:top])


with report(NAME) as r:
    src = Path(_s.origin).read_text().split("\nwith report(NAME)")[0]
    g = {"__file__": _s.origin}
    exec(compile(src, _s.origin, "exec"), g)
    t = Path(_t.origin).read_text().split("\nwith report(NAME)")[0]
    exec(compile(t, _t.origin, "exec"), g)
    p8040, load_tf, open_chart, session = g["p8040"], g["load_tf"], g["open_chart"], g["session"]
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        ctx = br.new_context(viewport={"width": 1600, "height": 900})
        page = ctx.new_page()
        r.log("opened: %s" % open_chart(page, "BTCUSD"))
        cdp = ctx.new_cdp_session(page)
        cdp.send("Profiler.enable")
        cdp.send("Profiler.setSamplingInterval", {"interval": 250})
        page.evaluate(g["LT_JS"])
        page.evaluate(LT_JS)
        for tf in ("1h", "4h", "1h"):
            r.section("BTCUSD %s" % tf)
            res = load_tf(page, tf)
            page.wait_for_timeout(2500)
            page.evaluate("() => { window.__lt2.length = 0; }")
            cdp.send("Profiler.start")
            m = session(page)
            prof = cdp.send("Profiler.stop")["profile"]
            r.log("n=%s first=%s: %s" % (res.get("n"), res.get("first"), m))
            r.log("long tasks [start ms, ms]: %s" % page.evaluate("() => window.__lt2.filter(x => x[1] > 100).slice(0, 20)"))
            s, inc = analyse(prof)
            r.log("self time, top: " + " | ".join("%s %.0f" % (k, v) for k, v in s))
            r.log("inclusive, top: " + " | ".join("%s %.0f" % (k, v) for k, v in inc))
        ctx.close()
        br.close()
    r.ok("profile done")
