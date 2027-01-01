"""ops 10791 - read-only, second weighing after the section-number fix (c98b791b1): Khalid, 2027-01-01 02:00 UTC, "My system is very slow and isnt loading", and 18:39 UTC "Keep working on
improving my system, my desktop app and my mobile app". The Windows app's own test showed the chart tab holding 1.1 to 2.4 GB.
This opens the chart and two heavy pages once each in Chromium, as the app does (the door cookie, no sign-in), with the processor
slowed four times to stand in for a modest laptop, and measures: time to the first candles, memory held, page nodes, what the
page downloaded (largest files), which scripts hold the memory (a sampling heap profile) and what keeps the processor busy while
nobody touches it (a 20 second processor profile). Prints only site file names and numbers. Changes nothing; no search is typed.
"""
import collections
import json
import subprocess
import sys
import time
from pathlib import Path
from urllib.parse import urlparse

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws/ops/checks"), str(ROOT / "aws/ops"), str(ROOT / "aws/shared")]
import door_browser as door  # noqa: E402
from ops_report import report  # noqa: E402

STUB = "window.JustHodlAuth={init:async()=>{},getUser:()=>({id:'check'}),getAccessToken:async()=>'check',onChange(){},openSignIn(){}};"
PAGES = [
    ("chart", "https://justhodl.ai/chart.html#s=SPY&tf=1d&k=candles&m=price&th=d",
     "(function(){var C=window.jhDrawCore;try{var b=C&&C.bars&&C.bars();return !!(b&&b.length>=50)}catch(e){return false}})()"),
    ("engines", "https://justhodl.ai/engines.html", "load"),
    ("market-map", "https://justhodl.ai/market-map.html", "load"),
]


def short(u):
    p = urlparse(u)
    host = p.netloc.replace("justhodl-dashboard-live.s3.amazonaws.com", "s3").replace("justhodl.ai", "")
    return (host + p.path)[:70] or "(page)"


def by_url_heap(node, acc, stack_url=""):
    cf = node.get("callFrame", {})
    url = short(cf.get("url", "")) if cf.get("url") else stack_url
    acc[url or "(native)"] += node.get("selfSize", 0)
    for ch in node.get("children", []):
        by_url_heap(ch, acc, url)


def main():
    door.mask()
    for a in (["-m", "pip", "install", "-q", "playwright"], ["-m", "playwright", "install", "--with-deps", "chromium"]):
        subprocess.run([sys.executable, *a], check=True, stdout=subprocess.DEVNULL)
    from playwright.sync_api import sync_playwright
    with report("ops_10791_app_pages_weight_after") as rep, sync_playwright() as p:
        br = p.chromium.launch(args=["--enable-precise-memory-info"])
        for name, url, ready in PAGES:
            rep.section(name)
            c = br.new_context(viewport={"width": 1366, "height": 768})
            c.add_cookies([door.cookie(), {**door.cookie(), "name": "__Secure-jh_app", "value": door.APP}])
            c.route("**/*", door.as_the_app())
            c.route("**/auth.js*", lambda r: r.fulfill(status=200, content_type="text/javascript", body=STUB))
            g = c.new_page()
            errs = []
            g.on("pageerror", lambda e: errs.append(str(e)[:120]))
            cdp = c.new_cdp_session(g)
            cdp.send("Emulation.setCPUThrottlingRate", {"rate": 4})
            cdp.send("Performance.enable")
            cdp.send("HeapProfiler.enable")
            cdp.send("HeapProfiler.startSampling", {"samplingInterval": 65536})
            t0 = time.time()
            t_dom = t_ready = None
            try:
                g.goto(url, wait_until="domcontentloaded", timeout=90000)
                t_dom = time.time() - t0
                if ready == "load":
                    g.wait_for_load_state("load", timeout=120000)
                else:
                    g.wait_for_function(ready, timeout=120000, polling=500)
                t_ready = time.time() - t0
            except Exception as e:  # noqa: BLE001
                rep.warn("%s did not become ready: %s" % (name, str(e)[:120]))
            g.wait_for_timeout(15000)
            fixed = g.evaluate("[].some.call(document.scripts,function(s){return /jh-sections/.test(s.src)})")
            rep.log("%s loads jh-sections: %s" % (name, fixed))
            m1 = {x["name"]: x["value"] for x in cdp.send("Performance.getMetrics")["metrics"]}
            # what keeps the processor busy with nobody touching the page
            cdp.send("Profiler.enable")
            cdp.send("Profiler.start")
            g.wait_for_timeout(20000)
            prof = cdp.send("Profiler.stop")["profile"]
            m2 = {x["name"]: x["value"] for x in cdp.send("Performance.getMetrics")["metrics"]}
            heap = cdp.send("HeapProfiler.stopSampling")["profile"]
            res = g.evaluate("performance.getEntriesByType('resource').map(function(r){return [r.name,r.transferSize||0,r.decodedBodySize||0,r.initiatorType,Math.round(r.duration)]})")
            counts = g.evaluate("({scripts:document.scripts.length,iframes:document.querySelectorAll('iframe').length,canvases:document.querySelectorAll('canvas').length,intervals:0})")
            rep.kv(page=name, dom_s=round(t_dom, 1) if t_dom else None, ready_s=round(t_ready, 1) if t_ready else None,
                   heap_mb=round(m2.get("JSHeapUsedSize", 0) / 1e6), heap_total_mb=round(m2.get("JSHeapTotalSize", 0) / 1e6),
                   nodes=int(m2.get("Nodes", 0)), listeners=int(m2.get("JSEventListeners", 0)), docs=int(m2.get("Documents", 0)),
                   frames=int(m2.get("Frames", 0)), idle_busy_pct=round(100 * (m2.get("TaskDuration", 0) - m1.get("TaskDuration", 0)) / 20 / 4, 1),
                   idle_layouts=int(m2.get("LayoutCount", 0) - m1.get("LayoutCount", 0)), idle_paints=int(m2.get("RecalcStyleCount", 0) - m1.get("RecalcStyleCount", 0)),
                   files=len(res), dl_mb=round(sum(r[1] for r in res) / 1e6, 1), unpacked_mb=round(sum(r[2] for r in res) / 1e6, 1), errors=len(errs), **counts)
            big = sorted(res, key=lambda r: -r[2])[:15]
            rep.log("%s largest files (unpacked KB, downloaded KB, ms): %s" % (name, "; ".join("%s %d/%d %dms" % (short(r[0]), r[2] // 1000, r[1] // 1000, r[4]) for r in big)))
            acc = collections.Counter()
            by_url_heap(heap["head"], acc)
            rep.log("%s memory held by script (MB, sampled): %s" % (name, "; ".join("%s %.1f" % (u, v / 1e6) for u, v in acc.most_common(15))))
            # processor profile: self time by script while idle
            nodes = {n["id"]: n for n in prof["nodes"]}
            self_t = collections.Counter()
            dt = prof.get("timeDeltas", [])
            for sid, d in zip(prof.get("samples", []), dt):
                n = nodes.get(sid, {})
                cf = n.get("callFrame", {})
                key = (short(cf.get("url", "")) if cf.get("url") else "") + " " + (cf.get("functionName") or "(anon)")
                if cf.get("functionName") in ("(idle)", "(program)", "(garbage collector)"):
                    key = cf["functionName"]
                self_t[key] += d
            tot = sum(self_t.values()) or 1
            rep.log("%s idle processor time by function (%%): %s" % (name, "; ".join("%s %.1f" % (k.strip(), 100 * v / tot) for k, v in self_t.most_common(14))))
            if errs:
                rep.log("%s script errors: %s" % (name, " | ".join(errs[:4])))
            c.close()
        br.close()


main()
