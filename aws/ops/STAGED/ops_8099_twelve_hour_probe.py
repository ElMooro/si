"""ops 8099 - read-only probe: why the main chart's 12h view stayed on the previous view in ops 8098.

Times the data proxy's 12h answers from here, then in the live chart: the engine's own loader for 12h (window.jhKlines), the
browser's fetch of the same proxy address, and every request and console message while the 12h view loads. Read-only.
"""
import importlib.util
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8093", str(ROOT / "aws/ops/STAGED/ops_8093_timeframe_history_probe.py"))
p = importlib.util.module_from_spec(_s)
_s.loader.exec_module(p)
p8040 = p.p8040
NAME = "ops_8099_twelve_hour_probe"
U12 = "/ohlc?ticker=SPY&span=hour&mult=12&days=2000"

with report(NAME) as r:
    r.section("1. data proxy from here")
    for path in [U12, U12, "/ohlc?ticker=TSLA&span=hour&mult=12&days=2000"]:
        t0 = time.time()
        st, raw = p.fetch(p.PROXY + path)
        r.log("%s -> %s in %.1f s: %s" % (path, st, time.time() - t0, p.bars_summary(raw) if st == 200 else raw[:160]))
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        page = br.new_context(viewport={"width": 1440, "height": 900}).new_page()
        seen = []
        page.on("console", lambda m: seen.append("console %s: %s" % (m.type, m.text[:200])) if m.type in ("error", "warning") else None)
        page.on("pageerror", lambda e: seen.append("pageerror: %s" % str(e)[:200]))
        page.on("requestfailed", lambda q: seen.append("failed: %s %s" % (q.url[:160], q.failure)))
        page.on("response", lambda s: seen.append("response %s %s" % (s.status, s.url[:160])) if ("/ohlc" in s.url or "yf-ohlc" in s.url or "/series" in s.url or "klines" in s.url) else None)
        page.goto("%s/chart.html?s=SPY&nocache=%d" % (p.BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
        for _ in range(60):
            if p8040.safe_eval(page, "() => !!(window.jhSetTf && (window.lastBars||[]).length)") is True:
                break
            page.wait_for_timeout(1000)
        r.section("2. in the chart: the browser's own fetch, then the engine's loader")
        r.log(json.dumps(p8040.safe_eval(page, """async (u) => { const t0 = performance.now(); try { const x = await fetch(u, {cache: 'no-store'}); const j = await x.json();
            return {status: x.status, ms: Math.round(performance.now() - t0), n: (j.bars || []).length, src: j.source}; } catch (e) { return {error: String(e), ms: Math.round(performance.now() - t0)}; } }""", p.PROXY + U12)))
        r.log(json.dumps(p8040.safe_eval(page, """async () => { const t0 = performance.now(); try { const d = await window.jhKlines('SPY', '12h');
            return {ms: Math.round(performance.now() - t0), n: d.length, first: d.length ? d[0].time : null, last: d.length ? d[d.length - 1].time : null}; } catch (e) { return {error: String(e)}; } }""")))
        seen.clear()
        r.section("3. switching the view to 12h, with every request")
        p8040.safe_eval(page, "() => { window.jhSetTf('12h'); return true; }")
        for i in range(60):
            page.wait_for_timeout(1000)
            res = p8040.safe_eval(page, p.READ_JS, "12h")
            if isinstance(res, dict) and (res.get("ev") or {}).get("tf") == "12h":
                r.log("12h shown after %d s: %s" % (i + 1, json.dumps(res)[:300]))
                break
        else:
            r.log("12h not shown after 60 s: %s" % json.dumps(p8040.safe_eval(page, p.READ_JS, "12h"))[:300])
        r.log("tf in the engine: %s" % p8040.safe_eval(page, "() => { try { return document.querySelector('#tfbar .on') ? document.querySelector('#tfbar .on').getAttribute('data-tf') : null; } catch (e) { return String(e); } }"))
        for line in seen[:60]:
            r.log(line)
        br.close()
    r.ok("probe done")
