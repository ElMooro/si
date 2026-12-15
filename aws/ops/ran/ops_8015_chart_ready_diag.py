"""ops 8015 - read-only diagnosis: why chart.html was "not ready" in ops 8014 (Chart patterns 3.1.0 proof).

Opens justhodl.ai/chart.html?s=SPY, records page errors, console errors, failed requests and the readiness
values (jhToggleIndicator, jhChartPatterns, lastBars, jhActive) every 5 s for 90 s, with a picture. Read-only.
"""
import base64
import json
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

BASE = "https://justhodl.ai"
NAME = "ops_8015_chart_ready_diag"


def main():
    with report(NAME) as r:
        r.heading("chart.html readiness after Chart patterns 3.1.0")
        try:
            import playwright  # noqa: F401
        except Exception:  # noqa: BLE001
            subprocess.run([sys.executable, "-m", "pip", "install", "-q", "playwright"], check=True)
        from playwright.sync_api import sync_playwright
        with sync_playwright() as p:
            try:
                br = p.chromium.launch(channel="chrome", headless=True)
            except Exception:  # noqa: BLE001
                subprocess.run([sys.executable, "-m", "playwright", "install", "chromium", "--with-deps"], check=False)
                br = p.chromium.launch(headless=True)
            ctx = br.new_context(viewport={"width": 1440, "height": 900})
            page = ctx.new_page()
            errs, cons, bad = [], [], []
            page.on("pageerror", lambda e: errs.append(str(e)[:300]))
            page.on("console", lambda m: cons.append(("%s: %s" % (m.type, m.text))[:300]) if m.type in ("error", "warning") else None)
            page.on("requestfailed", lambda q: bad.append(q.url[:200]))
            page.on("response", lambda s: bad.append("%d %s" % (s.status, s.url[:200])) if s.status >= 400 else None)
            page.goto("%s/chart.html?s=SPY&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for k in range(18):
                page.wait_for_timeout(5000)
                st = page.evaluate("""() => ({toggle: typeof window.jhToggleIndicator, pats: typeof window.jhChartPatterns,
                    ver: (function(){ try { return window.jhChartPatterns ? window.jhChartPatterns([]).version : null } catch (e) { return String(e) } })(),
                    bars: (window.lastBars || []).length, active: String(window.jhActive || ''),
                    scripts: [...document.scripts].map(s => s.src).filter(s => /pattern|chart-engine/.test(s))})""")
                r.log("t+%ds %s" % ((k + 1) * 5, json.dumps(st)))
            r.kv(page_errors=errs[:15], console=cons[:20], bad_requests=bad[:20])
            img = page.screenshot(type="jpeg", quality=60)
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT chart %d bytes" % len(img))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
            br.close()
        r.ok("diagnosis recorded")


if __name__ == "__main__":
    main()
