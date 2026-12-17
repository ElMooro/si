"""ops 8121 - live check of jh-chart-railkit 1.0.2 on the main chart: the flyout's bottom-row marker is now a pin icon (the star
beside it stays the Khalid menu's), and a group button shows the last tool picked from anywhere (rail, quick row or code).
Desktop 1440x900, throwaway browser storage only.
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

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
BASE = "https://justhodl.ai"
NAME = "ops_8121_main_chart_railkit_last"
safe_eval = p8040.safe_eval
FLY = """() => { const f = document.getElementById('fly'); if (!f || !/\\bon\\b/.test(f.className)) return {open: false};
  const b = Array.from(f.querySelectorAll('button[data-t]'));
  return {open: true, items: b.length, pins: f.querySelectorAll('[data-star] svg').length, starText: f.querySelectorAll('[data-star]').length && Array.from(f.querySelectorAll('[data-star]')).some(x => /\u2605/.test(x.textContent)),
    khalid: f.querySelectorAll('.jhk-star').length}; }"""

with report(NAME) as r:
    shots, problems = {}, []
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        page = br.new_context(viewport={"width": 1440, "height": 900}).new_page()
        live, t0 = False, time.time()
        while time.time() - t0 < 14 * 60:
            page.goto("%s/chart.html?s=SPY&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for _ in range(60):
                if safe_eval(page, "() => !!((window.lastBars||[]).length && document.querySelector('#rail [data-g] svg'))") is True:
                    break
                page.wait_for_timeout(1000)
            page.wait_for_timeout(2500)
            v = safe_eval(page, "() => window.JHChartRailkit && window.JHChartRailkit.VERSION")
            if v == "1.0.2":
                live = True
                break
            r.log("railkit %s, waiting for 1.0.2 (%ds)" % (v, time.time() - t0))
            page.wait_for_timeout(45000)
        r.kv(live=live)
        if not live:
            problems.append("railkit 1.0.2 not live")
        else:
            safe_eval(page, "() => { window.jhSetTool('ray'); window.jhSetTool('cursor'); }")
            page.wait_for_timeout(800)
            tr = safe_eval(page, "() => document.querySelector('#rail [data-g=tr]').dataset.rk")
            r.log("Trend group shows after ray then cursor: %s" % tr)
            if tr != "ray": problems.append("trend group shows %s, expected ray" % tr)
            page.mouse.move(720, 420)
            page.wait_for_timeout(600)
            rb = safe_eval(page, "() => { const b = document.querySelector('#rail [data-g=ms]').getBoundingClientRect(); return [b.left + b.width / 2, b.top + b.height / 2]; }")
            page.mouse.move(rb[0], rb[1])
            page.wait_for_timeout(1200)
            fl = safe_eval(page, FLY)
            r.log("Measure flyout: %s" % json.dumps(fl))
            shots["desktop-flyout-pin"] = page.screenshot(type="jpeg", quality=62)
            if not (isinstance(fl, dict) and fl.get("open") and fl["pins"] == fl["items"] and not fl["starText"]):
                problems.append("flyout pins: %s" % fl)
        br.close()

    for name, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (name, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.kv(problems=len(problems))
    for p_ in problems:
        r.log("PROBLEM: " + p_)
    if problems:
        r.fail("%d problems" % len(problems))
    else:
        r.ok("pin icons and last-picked tool live on the main chart")
