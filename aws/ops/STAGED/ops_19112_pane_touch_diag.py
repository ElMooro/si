"""ops 19112 - diagnosis, read only: why a finger drag on an indicator window's numbers does nothing on a phone (ops 19111). Was: live proof of stretching indicator windows by their numbers (Khalid 2026-12-28 18:50 UTC "I should be able to make
indicators fit by expanding them and contracting them in side numbers"; jh-chart-indyoy 1.5.0): a real mouse drag on RSI's numbers
stretches it, a repaint keeps it, a double-click fits it again; on a phone a finger drag and a double tap do the same; Blood Indicator
in its year-change view fits below zero. Screenshots in SHOT blocks. Changes nothing."""
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
from ops_report import report  # noqa: E402
import door_browser as DOOR  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
safe_eval = p8040.safe_eval

NAME = "ops_19112_pane_touch_diag"
BASE = "https://justhodl.ai"
with report(NAME) as r:
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        ctx = br.new_context(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True, device_scale_factor=2)
        ctx.add_cookies([DOOR.cookie()])
        ctx.route("**/*", DOOR.as_the_app())
        page = ctx.new_page()
        page.goto("%s/chart.html?s=%%5EGSPC&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
        for _ in range(60):
            if safe_eval(page, "() => !!((window.lastBars||[]).length > 100 && window.JHIndYoY && window.JHIndYoY.scale)") is True:
                break
            page.wait_for_timeout(1000)
        safe_eval(page, "() => { window.jhToggleIndicator('rsi', true); return 1; }")
        page.wait_for_timeout(3000)
        info = page.evaluate("""() => { const p = document.querySelector('#oscwrap .osc[data-oid="rsi"]'); if (!p) return {none: 1};
          const el = p.querySelector('[data-jhps]'); const r = el.getBoundingClientRect(); const x = r.right - 22, y = r.top + r.height * 0.45;
          const top = document.elementFromPoint(x, y); const path = []; let n = top; while (n && path.length < 8) { path.push((n.tagName || '') + (n.id ? '#' + n.id : '') + (n.className && typeof n.className === 'string' ? '.' + n.className.split(' ').join('.') : '')); n = n.parentElement; }
          window.__tt = []; ['touchstart', 'touchmove', 'touchend', 'pointerdown', 'mousedown'].forEach(t => document.addEventListener(t, e => window.__tt.push(t + ':' + (e.target.tagName || '') + ':' + e.defaultPrevented), true));
          const tds = [...el.querySelectorAll('td')].map(td => Math.round(td.getBoundingClientRect().width)); return {x, y, rect: [r.left, r.top, r.right, r.bottom], inside: el.contains(top), path, tds, last: el.querySelector('td:last-child') ? Math.round(el.querySelector('td:last-child').getBoundingClientRect().width) : null,
          vw: innerWidth, ta: getComputedStyle(top).touchAction}; }""")
        r.log("info %s" % json.dumps(info))
        cdp = ctx.new_cdp_session(page)
        x, y0 = info["x"], info["y"]
        cdp.send("Input.dispatchTouchEvent", {"type": "touchStart", "touchPoints": [{"x": x, "y": y0}]})
        for k in range(1, 9):
            cdp.send("Input.dispatchTouchEvent", {"type": "touchMove", "touchPoints": [{"x": x, "y": y0 + k * 9}]})
            page.wait_for_timeout(30)
        cdp.send("Input.dispatchTouchEvent", {"type": "touchEnd", "touchPoints": []})
        page.wait_for_timeout(500)
        r.log("events %s" % json.dumps(page.evaluate("() => window.__tt.slice(0, 30)")))
        r.log("scale %s" % json.dumps(page.evaluate("() => window.JHIndYoY.scale('rsi')")))
        br.close()
    r.ok("diagnosis written")
