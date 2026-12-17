"""ops 8118 - read-only probe: how the main chart's drawing tools look next to the second chart's (Khalid 2026-12-17 01:23 UTC:
"You added all chart tools to the second chart but you havent add them to the main chart").

Opens chart.html (desktop 1440x900 and a phone), takes a picture as it loads, a picture with the mouse at the left edge, and lists
the left rail's buttons; then the VIP Second chart and chart-pro's own tool bar for the same listing. Pictures inline. Read-only.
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
NAME = "ops_8118_main_chart_tools_probe"
safe_eval = p8040.safe_eval

RAIL = """() => { const box = e => { if (!e) return null; const b = e.getBoundingClientRect(); return [Math.round(b.left), Math.round(b.top), Math.round(b.width), Math.round(b.height)]; };
  const r = document.getElementById('rail'); const q = document.getElementById('jhqb');
  return {ah: document.documentElement.classList.contains('jh-ah'), rail: box(r), railParent: r && r.parentElement ? (r.parentElement.id || r.parentElement.className) : null,
    railVisible: !!(r && r.offsetWidth && getComputedStyle(r).visibility !== 'hidden'),
    buttons: r ? Array.from(r.querySelectorAll('button')).map(b => (b.id || b.dataset.g || '') + ':' + (b.title || b.textContent.trim()).slice(0, 30)) : [],
    quickbar: box(q), quickTools: q ? q.querySelectorAll('button').length : 0, vw: innerWidth}; }"""
PRO = """(W) => { const D = W.document; const box = e => { if (!e) return null; const b = e.getBoundingClientRect(); return [Math.round(b.left), Math.round(b.top), Math.round(b.width), Math.round(b.height)]; };
  const r = D.getElementById('jhdk-rail'), b = D.getElementById('jhdk-bar');
  return {rail: box(r), bar: box(b), buttons: r ? Array.from(r.querySelectorAll('button')).map(x => (x.dataset.g || x.dataset.a || x.id || '') + ':' + (x.title || '').slice(0, 30)) : [],
    tools: W.JHDrawKit ? Object.keys(W.JHDrawKit.TOOLS).length : 0}; }"""


def wait_main(page, sym):
    page.goto("%s/chart.html?s=%s&nocache=%d" % (BASE, sym, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
    for _ in range(90):
        if safe_eval(page, "() => !!((window.lastBars||[]).length && document.getElementById('rail') && document.querySelector('#rail button'))") is True:
            page.wait_for_timeout(2500)
            return True
        page.wait_for_timeout(1000)
    return False


with report(NAME) as r:
    shots = {}
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        ctx = br.new_context(viewport={"width": 1440, "height": 900})
        page = ctx.new_page()
        r.section("1. main chart, desktop")
        r.log("opened: %s" % wait_main(page, "SPY"))
        page.mouse.move(700, 450)
        page.wait_for_timeout(1500)
        r.log("at rest: %s" % json.dumps(safe_eval(page, RAIL))[:1500])
        shots["main-rest"] = page.screenshot(type="jpeg", quality=60)
        page.mouse.move(2, 450)
        page.wait_for_timeout(1500)
        r.log("mouse at left edge: %s" % json.dumps(safe_eval(page, RAIL))[:400])
        shots["main-left-edge"] = page.screenshot(type="jpeg", quality=60)
        page.mouse.move(700, 897)
        page.wait_for_timeout(1500)
        r.log("mouse at bottom edge: %s" % json.dumps(safe_eval(page, RAIL))[:300])
        shots["main-bottom-edge"] = page.screenshot(type="jpeg", quality=60)

        r.section("2. VIP Second chart")
        safe_eval(page, "() => { window.jhSecondChart.open(); return true; }")
        pro = {}
        for _ in range(60):
            page.wait_for_timeout(1000)
            pro = safe_eval(page, "() => { const f = document.querySelector('#jh-second iframe'); let w = null; try { w = f && f.contentWindow; } catch (e) {} if (!w || !w.document.getElementById('jhdk-rail')) return null; return (%s)(w); }" % PRO)
            if pro:
                break
        page.wait_for_timeout(3000)
        r.log("second chart tools: %s" % json.dumps(pro)[:1500])
        shots["vip-second"] = page.screenshot(type="jpeg", quality=60)
        ctx.close()

        r.section("3. phone, main chart")
        ctx = br.new_context(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True, device_scale_factor=2)
        page = ctx.new_page()
        r.log("opened: %s" % wait_main(page, "SPY"))
        r.log("phone: %s" % json.dumps(safe_eval(page, RAIL))[:500])
        shots["phone-main"] = page.screenshot(type="jpeg", quality=60)
        page.goto("%s/chart-pro.html?s=SPY&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
        page.wait_for_timeout(12000)
        r.log("phone chart-pro: %s" % json.dumps(safe_eval(page, "() => (%s)(window)" % PRO))[:500])
        shots["phone-pro"] = page.screenshot(type="jpeg", quality=60)
        br.close()

    for name, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (name, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.ok("probe done")
