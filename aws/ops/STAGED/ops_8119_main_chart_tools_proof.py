"""ops 8119 - live proof: the main chart's icon tool rail and bottom tool row (Khalid 2026-12-17 01:23 UTC: "You added all chart
tools to the second chart but you havent add them to the main chart").

Desktop 1440x900: rail and bottom row on screen at rest (top bars still hidden), icons on every group, zoom in / out, a click on
a group picks its tool, the flyout lists icons + stars, Dot hides nothing it should not, Smile sticker and Date and price range
draw. Then the VIP Second chart still has its own bars, and a phone shows the slim rail and the bottom row. Pictures inline.
Drawings go only into this throwaway browser's storage.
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
NAME = "ops_8119_main_chart_tools_proof"
safe_eval = p8040.safe_eval


STATE = """() => { const box = e => { if (!e) return null; const b = e.getBoundingClientRect(); return [Math.round(b.left), Math.round(b.top), Math.round(b.width), Math.round(b.height)]; };
  const r = document.getElementById('rail'), q = document.getElementById('jhqb'), d = document.getElementById('dtabs'), tf = document.getElementById('tfbar');
  const groups = r ? Array.from(r.querySelectorAll('[data-g]')) : [];
  return {kit: !!window.JHChartRailkit, ah: document.documentElement.classList.contains('jh-ah'), rail: box(r),
    railParent: r && r.parentElement ? (r.parentElement.id || r.parentElement.className) : null,
    groups: groups.length, groupIcons: groups.filter(b => b.querySelector('svg')).length, shown: groups.map(b => b.dataset.g + '=' + (b.dataset.rk || '')),
    toggles: ['mag','stay','lock','hide','und','red','clr','objb','vpb','csv'].filter(id => { const b = document.getElementById(id); return b && b.querySelector('svg'); }).length,
    zoom: r ? r.querySelectorAll('[data-rk-zoom]').length : 0, top: !!(r && r.querySelector('#btn-desks-rail')),
    dtabs: box(d), quick: box(q), quickTools: q ? q.querySelectorAll('[data-qt]').length : 0,
    tfInTopSheet: !!(tf && tf.closest('#jh-ah-top')), tfTop: tf ? Math.round(tf.getBoundingClientRect().top) : null,
    tool: window.jhGetTool ? window.jhGetTool() : null, vw: innerWidth, vh: innerHeight,
    tools: window.jhChartTools ? window.jhChartTools().reduce((n, g) => n + g.tools.length, 0) : 0}; }"""
FLY = """() => { const f = document.getElementById('fly'); if (!f || !/\\bon\\b/.test(f.className)) return {open: false};
  const b = Array.from(f.querySelectorAll('button[data-t]'));
  return {open: true, label: (f.querySelector('.lab') || {}).textContent, items: b.length, icons: b.filter(x => x.querySelector('svg')).length,
    stars: f.querySelectorAll('[data-star]').length, names: b.map(x => x.textContent.replace('★','').trim()).slice(0, 12)}; }"""
TEXTS = """() => Array.from(document.querySelectorAll('#chart svg text, .pane svg text')).map(t => t.textContent).filter(s => /☺|bars,/.test(s))"""
PRO = """(W) => { const D = W.document; const r = D.getElementById('jhdk-rail'), b = D.getElementById('jhdk-bar');
  const box = e => { if (!e) return null; const x = e.getBoundingClientRect(); return [Math.round(x.left), Math.round(x.top), Math.round(x.width), Math.round(x.height)]; };
  return {rail: box(r), bar: box(b), tools: W.JHDrawKit ? Object.keys(W.JHDrawKit.TOOLS).length : 0}; }"""


def wait_main(page, sym, log, need_kit=True, minutes=14):
    t0 = time.time()
    while time.time() - t0 < minutes * 60:
        page.goto("%s/chart.html?s=%s&nocache=%d" % (BASE, sym, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
        for _ in range(60):
            ok = safe_eval(page, "() => !!((window.lastBars||[]).length && document.querySelector('#rail [data-g]'))")
            if ok is True:
                break
            page.wait_for_timeout(1000)
        page.wait_for_timeout(2500)
        if not need_kit or safe_eval(page, "() => !!(window.JHChartRailkit && document.querySelector('#rail [data-g] svg'))") is True:
            return True
        log("rail kit not live yet (%ds), waiting for the site to publish" % (time.time() - t0))
        page.wait_for_timeout(45000)
    return False


def chart_box(page):
    return safe_eval(page, "() => { const b = document.getElementById('chart').getBoundingClientRect(); return [b.left, b.top, b.width, b.height]; }")


with report(NAME) as r:
    shots, problems = {}, []
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        ctx = br.new_context(viewport={"width": 1440, "height": 900})
        page = ctx.new_page()
        r.section("1. main chart, desktop, at rest")
        live = wait_main(page, "SPY", r.log)
        r.log("live: %s" % live)
        page.mouse.move(720, 420)
        page.wait_for_timeout(1500)
        st = safe_eval(page, STATE)
        r.log("state: %s" % json.dumps(st)[:1800])
        shots["desktop-rest"] = page.screenshot(type="jpeg", quality=62)
        if not live or not isinstance(st, dict):
            problems.append("rail kit not live")
        else:
            if not (st["rail"] and st["rail"][0] == 0 and st["rail"][2] >= 40): problems.append("rail not on screen at rest: %s" % st["rail"])
            if st["groups"] < 11 or st["groupIcons"] != st["groups"]: problems.append("group icons %s of %s" % (st["groupIcons"], st["groups"]))
            if st["toggles"] != 10: problems.append("toggle icons %s of 10" % st["toggles"])
            if st["zoom"] != 2: problems.append("zoom buttons %s" % st["zoom"])
            if not (st["dtabs"] and st["dtabs"][1] + st["dtabs"][3] <= st["vh"] and st["dtabs"][1] > st["vh"] - 120): problems.append("bottom row not on screen: %s" % st["dtabs"])
            if not st["tfInTopSheet"] or (st["tfTop"] or 0) >= 0: problems.append("top bars no longer hide: inSheet=%s top=%s" % (st["tfInTopSheet"], st["tfTop"]))
            if st["tools"] < 70: problems.append("engine tools %s" % st["tools"])

        r.section("2. pick through the rail, flyout")
        rb = safe_eval(page, "() => { const b = document.querySelector('#rail [data-g=ms]').getBoundingClientRect(); return [b.left + b.width / 2, b.top + b.height / 2]; }")
        page.mouse.move(rb[0], rb[1])
        page.wait_for_timeout(900)
        fl = safe_eval(page, FLY)
        r.log("Measure flyout on hover: %s" % json.dumps(fl)[:900])
        shots["desktop-flyout"] = page.screenshot(type="jpeg", quality=62)
        if not (isinstance(fl, dict) and fl.get("open") and fl["items"] >= 7 and fl["icons"] == fl["items"] and fl["stars"] == fl["items"]):
            problems.append("Measure flyout: %s" % fl)
        shown = safe_eval(page, "() => document.querySelector('#rail [data-g=ms]').dataset.rk")
        page.mouse.click(rb[0], rb[1])
        page.wait_for_timeout(600)
        got = safe_eval(page, "() => window.jhGetTool()")
        r.log("click on Measure (showing %s) picked %s" % (shown, got))
        if got != shown: problems.append("group click picked %s, shown %s" % (got, shown))

        r.section("3. the three new tools")
        cb = chart_box(page)
        cx, cy, cw, ch = cb
        safe_eval(page, "() => window.jhSetTool('dot')")
        page.wait_for_timeout(400)
        page.mouse.move(cx + cw * 0.5, cy + ch * 0.4)
        page.wait_for_timeout(600)
        r.log("dot: tool=%s" % safe_eval(page, "() => window.jhGetTool()"))
        shots["desktop-dot"] = page.screenshot(type="jpeg", quality=62)
        safe_eval(page, "() => window.jhSetTool('sticker')")
        page.mouse.click(cx + cw * 0.35, cy + ch * 0.3)
        page.wait_for_timeout(700)
        safe_eval(page, "() => window.jhSetTool('dprange')")
        page.mouse.click(cx + cw * 0.45, cy + ch * 0.62)
        page.wait_for_timeout(400)
        page.mouse.click(cx + cw * 0.7, cy + ch * 0.35)
        page.wait_for_timeout(1200)
        tx = safe_eval(page, TEXTS)
        r.log("drawn labels: %s" % json.dumps(tx, ensure_ascii=False)[:600])
        if not (isinstance(tx, list) and any("☺" in t for t in tx)): problems.append("sticker not drawn")
        if not (isinstance(tx, list) and any("bars," in t for t in tx)): problems.append("date and price range not drawn")
        safe_eval(page, "() => window.jhSetTool('cursor')")
        page.mouse.move(cx + cw * 0.5, cy + ch * 0.8)
        page.wait_for_timeout(800)
        shots["desktop-drawn"] = page.screenshot(type="jpeg", quality=62)
        st2 = safe_eval(page, STATE)
        r.log("rail after picks: %s" % json.dumps(st2.get("shown") if isinstance(st2, dict) else st2))

        r.section("4. VIP Second chart unchanged")
        safe_eval(page, "() => { window.jhSecondChart.open(); return true; }")
        pro = None
        for _ in range(60):
            page.wait_for_timeout(1000)
            pro = safe_eval(page, "() => { const f = document.querySelector('#jh-second iframe'); let w = null; try { w = f && f.contentWindow; } catch (e) {} if (!w || !w.document.getElementById('jhdk-rail')) return null; return (%s)(w); }" % PRO)
            if pro:
                break
        page.wait_for_timeout(2500)
        r.log("second chart: %s" % json.dumps(pro))
        if not (isinstance(pro, dict) and pro.get("rail") and pro.get("bar") and pro.get("tools", 0) >= 45): problems.append("second chart bars: %s" % pro)
        shots["vip-second"] = page.screenshot(type="jpeg", quality=62)
        ctx.close()

        r.section("5. phone, main chart")
        ctx = br.new_context(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True, device_scale_factor=2)
        page = ctx.new_page()
        r.log("opened: %s" % wait_main(page, "SPY", r.log, minutes=4))
        ps = safe_eval(page, STATE)
        r.log("phone: %s" % json.dumps(ps)[:1500])
        shots["phone-main"] = page.screenshot(type="jpeg", quality=62)
        if not (isinstance(ps, dict) and ps["rail"] and ps["rail"][0] == 0 and 30 <= ps["rail"][2] <= 44 and ps["groupIcons"] >= 11):
            problems.append("phone rail: %s" % (ps.get("rail") if isinstance(ps, dict) else ps))
        if not (isinstance(ps, dict) and ps["dtabs"] and ps["dtabs"][3] > 0 and ps["dtabs"][1] + ps["dtabs"][3] <= ps["vh"] + 1 and ps["quickTools"] >= 5):
            problems.append("phone bottom row: %s" % (ps.get("dtabs") if isinstance(ps, dict) else ps))
        tb = safe_eval(page, "() => { const b = document.querySelector('#rail [data-g=tr]').getBoundingClientRect(); return [b.left + b.width / 2, b.top + b.height / 2]; }")
        if tb:
            page.touchscreen.tap(tb[0], tb[1])
            page.wait_for_timeout(900)
            pf = safe_eval(page, FLY)
            r.log("phone tap on Trend: %s" % json.dumps(pf)[:600])
            shots["phone-flyout"] = page.screenshot(type="jpeg", quality=62)
            if not (isinstance(pf, dict) and pf.get("open") and pf.get("icons", 0) >= 9): problems.append("phone flyout: %s" % pf)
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
        r.ok("main chart tools live on desktop and phone, second chart unchanged")
