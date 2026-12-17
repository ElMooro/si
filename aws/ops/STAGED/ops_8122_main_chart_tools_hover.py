"""ops 8122 - live check after Khalid's 2026-12-17 02:26 UTC "Hide until hover": on desktop the main chart's icon tool rail and
bottom row wait at the left and bottom edges and show on hover (rail keeps its icons, flyout and click pick); on a phone the
rail and bottom row are hidden until the left-edge tab is tapped. Throwaway browser storage only.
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
NAME = "ops_8122_main_chart_tools_hover"
safe_eval = p8040.safe_eval
ST = """() => { const box = e => { if (!e) return null; const x = e.getBoundingClientRect(); return [Math.round(x.left), Math.round(x.top), Math.round(x.width), Math.round(x.height)]; };
  const r = document.getElementById('rail'), d = document.getElementById('dtabs'), t = document.getElementById('jhrk-tab');
  return {v: window.JHChartRailkit && window.JHChartRailkit.VERSION, ah: document.documentElement.classList.contains('jh-ah'),
    railSheet: !!(r && r.closest('#jh-ah-left')), dockSheet: !!(d && d.closest('#jh-ah-bot')),
    leftShow: !!document.querySelector('#jh-ah-left.show'), botShow: !!document.querySelector('#jh-ah-bot.show'),
    rail: box(r), dtabs: box(d), icons: r ? r.querySelectorAll('[data-g] svg').length : 0,
    tab: box(t), tabShown: !!(t && getComputedStyle(t).display !== 'none'), tools: document.documentElement.classList.contains('jhrk-tools'),
    vw: innerWidth, vh: innerHeight}; }"""
FLY = """() => { const f = document.getElementById('fly'); if (!f || !/\\bon\\b/.test(f.className)) return {open: false};
  const b = Array.from(f.querySelectorAll('button[data-t]')); return {open: true, items: b.length, icons: b.filter(x => x.querySelector('svg')).length}; }"""


def visible(b, vw, vh):
    return bool(b) and b[2] > 0 and b[3] > 0 and b[0] >= 0 and b[0] + b[2] <= vw + 1 and b[1] >= 0 and b[1] + b[3] <= vh + 1


def load(page, log, minutes=14):
    t0 = time.time()
    while time.time() - t0 < minutes * 60:
        page.goto("%s/chart.html?s=SPY&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
        for _ in range(60):
            if safe_eval(page, "() => !!((window.lastBars||[]).length && document.querySelector('#rail [data-g] svg'))") is True:
                break
            page.wait_for_timeout(1000)
        page.wait_for_timeout(2500)
        v = safe_eval(page, "() => window.JHChartRailkit && window.JHChartRailkit.VERSION")
        if v == "1.0.3":
            return True
        log("railkit %s, waiting for 1.0.3 (%ds)" % (v, time.time() - t0))
        page.wait_for_timeout(45000)
    return False


with report(NAME) as r:
    shots, problems = {}, []
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        ctx = br.new_context(viewport={"width": 1440, "height": 900})
        page = ctx.new_page()
        r.section("1. desktop at rest")
        live = load(page, r.log)
        r.kv(live=live)
        if not live:
            problems.append("railkit 1.0.3 not live")
        else:
            page.mouse.move(720, 420)
            page.wait_for_timeout(1500)
            s0 = safe_eval(page, ST)
            r.log("rest: %s" % json.dumps(s0))
            shots["desktop-rest"] = page.screenshot(type="jpeg", quality=62)
            if not (s0["ah"] and s0["railSheet"] and s0["dockSheet"]): problems.append("rail/dock not in edge sheets: %s" % s0)
            if visible(s0["rail"], s0["vw"], s0["vh"]): problems.append("rail on screen at rest: %s" % s0["rail"])
            if visible(s0["dtabs"], s0["vw"], s0["vh"]): problems.append("bottom row on screen at rest: %s" % s0["dtabs"])
            if s0["tabShown"]: problems.append("phone tab shows on desktop")

            r.section("2. left edge")
            page.mouse.move(2, 420)
            page.wait_for_timeout(900)
            s1 = safe_eval(page, ST)
            r.log("left edge: %s" % json.dumps(s1))
            if not (s1["leftShow"] and visible(s1["rail"], s1["vw"], s1["vh"]) and s1["icons"] >= 11): problems.append("rail on hover: %s" % s1)
            rb = safe_eval(page, "() => { const b = document.querySelector('#rail [data-g=ms]').getBoundingClientRect(); return [b.left + b.width / 2, b.top + b.height / 2]; }")
            page.mouse.move(rb[0], rb[1], steps=4)
            page.wait_for_timeout(900)
            fl = safe_eval(page, FLY)
            r.log("Measure flyout: %s" % json.dumps(fl))
            shots["desktop-left"] = page.screenshot(type="jpeg", quality=62)
            if not (isinstance(fl, dict) and fl.get("open") and fl["items"] >= 7 and fl["icons"] == fl["items"]): problems.append("flyout: %s" % fl)
            shown = safe_eval(page, "() => document.querySelector('#rail [data-g=ms]').dataset.rk")
            page.mouse.click(rb[0], rb[1])
            page.wait_for_timeout(600)
            got = safe_eval(page, "() => window.jhGetTool()")
            r.log("click Measure (showing %s) picked %s" % (shown, got))
            if got != shown: problems.append("click picked %s, shown %s" % (got, shown))
            safe_eval(page, "() => window.jhSetTool('cursor')")
            page.mouse.move(720, 420, steps=6)
            page.wait_for_timeout(1500)
            s2 = safe_eval(page, ST)
            if visible(s2["rail"], s2["vw"], s2["vh"]): problems.append("rail did not hide after leaving: %s" % s2["rail"])

            r.section("3. bottom edge")
            page.mouse.move(720, 897)
            page.wait_for_timeout(900)
            s3 = safe_eval(page, ST)
            r.log("bottom edge: %s" % json.dumps(s3))
            shots["desktop-bottom"] = page.screenshot(type="jpeg", quality=62)
            if not (s3["botShow"] and visible(s3["dtabs"], s3["vw"], s3["vh"])): problems.append("bottom row on hover: %s" % s3)
        ctx.close()

        r.section("4. phone")
        ctx = br.new_context(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True, device_scale_factor=2)
        page = ctx.new_page()
        r.log("opened: %s" % load(page, r.log, minutes=4))
        p0 = safe_eval(page, ST)
        r.log("phone rest: %s" % json.dumps(p0))
        shots["phone-rest"] = page.screenshot(type="jpeg", quality=62)
        if not isinstance(p0, dict):
            problems.append("phone state: %s" % p0)
        else:
            if visible(p0["rail"], p0["vw"], p0["vh"]): problems.append("phone rail on screen at rest: %s" % p0["rail"])
            if not p0["tabShown"]: problems.append("phone tab missing")
            if p0["tab"]:
                page.touchscreen.tap(p0["tab"][0] + p0["tab"][2] / 2, p0["tab"][1] + p0["tab"][3] / 2)
                page.wait_for_timeout(1200)
                p1 = safe_eval(page, ST)
                r.log("phone after tap: %s" % json.dumps(p1))
                if not (p1["tools"] and visible(p1["rail"], p1["vw"], p1["vh"]) and p1["icons"] >= 11): problems.append("phone rail after tap: %s" % p1)
                if not (p1["dtabs"] and p1["dtabs"][3] > 0 and p1["dtabs"][1] + p1["dtabs"][3] <= p1["vh"] + 1): problems.append("phone bottom row after tap: %s" % p1["dtabs"])
                tb = safe_eval(page, "() => { const b = document.querySelector('#rail [data-g=tr]').getBoundingClientRect(); return [b.left + b.width / 2, b.top + b.height / 2]; }")
                if tb:
                    page.touchscreen.tap(tb[0], tb[1])
                    page.wait_for_timeout(900)
                    pf = safe_eval(page, FLY)
                    r.log("phone Trend flyout: %s" % json.dumps(pf))
                    if not (isinstance(pf, dict) and pf.get("open")): problems.append("phone flyout: %s" % pf)
                shots["phone-open"] = page.screenshot(type="jpeg", quality=62)
                safe_eval(page, "() => document.getElementById('jhrk-tab').click()")
                page.wait_for_timeout(800)
                p2 = safe_eval(page, ST)
                if visible(p2["rail"], p2["vw"], p2["vh"]): problems.append("phone rail did not hide on second tap")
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
        r.ok("tool rail and bottom row hide until hover on desktop, phone tab shows them")
