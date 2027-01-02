"""ops 9055 - read-only live proof: undo and redo on the main chart now cover moves, drags and style edits on drawings, like
TradingView (jh-chart-engine.js drawTrack / jhDrawCore.history, jh-chart-drawpro.js 1.1.0 undo / redo on the floating bar).

On desktop (mouse, Ctrl+Z / Ctrl+Y) and phone (touch, the bar's undo / redo buttons): place a trend line, drag its body, change its
width from the bar; then undo twice puts it back exactly where it was placed with its first width, and redo brings the drag back.
Placing is one undo step, each drag or style change is one more, nothing else is recorded. Every drawing made here is removed at
the end (drawings live in this test browser only). Read-only; pictures go in the report.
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


def _load(name, rel):
    for base in ("aws/ops/ran", "aws/ops/pending", "aws/ops/STAGED"):
        f = ROOT / base / rel
        if f.exists():
            spec = importlib.util.spec_from_file_location(name, str(f))
            m = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(m)
            return m
    raise RuntimeError("missing " + rel)


p8040 = _load("p8040", "ops_8040_chart_pro_watchlist_names_proof.py")
p9054 = _load("p9054", "ops_9054_chart_draw_pro_live_proof.py")
st, plot_xy, tap, GEO, CLEAR = p9054.st, p9054.plot_xy, p9054.tap, p9054.GEO, p9054.CLEAR

NAME = "ops_9055_chart_draw_undo_live_proof"
BASE = "https://justhodl.ai"
HIST = "() => { const C = window.jhDrawCore; return C && C.history ? C.history() : null; }"
DRAW = "(id) => { const d = (window.jhDrawCore.drawings() || []).find(x => x.id === id); return d ? {pts: JSON.stringify(d.points || []), width: d.w == null ? null : d.w} : null; }"
BTN = "(a) => { const b = document.querySelector('#jhdp-bar button[data-a=\"' + a + '\"]'); if (!b) return null; const r = b.getBoundingClientRect(); return {x: r.left + r.width / 2, y: r.top + r.height / 2, off: b.disabled}; }"


def check(br, r, label, vp, fails, shots):
    touch = bool(vp.get("has_touch"))
    ctx = br.new_context(**vp)
    page = ctx.new_page()
    errs = []
    page.on("pageerror", lambda e: errs.append(str(e)[:300]))
    page.goto("%s/chart.html?s=SPY&tf=1d&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
    s = {}
    for _ in range(90):
        page.wait_for_timeout(1000)
        s = st(page)
        if s.get("pro") and s.get("bars", 0) > 50:
            break
    h0 = p8040.safe_eval(page, HIST)
    r.kv(**{label + "_module": s.get("version"), label + "_bars": s.get("bars"), label + "_history_api": h0 is not None})
    if not s.get("pro") or h0 is None:
        fails.append("%s: drawing layer or undo history not ready (%s)" % (label, json.dumps(s)[:200]))
        ctx.close()
        return
    p8040.safe_eval(page, CLEAR, None)
    page.wait_for_timeout(1200)
    s = st(page)
    cdp = ctx.new_cdp_session(page) if touch else None

    def drag(x, y, dx, dy):
        if touch:
            cdp.send("Input.dispatchTouchEvent", {"type": "touchStart", "touchPoints": [{"x": x, "y": y}]})
            for k in range(1, 9):
                cdp.send("Input.dispatchTouchEvent", {"type": "touchMove", "touchPoints": [{"x": x + dx * k / 8.0, "y": y + dy * k / 8.0}]})
                page.wait_for_timeout(30)
            cdp.send("Input.dispatchTouchEvent", {"type": "touchEnd", "touchPoints": []})
        else:
            page.mouse.move(x, y)
            page.mouse.down()
            for k in range(1, 9):
                page.mouse.move(x + dx * k / 8.0, y + dy * k / 8.0)
                page.wait_for_timeout(30)
            page.mouse.up()
        page.wait_for_timeout(500)

    def press(a):
        b = p8040.safe_eval(page, BTN, a)
        if not b or b.get("off"):
            return False
        tap(page, b["x"], b["y"], touch)
        page.wait_for_timeout(500)
        return True

    def undo():
        if touch:
            return press("undo")
        page.keyboard.press("Control+z")
        page.wait_for_timeout(500)
        return True

    def redo():
        if touch:
            return press("redo")
        page.keyboard.press("Control+y")
        page.wait_for_timeout(500)
        return True

    hist = lambda: p8040.safe_eval(page, HIST) or {}
    n0 = hist().get("undo", 0)
    p8040.safe_eval(page, "(t) => window.jhSetTool(t)", "trend")
    page.wait_for_timeout(250)
    for fx, fy in [(0.25, 0.65), (0.55, 0.40)]:
        x, y = plot_xy(s, fx, fy)
        tap(page, x, y, touch)
    page.wait_for_timeout(500)
    ds = [d for d in st(page).get("drawings", []) if d["kind"] == "trend"]
    if not ds:
        fails.append("%s: trend line not placed" % label)
        ctx.close()
        return
    tid = ds[-1]["id"]
    placed = p8040.safe_eval(page, DRAW, tid)
    h1 = hist()
    r.kv(**{label + "_after_place": json.dumps(h1)})
    if h1.get("undo") != n0 + 1 or h1.get("last") != "add":
        fails.append("%s: placing a trend line should be one undo step (add), got %s" % (label, json.dumps(h1)))

    b = s["box"]
    hp = (p8040.safe_eval(page, GEO, tid) or {}).get("hp") or []
    if len(hp) < 2:
        fails.append("%s: no handles for the trend line" % label)
        ctx.close()
        return
    drag(b["x"] + (hp[0][0] + hp[1][0]) / 2.0, b["y"] + (hp[0][1] + hp[1][1]) / 2.0, -50, 30)
    moved = p8040.safe_eval(page, DRAW, tid)
    h2 = hist()
    r.kv(**{label + "_after_drag": json.dumps(h2), label + "_drag_moved": moved["pts"] != placed["pts"]})
    if moved["pts"] == placed["pts"]:
        fails.append("%s: dragging the body did not move the line" % label)
    if h2.get("undo") != n0 + 2 or h2.get("last") != "edit":
        fails.append("%s: the drag should add exactly one undo step (edit), got %s" % (label, json.dumps(h2)))

    p8040.safe_eval(page, "(id) => window.jhDrawCore.sel(id)", tid)
    page.wait_for_timeout(400)
    if not press("width"):
        fails.append("%s: no width button on the drawing bar" % label)
    widened = p8040.safe_eval(page, DRAW, tid)
    h3 = hist()
    r.kv(**{label + "_width": "%s -> %s" % (placed.get("width"), widened.get("width")), label + "_after_width": json.dumps(h3)})
    if widened.get("width") == moved.get("width"):
        fails.append("%s: the width button did not change the width" % label)
    if h3.get("undo") != n0 + 3 or h3.get("last") != "edit":
        fails.append("%s: the width change should add exactly one undo step, got %s" % (label, json.dumps(h3)))
    shots[label + "_1_dragged_and_wider"] = page.screenshot(type="jpeg", quality=70)

    undo()
    u1 = p8040.safe_eval(page, DRAW, tid) or {}
    if u1.get("width") != moved.get("width") or u1.get("pts") != moved["pts"]:
        fails.append("%s: first undo should take back only the width (got %s)" % (label, json.dumps(u1)))
    undo()
    u2 = p8040.safe_eval(page, DRAW, tid) or {}
    ok_back = u2.get("pts") == placed["pts"] and u2.get("width") == placed.get("width")
    r.kv(**{label + "_undo_back_to_placed": ok_back, label + "_after_undo": json.dumps(hist())})
    if not ok_back:
        fails.append("%s: second undo should put the line back where it was placed (got %s, want %s)" % (label, json.dumps(u2), json.dumps(placed)))
    shots[label + "_2_after_two_undos"] = page.screenshot(type="jpeg", quality=70)

    redo()
    r1 = p8040.safe_eval(page, DRAW, tid) or {}
    ok_redo = r1.get("pts") == moved["pts"]
    r.kv(**{label + "_redo_brings_drag_back": ok_redo, label + "_after_redo": json.dumps(hist())})
    if not ok_redo:
        fails.append("%s: redo did not bring the drag back" % label)
    shots[label + "_3_after_redo"] = page.screenshot(type="jpeg", quality=70)

    left = p8040.safe_eval(page, CLEAR, [tid])
    r.kv(**{label + "_cleaned": left, label + "_script_errors": len(errs)})
    if errs:
        r.warn("%s script errors: %s" % (label, json.dumps(errs[:5])))
        if any("drawpro" in e.lower() or "jhDraw" in e or "undo" in e.lower() for e in errs):
            fails.append("%s: script error from the new code: %s" % (label, errs[0]))
    ctx.close()


def main():
    shots, fails = {}, []
    with report(NAME) as r:
        r.section("0. wait for the deploy")
        live = False
        for _ in range(80):
            if "dund=20261217" in p8040.get("/chart.html") and "drawTrack" in p8040.get("/jh-chart-engine.js") and 'data-a="undo"' in p8040.get("/jh-chart-drawpro.js"):
                live = True
                break
            time.sleep(20)
        r.kv(deployed=live)
        if not live:
            fails.append("deploy not seen")
        sp = p8040.ensure_playwright(r.log)
        with sp() as p:
            br = p8040.launch(p, r.log)
            r.section("1. desktop")
            check(br, r, "desktop", {"viewport": {"width": 1440, "height": 900}}, fails, shots)
            r.section("2. phone")
            check(br, r, "phone", {"viewport": {"width": 390, "height": 844}, "is_mobile": True, "has_touch": True, "device_scale_factor": 2}, fails, shots)
            br.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(fails=fails)
        if fails:
            r.fail("drawing undo: %s" % "; ".join(fails))
            sys.exit(1)
        r.ok("Undo / redo cover drags and style edits on desktop (Ctrl+Z / Ctrl+Y) and phone (bar buttons)")


if __name__ == "__main__":
    main()
