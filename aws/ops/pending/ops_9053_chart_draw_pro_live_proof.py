"""ops 9053 - read-only live proof: the main chart's new drawing tools (jh-chart-drawpro.js).

Khalid, 2026-12-17: "The fib, price range and date range, price and date range, measure tools arent great ... Make them like
tradingview ... make them in white to help with the dark black chart and second they should be very easy to place on chart.
Research how bloomberg do their and add all the missing tools"; "all the current tools you have in my chart arent easy to use".

On desktop (mouse) and phone (touch): each tool is placed with plain clicks / taps on the chart, the new drawing is kept, its lines
are bright (white or the bright fib colours, never the old dark blue), clicking a drawing selects it and shows the floating bar,
dragging a handle moves that point, dragging the body moves the whole drawing, Delete on the bar removes it. Every drawing made
here is removed at the end (drawings live in this test browser only). Read-only; pictures go in the report.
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

_spec = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(p8040)

NAME = "ops_9053_chart_draw_pro_live_proof"
BASE = "https://justhodl.ai"

# tool, clicks as fractions of the plot box (x, y)
TOOLS = [
    ("trend", [(0.20, 0.65), (0.45, 0.35)]),
    ("fib", [(0.30, 0.80), (0.55, 0.25)]),
    ("prange", [(0.58, 0.70), (0.66, 0.40)]),
    ("drange", [(0.10, 0.85), (0.25, 0.85)]),
    ("dprange", [(0.68, 0.75), (0.78, 0.45)]),
    ("measure", [(0.40, 0.70), (0.52, 0.50)]),
    ("longpos", [(0.80, 0.55), (0.90, 0.35)]),
    ("hline", [(0.50, 0.20)]),
    ("channel", [(0.05, 0.60), (0.20, 0.45), (0.12, 0.70)]),
    ("speedfan", [(0.15, 0.80), (0.30, 0.40)]),
    ("pctlines", [(0.60, 0.85), (0.70, 0.30)]),
    ("quadrant", [(0.30, 0.50), (0.45, 0.50)]),
    ("tirone", [(0.46, 0.50), (0.60, 0.50)]),
    ("raff", [(0.05, 0.50), (0.40, 0.50)]),
]

STATE = """() => {
  const D = window.JHDrawPro, C = window.jhDrawCore, el = document.getElementById('chart');
  const out = {pro: !!(D && D.ready), version: D && D.VERSION, core: !!C};
  if (!C || !el) return out;
  let bars = 0; try { bars = (C.bars() || []).length; } catch (e) {}
  const r = el.getBoundingClientRect();
  out.bars = bars; out.box = {x: r.left, y: r.top, w: r.width, h: r.height};
  out.tool = C.tool(); out.sel = C.sel();
  out.drawings = (C.drawings() || []).map(d => ({id: d.id, kind: d.kind, pts: JSON.stringify(d.points || []), stop: d.stop, color: d.color || null}));
  const bar = document.getElementById('jhdp-bar');
  out.bar = bar ? {shown: getComputedStyle(bar).display !== 'none', btns: bar.querySelectorAll('button').length} : null;
  const strokes = {};
  document.querySelectorAll('#chart svg [data-dp] [stroke]').forEach(e => { const s = (e.getAttribute('stroke') || '').toLowerCase(); strokes[s] = (strokes[s] || 0) + 1; });
  out.strokes = strokes;
  out.bg = getComputedStyle(document.body).backgroundColor;
  return out;
}"""

GEO = """(id) => {
  const D = window.JHDrawPro; if (!D || !D.debug) return null;
  const g = D.debug.geo[id]; if (!g) return null;
  return {hp: g.hp.map(p => [p.x, p.y]), segs: (g.segs || []).slice(0, 6)};
}"""

CLEAR = """(ids) => { const C = window.jhDrawCore; let n = 0; for (const d of (C.drawings() || []).slice()) { if (!ids || ids.includes(d.id)) { C.remove(d.id); n++; } } C.setTool('cursor'); return n; }"""


def st(page):
    return p8040.safe_eval(page, STATE) or {}


def plot_xy(s, fx, fy):
    b = s["box"]
    # plot area: leave the right price axis (~70 px) and the time axis (~30 px)
    w = max(100, b["w"] - 75)
    h = max(100, b["h"] - 35)
    return b["x"] + w * fx, b["y"] + h * fy


def tap(page, x, y, touch):
    if touch:
        page.touchscreen.tap(x, y)
    else:
        page.mouse.click(x, y)
    page.wait_for_timeout(250)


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
    r.kv(**{label + "_module": s.get("version"), label + "_ready": s.get("pro"), label + "_bars": s.get("bars")})
    if not s.get("pro"):
        fails.append("%s: drawing layer not ready (%s)" % (label, json.dumps(s)[:300]))
        ctx.close()
        return
    p8040.safe_eval(page, CLEAR, None)
    page.wait_for_timeout(1500)
    s = st(page)
    placed = {}
    for kind, clicks in TOOLS:
        before = {d["id"] for d in s.get("drawings", [])}
        ok = p8040.safe_eval(page, "(t) => window.jhSetTool(t)", kind)
        if not ok:
            fails.append("%s: tool %s not on the chart" % (label, kind))
            continue
        page.wait_for_timeout(200)
        for fx, fy in clicks:
            x, y = plot_xy(s, fx, fy)
            tap(page, x, y, touch)
        page.wait_for_timeout(500)
        s = st(page)
        new = [d for d in s.get("drawings", []) if d["id"] not in before]
        if not new or new[-1]["kind"] != kind:
            fails.append("%s: %s not placed with %d %s (got %s)" % (label, kind, len(clicks), "taps" if touch else "clicks", [d["kind"] for d in new]))
            p8040.safe_eval(page, "() => { document.dispatchEvent(new KeyboardEvent('keydown', {key: 'Escape'})); window.jhSetTool('cursor'); return 1; }")
            continue
        placed[kind] = new[-1]["id"]
    p8040.safe_eval(page, "() => window.jhSetTool('cursor')")
    page.wait_for_timeout(600)
    s = st(page)
    strokes = s.get("strokes", {})
    r.kv(**{label + "_placed": len(placed), label + "_of": len(TOOLS), label + "_strokes": json.dumps(strokes)})
    dark_blue = strokes.get("#2962ff", 0)
    bright = sum(v for k, v in strokes.items() if k in ("#ffffff", "#fff", "white"))
    if dark_blue:
        fails.append("%s: %d lines still in the old dark blue" % (label, dark_blue))
    if not bright:
        fails.append("%s: no white lines on the chart" % label)
    shots[label + "_all_tools"] = page.screenshot(type="jpeg", quality=70)

    # select the fib by clicking one of its lines, see the floating bar
    fid = placed.get("fib")
    if fid:
        g = p8040.safe_eval(page, GEO, fid) or {}
        seg = (g.get("segs") or [None])[min(2, len(g.get("segs") or [1]) - 1)]
        if seg:
            b = s["box"]
            x = b["x"] + (seg[0] + seg[2]) / 2.0
            y = b["y"] + (seg[1] + seg[3]) / 2.0
            tap(page, x, y, touch)
            page.wait_for_timeout(500)
            s2 = st(page)
            r.kv(**{label + "_fib_selected": s2.get("sel") == fid, label + "_bar": json.dumps(s2.get("bar"))})
            if s2.get("sel") != fid:
                fails.append("%s: clicking the fib did not select it (sel=%s)" % (label, s2.get("sel")))
            if not (s2.get("bar") or {}).get("shown"):
                fails.append("%s: floating bar did not show for the selected fib" % label)
            shots[label + "_fib_selected"] = page.screenshot(type="jpeg", quality=70)

    # drag a handle of the trend line, then drag its body
    tid = placed.get("trend")
    if tid:
        def pts_of(i):
            for d in st(page).get("drawings", []):
                if d["id"] == i:
                    return d["pts"]
            return None
        b = st(page)["box"]
        g = p8040.safe_eval(page, GEO, tid) or {}
        hp = g.get("hp") or []
        if hp:
            p0 = pts_of(tid)
            x, y = b["x"] + hp[1][0], b["y"] + hp[1][1]
            tap(page, x, y, touch)  # select first so the handles show
            page.wait_for_timeout(300)
            if touch:
                cdp = ctx.new_cdp_session(page)
                def tch(t, xx, yy):
                    cdp.send("Input.dispatchTouchEvent", {"type": t, "touchPoints": [] if t == "touchEnd" else [{"x": xx, "y": yy}]})
                tch("touchStart", x, y)
                for k in range(1, 9):
                    tch("touchMove", x + 6 * k, y + 4 * k)
                    page.wait_for_timeout(30)
                tch("touchEnd", 0, 0)
            else:
                page.mouse.move(x, y)
                page.mouse.down()
                for k in range(1, 9):
                    page.mouse.move(x + 6 * k, y + 4 * k)
                    page.wait_for_timeout(30)
                page.mouse.up()
            page.wait_for_timeout(500)
            p1 = pts_of(tid)
            moved_handle = p0 != p1
            r.kv(**{label + "_handle_drag_moved": moved_handle})
            if not moved_handle:
                fails.append("%s: dragging the trend line's end did not move it" % label)
            # body: middle of the line
            g = p8040.safe_eval(page, GEO, tid) or {}
            hp = g.get("hp") or []
            if len(hp) >= 2:
                mx, my = b["x"] + (hp[0][0] + hp[1][0]) / 2.0, b["y"] + (hp[0][1] + hp[1][1]) / 2.0
                if touch:
                    tch("touchStart", mx, my)
                    for k in range(1, 9):
                        tch("touchMove", mx - 5 * k, my + 3 * k)
                        page.wait_for_timeout(30)
                    tch("touchEnd", 0, 0)
                else:
                    page.mouse.move(mx, my)
                    page.mouse.down()
                    for k in range(1, 9):
                        page.mouse.move(mx - 5 * k, my + 3 * k)
                        page.wait_for_timeout(30)
                    page.mouse.up()
                page.wait_for_timeout(500)
                p2 = pts_of(tid)
                r.kv(**{label + "_body_drag_moved": p2 != p1})
                if p2 == p1:
                    fails.append("%s: dragging the trend line's body did not move it" % label)
            shots[label + "_trend_dragged"] = page.screenshot(type="jpeg", quality=70)

    # delete through the floating bar
    lid = placed.get("longpos")
    if lid:
        p8040.safe_eval(page, "(id) => window.jhDrawCore.sel(id)", lid)
        page.wait_for_timeout(400)
        shots[label + "_long_position"] = page.screenshot(type="jpeg", quality=70)
        bx = p8040.safe_eval(page, "() => { const b = document.querySelector('#jhdp-bar button.del'); if (!b) return null; const r = b.getBoundingClientRect(); return [r.left + r.width / 2, r.top + r.height / 2]; }")
        if bx:
            tap(page, bx[0], bx[1], touch)
            page.wait_for_timeout(500)
            gone = lid not in {d["id"] for d in st(page).get("drawings", [])}
            r.kv(**{label + "_delete_from_bar": gone})
            if not gone:
                fails.append("%s: Delete on the floating bar did not remove the drawing" % label)
        else:
            fails.append("%s: no Delete button on the floating bar" % label)

    left = p8040.safe_eval(page, CLEAR, list(placed.values()))
    r.kv(**{label + "_cleaned": left, label + "_page_bg": st(page).get("bg"), label + "_script_errors": len(errs)})
    if errs:
        r.warn("%s script errors: %s" % (label, json.dumps(errs[:5])))
        if any("drawpro" in e.lower() or "JHDrawPro" in e or "jhDraw" in e for e in errs):
            fails.append("%s: script error from the new code: %s" % (label, errs[0]))
    ctx.close()


def main():
    shots, fails = {}, []
    with report(NAME) as r:
        r.section("0. wait for the deploy")
        live = False
        for _ in range(70):
            if "jh-chart-drawpro.js" in p8040.get("/chart.html") and "jhDrawCore" in p8040.get("/jh-chart-engine.js") and "raffChannel" in p8040.get("/jh-chart-drawpro.js"):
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
            r.fail("drawing tools: %s" % "; ".join(fails))
            sys.exit(1)
        r.ok("Drawing tools placed by click and tap, bright lines, select, drag, delete on desktop and phone")


if __name__ == "__main__":
    main()
