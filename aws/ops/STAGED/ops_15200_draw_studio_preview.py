"""ops 15200 - read-only browser check of the chart's drawing tools, version 2 (jh-chart-drawpro.js).

Khalid, 2026-12-22 01:51 UTC: "The drawing tools on ... ProStudio are much better. Make my drawing tools on the chart just like them".

Run as is, it opens the live chart with the new file taken from branch draw-studio (git show), so the look is checked before anything
goes live. ops 15201 runs the same steps on the file the site serves. Desktop with a mouse and phone with touch: one press, drag and
release places a tool; positions take one click; a body drag moves, a handle drag stretches; the floating bar, colours, settings
window, templates, text typed on the chart, the lists beside the rail, the phone sheet, undo and redo. Drawings live in this test
browser only. Nothing is written anywhere but the report; pictures go in the report.
"""
import base64
import importlib.util
import json
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_spec = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(p8040)

BASE = "https://justhodl.ai"
FILE = "jh-chart-drawpro.js"
FILES = [FILE, "jh-draw-kit.js", "jh-chart-pro-dock.js", "jh-chart-pro-draw.js"]
ev = p8040.safe_eval

STATE = """() => {
  const D = window.JHDrawPro, C = window.jhDrawCore, el = C && C.el ? C.el() : document.getElementById('chart');
  const out = {v: D && D.VERSION, ready: !!(D && D.ready && D.debug && C)};
  if (!C || !el) return out;
  const r = el.getBoundingClientRect();
  try { out.bars = (C.bars() || []).length; } catch (e) { out.bars = 0; }
  let pw = r.width; try { pw = C.chart().timeScale().width(); } catch (e) {}
  out.box = {x: r.left, y: r.top, w: pw, h: r.height, vh: innerHeight};
  out.tool = C.tool(); out.sel = C.sel(); out.n = (C.drawings() || []).length;
  out.dbg = D.debug ? D.debug.state() : null; try { out.hist = C.history(); } catch (e) {}
  const b = document.getElementById('jhdp-bar');
  out.bar = b && getComputedStyle(b).display !== 'none' ? [...b.querySelectorAll('button')].map(x => x.dataset.a) : null;
  return out;
}"""
LAST = "() => { const d = (window.jhDrawCore && window.jhDrawCore.drawings()) || []; return d.length ? JSON.parse(JSON.stringify(d[d.length - 1])) : null; }"
ONE = "(id) => { const d = (window.jhDrawCore.drawings() || []).find(x => x.id === id); return d ? JSON.parse(JSON.stringify(d)) : null; }"
CLEAR = "() => { const C = window.jhDrawCore; C.sel(null); (C.drawings() || []).map(d => d.id).forEach(id => C.remove(id)); C.setTool('cursor'); return C.drawings().length; }"
SPOT = "(q) => { const e = document.querySelector(q); if (!e) return null; const r = e.getBoundingClientRect(); return {x: r.left + r.width / 2, y: r.top + r.height / 2, w: r.width, h: r.height}; }"
XY = "(id) => { const C = window.jhDrawCore, D = window.JHDrawPro.debug, d = C.drawings().find(x => x.id === id); return d ? d.points.map(p => { const q = D.P(p); return q ? [q.x, q.y] : null; }) : null; }"
STROKES = "(id) => { const e = document.querySelector('svg [data-dp=\"' + id + '\"]'); return e ? {s: [...new Set([...e.querySelectorAll('[stroke]')].map(x => x.getAttribute('stroke')))], t: [...e.querySelectorAll('text')].map(x => x.textContent)} : null; }"


class Run:
    def __init__(self, br, r, label, vp, js, fails, shots, sym="SPY", tf="1d", url="%s/chart.html?s=%s&tf=%s&nocache=%d", old=None):
        self.r, self.label, self.fails, self.shots, self.touch = r, label, fails, shots, bool(vp.get("has_touch"))
        self.ctx = br.new_context(**vp)
        self.page = self.ctx.new_page()
        self.errs = []
        self.page.on("pageerror", lambda e: self.errs.append(str(e)[:300]))
        for f, body in (js or {}).items():
            self.page.route("**/%s*" % f, lambda route, request, body=body: route.fulfill(status=200, content_type="application/javascript; charset=utf-8", body=body))
        self.cdp = self.ctx.new_cdp_session(self.page) if self.touch else None
        self.url = url
        if old:
            self.ctx.add_init_script("if (!localStorage.getItem('seeded')) { localStorage.setItem('seeded', '1'); const o = %s; for (const k in o) localStorage.setItem(k, o[k]); }" % json.dumps(old))
        self.open(sym, tf)

    def open(self, sym="SPY", tf="1d"):
        self.page.goto(self.url % (BASE, sym, tf, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
        s = {}
        for _ in range(90):
            self.page.wait_for_timeout(1000)
            s = self.st()
            if s.get("ready") and s.get("bars", 0) > 50:
                break
        self.page.wait_for_timeout(2500)
        return s

    def st(self):
        return ev(self.page, STATE) or {}

    def ok(self, what, good, info=None):
        (self.r.ok if good else self.r.warn)("%s: %s%s" % (self.label, what, "" if good and info is None else " " + json.dumps(info, default=str)[:420]))
        if not good:
            self.fails.append("%s: %s" % (self.label, what))
        return good

    def at(self, fx, fy):
        b = self.st()["box"]
        return b["x"] + b["w"] * fx, b["y"] + min(b["h"], b["vh"] - b["y"]) * fy

    def wait(self, ms=350):
        self.page.wait_for_timeout(ms)

    def tap(self, x, y):
        if self.touch:
            self.page.touchscreen.tap(x, y)
        else:
            self.page.mouse.move(x, y)
            self.page.mouse.down()
            self.page.mouse.up()
        self.wait()

    def drag(self, x0, y0, x1, y1, hold=False):
        n = 10
        if self.touch:
            self.cdp.send("Input.dispatchTouchEvent", {"type": "touchStart", "touchPoints": [{"x": x0, "y": y0}]})
            for k in range(1, n + 1):
                self.cdp.send("Input.dispatchTouchEvent", {"type": "touchMove", "touchPoints": [{"x": x0 + (x1 - x0) * k / n, "y": y0 + (y1 - y0) * k / n}]})
                self.page.wait_for_timeout(20)
            if not hold:
                self.cdp.send("Input.dispatchTouchEvent", {"type": "touchEnd", "touchPoints": []})
        else:
            self.page.mouse.move(x0, y0)
            self.page.mouse.down()
            for k in range(1, n + 1):
                self.page.mouse.move(x0 + (x1 - x0) * k / n, y0 + (y1 - y0) * k / n)
                self.page.wait_for_timeout(20)
            if not hold:
                self.page.mouse.up()
        self.wait()

    def press(self, q):
        s = ev(self.page, SPOT, q)
        if not s or not s["w"]:
            self.ok("a button is there: " + q, False)
            return False
        self.tap(s["x"], s["y"])
        return True

    def shot(self, name):
        self.shots["%s_%s" % (self.label, name)] = self.page.screenshot(type="jpeg", quality=78)

    def tool(self, k):
        return ev(self.page, "(t) => window.jhSetTool(t)", k)

    def draw(self, k, a, b):
        n0 = self.st().get("n", 0)
        self.tool(k)
        self.wait(200)
        x0, y0 = self.at(*a)
        x1, y1 = self.at(*b)
        self.drag(x0, y0, x1, y1)
        s, d = self.st(), ev(self.page, LAST)
        good = s.get("n") == n0 + 1 and d and d["kind"] == k
        self.ok("%s placed by one press, drag and release" % k, good, None if good else {"n0": n0, "s": s, "d": d})
        return d if good else None

    def clear(self):
        ev(self.page, CLEAR)
        self.wait()

    def close(self):
        mine = [e for e in self.errs if "drawpro" in e.lower() or "jhdraw" in e.lower() or "jhdp" in e.lower()]
        self.r.kv(**{self.label + "_script_errors": len(self.errs), self.label + "_first": self.errs[:3]})
        if mine:
            self.fails.append("%s: script error in the drawing tools: %s" % (self.label, mine[0]))
        self.ctx.close()


def common(t):
    """what a mouse and a finger both do"""
    s = t.st()
    if not t.ok("version 2 of the tools is running", s.get("ready") and str(s.get("v", "")).startswith("2"), {"v": s.get("v"), "bars": s.get("bars"), "box": s.get("box")}):
        return False
    t.clear()
    d = t.draw("trend", (0.22, 0.62), (0.58, 0.34))
    if not d:
        return False
    i = d["id"]
    s = t.st()
    t.ok("the new line is selected with its bar open and the tool put down", s.get("sel") == i and bool(s.get("bar")) and s.get("tool") == "cursor", {"sel": s.get("sel"), "bar": s.get("bar"), "tool": s.get("tool")})
    t.ok("the line is the orange it was made in", d.get("color") == "#f7931a", d.get("color"))
    t.shot("01_trend_selected")
    p0 = ev(t.page, XY, i)
    b = s["box"]
    mx, my = b["x"] + (p0[0][0] + p0[1][0]) / 2, b["y"] + (p0[0][1] + p0[1][1]) / 2
    t.drag(mx, my, mx + 20, my + 50)
    p1 = ev(t.page, XY, i)
    t.ok("dragging the line moves both ends together", abs(p1[0][0] - p0[0][0] - 20) < 4 and abs(p1[1][1] - p0[1][1] - 50) < 4, {"from": p0, "to": p1})
    t.drag(b["x"] + p1[1][0], b["y"] + p1[1][1], b["x"] + p1[1][0] + 14, b["y"] + p1[1][1] - 40)
    p2 = ev(t.page, XY, i)
    t.ok("dragging an end moves only that end", abs(p2[0][0] - p1[0][0]) < 2 and abs(p2[1][1] - p1[1][1] + 40) < 4, {"from": p1, "to": p2})
    # colour and thickness from the bar
    ev(t.page, "(id) => window.jhDrawCore.sel(id)", i)
    t.wait()
    t.press('#jhdp-bar [data-a="color"]')
    t.shot("02_colour")
    t.press('#jhdp-pop [data-c="#2962ff"], #jhdp-pop .grid i:nth-child(17)')
    t.press('#jhdp-bar [data-a="width"]')
    t.press('#jhdp-pop [data-w="3"]')
    q = ev(t.page, ONE, i)
    t.ok("colour and thickness change from the bar", q.get("w") == 3 and q.get("color") != d.get("color"), {"w": q.get("w"), "color": q.get("color")})
    # undo and redo
    h = t.st().get("hist") or {}
    if t.touch:
        t.press('#jhdp-bar [data-a="more"]')
        t.shot("03_more")
        t.press('#jhdp-pop [data-a="undo"]')
    else:
        t.page.keyboard.press("Control+z")
    t.wait()
    q = ev(t.page, ONE, i)
    t.ok("undo takes back the last change", q and q.get("w") != 3, {"before": h, "after": t.st().get("hist"), "w": q and q.get("w")})
    # settings window: Cancel puts everything back, Ok keeps
    ev(t.page, "(id) => window.jhDrawCore.sel(id)", i)
    t.wait()
    t.press('#jhdp-bar [data-a="set"]')
    t.ok("the settings window opens", bool(ev(t.page, SPOT, "#jhdp-dlg .dx")))
    t.shot("04_settings")
    before = ev(t.page, ONE, i)
    ev(t.page, "() => { const e = document.querySelector('#jhdp-dlg input[type=range]'); if (e) { e.value = 30; e.dispatchEvent(new Event('input', {bubbles: true})); e.dispatchEvent(new Event('change', {bubbles: true})); } }")
    t.wait()
    mid = ev(t.page, ONE, i)
    t.press("#jhdp-dlg [data-x]")
    after = ev(t.page, ONE, i)
    strip = lambda o: {k: v for k, v in (o or {}).items() if v is not None}
    t.ok("Cancel in the settings window puts everything back", strip(after) == strip(before), {"before": before, "mid": mid, "after": after})
    t.clear()
    return True


def look(t):
    """the main tools, each on its own part of the chart"""
    t.clear()
    f = t.draw("fib", (0.10, 0.66), (0.36, 0.22))
    if f:
        q = ev(t.page, STROKES, f["id"])
        t.ok("fib levels are labelled with ratio and price", any("0.618" in x for x in q["t"]), q)
    t.shot("05_fib")
    t.clear()
    t.tool("longpos")
    t.wait(200)
    t.tap(*t.at(0.35, 0.45))
    d = ev(t.page, LAST)
    t.ok("a long position lands with one click, stop and target set", d and d["kind"] == "longpos" and d.get("stop") is not None and len(d["points"]) == 2, d)
    t.shot("06_long_position")
    t.clear()
    r0 = t.draw("rect", (0.10, 0.30), (0.34, 0.55))
    pr = t.draw("prange", (0.44, 0.62), (0.60, 0.28))
    if r0:
        ev(t.page, "(id) => window.jhDrawCore.sel(id)", r0["id"])
        t.wait()
    t.shot("07_rect_and_price_range")
    t.clear()
    t.tool("channel")
    t.wait(200)
    a, b = t.at(0.10, 0.60), t.at(0.40, 0.40)
    t.drag(a[0], a[1], b[0], b[1])
    t.tap(*t.at(0.30, 0.70))
    d = ev(t.page, LAST)
    t.ok("the channel is finished", d and d["kind"] == "channel" and len(d["points"]) == 3, d)
    t.shot("08_channel")
    t.clear()
    t.tool("text")
    t.wait(200)
    t.tap(*t.at(0.30, 0.35))
    if t.touch:
        t.wait(300)
    t.page.keyboard.type("Buy zone", delay=25)
    t.wait()
    t.shot("09_text_typing")
    t.tap(*t.at(0.75, 0.62))                                        # above the phone's bar
    d = ev(t.page, LAST)
    t.ok("text is typed on the chart itself", d and d["kind"] == "text" and (d.get("label") or d.get("text")) == "Buy zone", d)
    t.clear()


def old_main(t):
    """drawings saved on the main chart before version 2: still there, same look, and they can be moved and changed"""
    q = ev(t.page, "() => window.jhDrawCore.drawings().map(d => [d.id, d.kind, d.v || 1])")
    t.ok("drawings saved on the main chart before are still there", [x[0] for x in q or []] == [d["id"] for d in OLD_MAIN], q)
    t.shot("00_old_drawings")
    i = OLD_MAIN[0]["id"]
    s = ev(t.page, STROKES, i)
    t.ok("an old line keeps its own colour", s and "#39ff14" in s["s"], s)
    a, b = ev(t.page, XY, i), t.st()["box"]
    x, y = b["x"] + a[0][0] + (a[1][0] - a[0][0]) * 0.2, b["y"] + a[0][1] + (a[1][1] - a[0][1]) * 0.2      # clear of the fib's lines
    t.drag(x, y, x, y + 40)
    c = ev(t.page, XY, i)
    t.ok("an old line can be moved", abs(c[0][1] - a[0][1] - 40) < 4 and t.st().get("sel") == i, {"from": a, "to": c})
    t.press('#jhdp-bar [data-a="width"]')
    t.press('#jhdp-pop [data-w="4"]')
    t.ok("and changed from the bar", (ev(t.page, ONE, i) or {}).get("w") == 4)


def desktop(t):
    old_main(t)
    if not common(t):
        return
    look(t)
    # click, move, click works as well
    n0 = t.st()["n"]
    t.tool("trend")
    t.tap(*t.at(0.2, 0.5))
    x, y = t.at(0.45, 0.42)
    t.page.mouse.move(x - 40, y)
    t.tap(x, y)
    t.ok("click, move, click places a line too", t.st()["n"] == n0 + 1)
    t.page.keyboard.press("Delete")
    t.wait()
    t.ok("Delete removes the selected drawing", t.st()["n"] == n0)
    # with a tool in hand the icons over the chart still work, and the tool stays in hand
    t.tool("trend")
    f0 = ev(t.page, "() => window.jhGetView().mode")
    t.press("#legend [data-q='unit:pc1']")
    t.wait(1500)
    f1 = ev(t.page, "() => window.jhGetView().mode")
    t.ok("an icon over the chart works with a tool in hand", f0 != f1 and t.st().get("tool") == "trend" and not t.st()["dbg"].get("place"), {"before": f0, "after": f1, "tool": t.st().get("tool")})
    t.tool("cursor")
    t.press("#legend [data-q='unit:pc1']")
    t.wait(1500)
    # the lists beside the rail
    ev(t.page, "() => { document.documentElement.classList.add('jhrk-tools'); const e = document.querySelector('#rail'); if (e) e.dispatchEvent(new MouseEvent('mouseenter', {bubbles: true})); }")
    t.page.mouse.move(3, 420)
    t.wait(900)
    rail = ev(t.page, "() => { const r = document.getElementById('rail').getBoundingClientRect(); return {l: r.left, w: r.width, b: [...document.querySelectorAll('#rail button')].map(b => [b.id || b.dataset.g || '', b.title || b.getAttribute('aria-label') || '', Math.round(b.getBoundingClientRect().left), Math.round(b.getBoundingClientRect().top)])}; }")
    t.r.kv(rail=json.dumps(rail)[:1500])
    t.shot("10_rail")
    gi = ev(t.page, "() => { const b = [...document.querySelectorAll('#rail button')].find(b => /line|trend/i.test(b.title || b.getAttribute('aria-label') || '')); if (!b) return null; const r = b.getBoundingClientRect(); return {x: r.left + r.width - 5, y: r.top + r.height - 5}; }")
    if gi and gi["x"] > 0:
        t.page.mouse.move(gi["x"], gi["y"])
        t.wait(500)
        t.page.mouse.click(gi["x"], gi["y"], button="right")
        t.wait(700)
        if not ev(t.page, "() => { const f = document.getElementById('fly'); return f && f.getBoundingClientRect().width > 50; }"):
            t.page.mouse.click(gi["x"], gi["y"])
            t.wait(700)
    t.shot("11_tool_list")
    fly = ev(t.page, "() => { const f = document.getElementById('fly'); return f ? {w: f.getBoundingClientRect().width, h: [...f.querySelectorAll('.lab')].map(x => x.textContent), n: f.querySelectorAll('button[data-t]').length} : null; }")
    t.ok("the tool list has headings", fly and len(fly["h"]) >= 2, fly)
    t.page.mouse.move(700, 450)
    t.page.keyboard.press("Escape")
    t.clear()


def phone(t):
    if not common(t):
        return
    look(t)
    t.tool("hline")
    t.tap(*t.at(0.5, 0.75))
    t.shot("10_hline")
    t.clear()
    if t.press("#jhrk-tab"):
        t.wait(500)
        t.ok("the pencil tab opens the tool sheet", bool(t.st().get("dbg", {}).get("sheet")))
        t.shot("12_sheet")
        ev(t.page, "() => { const e = document.querySelector('#jhdp-sheet [data-t=\"ray\"]'); if (e) e.scrollIntoView({block: 'center'}); }")
        t.wait()
        t.press('#jhdp-sheet .tb[data-t="ray"]')
        s = t.st()
        t.ok("picking a tool in the sheet puts it in hand", s.get("tool") == "ray", s.get("tool"))
        t.shot("13_done_button")
        t.press("#jhdp-done")
        t.ok("Done puts the tool down", t.st().get("tool") == "cursor")
    t.clear()


OLD_MAIN = [
    {"id": "m1", "kind": "trend", "points": [{"time": 1785250000, "price": 700}, {"time": 1793000000, "price": 745}], "color": "#39ff14", "cpick": True, "w": 2},
    {"id": "m2", "kind": "fib", "points": [{"time": 1780300000, "price": 715}, {"time": 1784000000, "price": 755}]},
    {"id": "m3", "kind": "longpos", "points": [{"time": 1794000000, "price": 730}, {"time": 1796000000, "price": 760}], "stop": 715},
    {"id": "m4", "kind": "text", "points": [{"time": 1788000000, "price": 770}], "label": "Saved text"}]
OLD_KIT = {"jh-dk-v1:SPY": json.dumps([
    {"id": "o1", "k": "trend", "pts": [{"t": 1785250000, "p": 720}, {"t": 1793000000, "p": 760}], "color": "#39ff14"},
    {"id": "o2", "k": "fib", "pts": [{"t": 1780300000, "p": 700}, {"t": 1784000000, "p": 750}]},
    {"id": "o3", "k": "longp", "pts": [{"t": 1794000000, "p": 730}, {"t": 1796000000, "p": 760}], "stop": 715},
    {"id": "o4", "k": "reg", "pts": [{"t": 1786000000, "p": 700}, {"t": 1790000000, "p": 750}]},
    {"id": "o5", "k": "note", "pts": [{"t": 1788000000, "p": 700}], "text": "Kept note", "color": "#ffb000"}])}


def second(t):
    """the second chart: the drawings kept there before, then the same steps as on the main one"""
    ev(t.page, "() => { const e = window.jhDrawCore && window.jhDrawCore.el(); if (e) e.scrollIntoView({block: 'center'}); return 1; }")
    t.wait(600)
    old = ev(t.page, "() => ({d: (window.jhDrawCore && window.jhDrawCore.drawings() || []).map(d => [d.id, d.kind, d.label || '', d.color || '']), v1: !!localStorage.getItem('jh-dk-v1:SPY'), sym: window.jhDrawCore && window.jhDrawCore.opts().symbol, svg: document.querySelectorAll('.jhdk-svg [data-dp]').length})")
    t.ok("drawings kept on the second chart before are still there", old and [d[0] for d in old["d"]] == ["o1", "o2", "o3", "o4", "o5"] and old["v1"] and old["svg"] == 5, old)
    ev(t.page, "() => window.jhDrawCore.chart() && window.jhDrawCore.sel('o3')")
    t.wait()
    t.shot("00_old_drawings")
    if not common(t):
        return
    look(t)
    b = ev(t.page, "() => { const b = document.querySelector('#jhdk-rail [data-grp=\"tr\"]'); if (!b) return null; b.dispatchEvent(new MouseEvent('contextmenu', {bubbles: true, cancelable: true})); return document.querySelectorAll('#jhdk-fly .it').length; }")
    t.wait()
    t.shot("11_tool_list")
    t.ok("the rail's list has the main chart's lines, channels and pitchforks", b == 18, b)
    ev(t.page, "() => { const f = document.getElementById('jhdk-fly'); if (f) f.style.display = 'none'; }")
    n = t.draw("rect", (0.2, 0.3), (0.4, 0.5))
    t.tool("eraser")
    x, y = t.at(0.2, 0.4)
    t.tap(x, y)
    t.ok("the eraser takes a drawing away", n and not ev(t.page, ONE, n["id"]))
    t.tool("cursor")
    if t.touch and t.press('#jhdk-bar [data-act="sheet"]'):
        t.ok("Draw opens the tool sheet", bool(t.st().get("dbg", {}).get("sheet")))
        t.shot("12_sheet")
        t.press('#jhdp-sheet [data-o="x"]')
    t.clear()


def go(name, js, wait=None, out=None, part=None):
    shots, fails = {}, []
    with report(name) as r:
        if wait:
            r.section("0. wait for the deploy")
            live = False
            for _ in range(80):
                if wait in p8040.get("/" + FILE):
                    live = True
                    break
                time.sleep(20)
            r.kv(deployed=live)
            if not live:
                fails.append("deploy not seen")
        sp = p8040.ensure_playwright(r.log)
        with sp() as p:
            br = p8040.launch(p, r.log)
            big = {"viewport": {"width": 1440, "height": 900}}
            small = {"viewport": {"width": 390, "height": 844}, "is_mobile": True, "has_touch": True, "device_scale_factor": 2}
            pro = {"url": "%s/chart-pro.html?s=%s&tf=%s&nocache=%d", "old": OLD_KIT}
            for label, fn, vp, kw in (("desktop", desktop, big, {"old": {"jh-chart-drawings": json.dumps({"SPY": OLD_MAIN})}}), ("phone", phone, small, {}), ("second", second, big, pro), ("secondphone", second, small, pro)):
                if part and part != label:
                    continue
                r.section(label)
                t = Run(br, r, label, vp, js, fails, shots, **kw)
                try:
                    fn(t)
                except Exception as e:  # noqa: BLE001
                    fails.append("%s stopped: %s %s" % (label, type(e).__name__, str(e)[:300]))
                    try:
                        t.shot("99_stopped")
                    except Exception:  # noqa: BLE001
                        pass
                t.close()
            br.close()
        for k, img in shots.items():
            if out:
                (out / (k + ".jpg")).write_bytes(img)
                continue
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(fails=fails)
        if fails:
            r.fail("drawing tools: %s" % "; ".join(fails)[:3000])
            sys.exit(1)
        r.ok("Drawing tools version 2 work on desktop and phone")


def local(js_file):
    """the branch's own check (no report, pictures as files): python ops_15200... --local jh-chart-drawpro.js"""
    out = Path("shots")
    out.mkdir(exist_ok=True)
    js = None if js_file == "live" else {f: (Path(js_file).parent / f).read_text() for f in FILES}       # "live": the files the site serves
    go("ops_15200_draw_studio_preview", js, out=out, part=(sys.argv + [None] * 4)[3])


def main():
    if len(sys.argv) > 2 and sys.argv[1] == "--local":
        return local(sys.argv[2])
    subprocess.run(["git", "fetch", "-q", "origin", "draw-studio"], check=True, cwd=str(ROOT))
    js = {f: subprocess.run(["git", "show", "FETCH_HEAD:" + f], check=True, cwd=str(ROOT), capture_output=True).stdout.decode() for f in FILES}
    go("ops_15200_draw_studio_preview", js)


if __name__ == "__main__":
    main()
