"""ops 15203 - read-only browser check that every drawing tool stays on the chart (jh-chart-drawpro.js 2.1.0).

Khalid, 2026-12-22 04:43 UTC: "The support area and resistence area tools draw on the chart but dont stay on the chart. They kinda like
vanish". Every tool is put down with a finger (phone) or a mouse (desktop) on the main or the second chart, at places between two bars,
and has to be on the chart right away, some seconds later, after a price change, after zooming and moving, on another interval, back on
the first one, after another symbol, and after the page is opened again. Drawings live in this test browser only.

    ops_15203... <desktop|phone|second|secondphone> [live]     live = the files the site serves, else the ones in this checkout
"""
import importlib.util
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
_s = importlib.util.spec_from_file_location("p15200", str(ROOT / "aws/ops/STAGED/ops_15200_draw_studio_preview.py"))
b = importlib.util.module_from_spec(_s)
_s.loader.exec_module(b)
ev, report, p8040 = b.ev, b.report, b.p8040

# is the drawing on the chart: its own group of shapes has a size and touches the chart. Two tools are drawn by the chart itself without
# a name on them: there the chart's picture has to change when the drawing's points are taken away for a moment.
SEEN = """(ids) => { const C = window.jhDrawCore, EL = C.el ? C.el() : document.getElementById('chart'), box = EL.getBoundingClientRect(), out = {};
  const pic = () => { C.redraw(); return [...EL.querySelectorAll('svg')].map(s => s.innerHTML).join('').length; };
  (C.drawings() || []).filter(d => !ids || ids.includes(d.id)).forEach(d => {
    const g = [...document.querySelectorAll('svg [data-dp="' + d.id + '"]')].filter(e => e.querySelector('line,path,rect,polygon,polyline,ellipse,circle,text,image'));
    if (!g.length && (d.kind === 'frvp' || d.kind === 'regtrend')) { const a = pic(), p = d.points; d.points = []; const z = pic(); d.points = p; pic(); out[d.id] = a - z > 60 ? 'on' : 'gone'; return; }
    if (!g.length) { out[d.id] = 'gone'; return; }
    const on = g.some(e => [...e.querySelectorAll('line,path,rect,polygon,polyline,ellipse,circle,text,image')].some(q => { const r = q.getBoundingClientRect(), s = getComputedStyle(q);
      return r.width + r.height > 1 && s.visibility !== 'hidden' && s.display !== 'none' && r.right > box.left && r.left < box.right && r.bottom > box.top && r.top < box.bottom; }));
    out[d.id] = on ? 'on' : 'off to the side'; });
  return out; }"""
ALL = "() => (window.jhDrawCore.drawings() || []).map(d => ({id: d.id, kind: d.kind, points: d.points, v: d.v, label: d.label, text: d.text}))"
BARS = "() => { const q = window.jhDrawCore.bars(); return q.length ? [q.length, q[0].time, q[q.length - 1].time, q[q.length - 1].close].join() : ''; }"
UNDER = "([x, y]) => { const e = document.elementFromPoint(x, y), C = window.jhDrawCore, el = C.el ? C.el() : document.getElementById('chart'); return e ? {on: e.tagName + '.' + (e.getAttribute('class') || '') + '#' + e.id, up: e.closest('[id]') && e.closest('[id]').id, inside: el.contains(e)} : null; }"
# a new price for the bar that is still open, the way a live quote changes it
PRICE = """() => { const C = window.jhDrawCore, q = C.bars(), z = q[q.length - 1], s = C.series(); let how = 'redraw';
  try { s.update({time: z.time, open: z.open, high: Math.max(z.high, z.close * 1.004), low: z.low, close: z.close * 1.004}); how = 'new price'; } catch (e) {}
  C.redraw(); return how; }"""
SEVEN = [(0.13, 0.62), (0.22, 0.44), (0.31, 0.56), (0.40, 0.36), (0.49, 0.53), (0.58, 0.41), (0.67, 0.60)]
AREAS = ["resz", "supz", "rtop", "rbot"]


class Stay(b.Run):
    def tap(self, x, y):
        super().tap(x, y)

    def wait(self, ms=350):
        self.page.wait_for_timeout(min(ms, 130) if getattr(self, "quick", False) else ms)

    def put(self, k, need, i):
        """one tool, put down like a person does; returns the drawing or None"""
        self.tool(k)
        self.page.wait_for_timeout(240)
        dx, dy = (i % 7) * 0.006, (i % 5) * 0.012
        at = lambda q: self.at(q[0] + dx, q[1] + dy)
        n0 = len(ev(self.page, ALL) or [])
        if k in ("brush", "highlight"):
            a, c = at((0.2, 0.6)), at((0.45, 0.45))
            self.drag(a[0], a[1], c[0], c[1])
        elif need == 99:
            for q in SEVEN[:3] + SEVEN[2:3]:
                self.tap(*at(q))
        elif need == 2 and i % 2:                                      # every other one in a single press, drag and release
            a, c = at(SEVEN[0]), at(SEVEN[3])
            self.drag(a[0], a[1], c[0], c[1])
        else:
            for q in SEVEN[:need] if need > 1 else [SEVEN[2]]:
                self.tap(*at(q))
        if (ev(self.page, "() => window.JHDrawPro.debug.state().editing")):
            self.page.keyboard.type("Hello")
            self.tap(*self.at(0.9, 0.7))
        ds = ev(self.page, ALL) or []
        if len(ds) != n0 + 1 or ds[-1]["kind"] != k:
            self.ok("%s is put down" % k, False, {"n": [n0, len(ds)], "last": ds[-1:], "under": [ev(self.page, UNDER, list(at(q))) for q in SEVEN[:min(need, 7)]], "st": ev(self.page, "() => window.JHDrawPro.debug.state()")})
            self.tool("cursor")
            return None
        return ds[-1]

    def check(self, when, ids, soft=False):
        s = ev(self.page, SEEN, list(ids)) or {}
        bad = {ids[i]: s.get(i, "not saved") for i in ids if s.get(i) != "on"}
        if soft:
            self.r.log("%s %s: %s" % (self.label, when, "all %d there" % len(ids) if not bad else json.dumps(bad)))
            return bad
        self.ok("%s: all %d drawings are on the chart" % (when, len(ids)), not bad, bad or None)
        return bad

    def settle(self, was):
        """wait until other bars are on the chart"""
        for _ in range(50):
            self.page.wait_for_timeout(500)
            q = ev(self.page, BARS)
            if q and q.split(",")[:3] != (was or "").split(",")[:3]:
                break
        self.page.wait_for_timeout(1800)
        self.year()

    def year(self):
        """the second chart shows a short stretch of its newest bars after a change; bring the stretch with the drawings back into view"""
        ev(self.page, """() => { try { const H = window.JHDrawKit._in.layer().H, C = window.jhDrawCore, q = C.bars(), d = C.drawings(); if (!window.JHProDraw || !d.length) return;
          const a = Math.min(...d.flatMap(z => z.points.map(p => p.time))); let i = q.findIndex(z => z.time >= a); H.chart.timeScale().setVisibleLogicalRange({from: Math.max(0, i - 8), to: q.length + 4}); C.redraw(); } catch (e) {} }""")
        self.page.wait_for_timeout(500)

    def tf(self, pro, name):
        was = ev(self.page, BARS)
        if pro:
            q = {"1wk": "[data-span=week][data-days='1825']", "1d": "[data-span=day][data-days='250']", "1h": "[data-span=hour]"}[name]
            ev(self.page, "(q) => document.querySelector('.tf-btn' + q).click()", q)
        else:
            ev(self.page, "(t) => window.jhSetTf(t)", {"1wk": "1w", "1d": "1d", "1h": "1h"}[name])
        self.settle(was)

    def symbol(self, pro, s):
        was = ev(self.page, BARS)
        ev(self.page, "([p, s]) => { if (p) ChartController.loadTicker(s); else window.jhGoSymbol(s); }", [pro, s])
        self.settle(was)

    def zoom(self):
        x, y = self.at(0.55, 0.45)
        if self.touch:
            f = lambda k, w: self.cdp.send("Input.dispatchTouchEvent", {"type": k, "touchPoints": [{"x": x - w, "y": y, "id": 0}, {"x": x + w, "y": y, "id": 1}] if w else []})
            f("touchStart", 90)
            for w in range(84, 54, -6):
                f("touchMove", w)
                self.page.wait_for_timeout(25)
            f("touchEnd", 0)
        else:
            self.page.mouse.move(x, y)
            for _ in range(3):
                self.page.mouse.wheel(0, 180)
                self.page.wait_for_timeout(80)
        self.page.wait_for_timeout(500)
        a, c = self.at(0.86, 0.9), self.at(0.78, 0.9)
        ev(self.page, "() => window.jhDrawCore.sel(null)")
        self.drag(a[0], a[1], c[0], c[1])
        self.page.wait_for_timeout(500)


def start(br, r, label, vp, js, fails, shots, pro, old=None):
    t = Stay(br, r, label, vp, js, fails, shots, url=("%s/chart-pro.html" if pro else "%s/chart.html") + "?s=%s&tf=%s&nocache=%d", old=old)
    if pro:
        for _ in range(20):
            if ev(t.page, "() => !!window.JHProDraw"):
                break
            t.page.wait_for_timeout(500)
        ev(t.page, "() => { const e = document.querySelector('.jhdk-svg'); if (e) e.parentElement.scrollIntoView({block: 'center'}); }")
        t.page.wait_for_timeout(700)
    b.ev(t.page, b.CLEAR) if not old else None
    return t


def go(part, live):
    out = Path("shots")
    out.mkdir(exist_ok=True)
    pro, small = part.startswith("second"), part.endswith("phone")
    vp = {"viewport": {"width": 390, "height": 844}, "is_mobile": True, "has_touch": True, "device_scale_factor": 2} if small else {"viewport": {"width": 1440, "height": 900}}
    now = None if live else {f: (ROOT / f).read_text() for f in b.FILES}
    was = {f.name: f.read_text() for f in sorted((ROOT / "checks/update").glob("jh-*.js"))}
    shots, fails, saved = {}, [], []
    with report("ops_15203_drawings_stay_check") as r:
        sp = p8040.ensure_playwright(r.log)
        with sp() as p:
            br = p8040.launch(p, r.log)
            if was and not live:
                r.section("with the update, before the repair")
                t = start(br, r, part + "_update", vp, was, [], shots, pro)
                ids = {}
                for i, k in enumerate(AREAS):
                    d = t.put(k, 2 if k in ("resz", "supz") else 3, i)
                    if d:
                        ids[d["id"]] = k
                        saved.append(d)
                    if k == "supz":
                        t.shot("areas_right_after")
                t.check("right away", ids, True)
                t.page.wait_for_timeout(3000)
                t.check("after 3 seconds", ids, True)
                t.shot("areas")
                t.close()
            r.section("now")
            if small and pro:
                t = start(br, r, part, vp, now, [], shots, pro)
                t.tool("trend")
                t.page.wait_for_timeout(400)
                for y in (0.1, 0.16, 0.2, 0.24, 0.3, 0.36, 0.5, 0.66, 0.8):
                    q = t.at(0.42, y)
                    r.log("under the finger at %.2f (%d,%d): %s" % (y, q[0], q[1], json.dumps(ev(t.page, UNDER, list(q)))))
                t.shot("tool_in_hand")
                t.ctx.close()
            t = start(br, r, part, vp, now, fails, shots, pro)
            own = ev(t.page, "() => { const D = window.JHDrawPro, bar = window.JHDrawKit && window.JHProDraw ? Object.keys(window.JHDrawKit.TOOLS) : null; return Object.entries(D.OWN).filter(q => !bar || bar.includes(q[0])); }") or []
            r.kv(version=t.st().get("v"), tools=len(own))
            t.ok("every tool is offered", len(own) >= (60 if pro else 64), len(own))
            own.sort(key=lambda q: q[0] not in AREAS)
            ids = {}
            t.quick = True
            for i, (k, need) in enumerate(own):
                d = t.put(k, need, i)
                if not d:
                    continue
                ids[d["id"]] = k
                s = (ev(t.page, SEEN, [d["id"]]) or {}).get(d["id"])
                if s != "on":
                    t.ok("%s is on the chart once it is put down" % k, False, {"seen": s, "d": d})
                if k == "supz" or i == 3:
                    t.page.wait_for_timeout(1500)
                    t.check("the areas after a moment", ids)
                    t.shot("areas_%d" % i)
            t.quick = False
            ev(t.page, "() => window.jhDrawCore.sel(null)")
            t.check("right away", ids)
            t.page.wait_for_timeout(9000)
            t.check("9 seconds later", ids)
            r.kv(price=ev(t.page, PRICE))
            t.page.wait_for_timeout(400)
            t.check("after a price change", ids)
            t.shot("every_tool")
            t.zoom()
            t.check("after zooming and moving", ids)
            t.tf(pro, "1wk")
            t.check("on weekly bars", ids)
            t.shot("weekly")
            t.tf(pro, "1h")
            areas = {i: k for i, k in ids.items() if k in ("resz", "supz")}
            t.check("the areas on hourly bars", areas)
            t.shot("hourly")
            t.tf(pro, "1d")
            t.check("back on daily bars", ids)
            t.symbol(pro, "QQQ")
            t.ok("another symbol starts clean", not ev(t.page, ALL), len(ev(t.page, ALL) or []))
            t.symbol(pro, "SPY")
            t.check("back from another symbol", ids)
            t.open()
            if pro:
                ev(t.page, "() => { const e = document.querySelector('.jhdk-svg'); if (e) e.parentElement.scrollIntoView({block: 'center'}); }")
                t.page.wait_for_timeout(700)
            t.year()
            t.check("after opening the page again", ids)
            t.shot("reopened")
            t.close()
            if saved:
                r.section("areas drawn since the update")
                t = start(br, r, part + "_saved", vp, now, fails, shots, pro, old={"jh-dk-v2:SPY": json.dumps(saved)} if pro else {"jh-chart-drawings": json.dumps({"SPY": saved})})
                t.check("areas that had vanished", {d["id"]: d["kind"] for d in saved})
                t.shot("areas")
                t.close()
            br.close()
        for k, img in shots.items():
            (out / (k + ".jpg")).write_bytes(img)
        r.kv(fails=fails)
        if fails:
            r.fail("drawings stay: %s" % "; ".join(fails)[:2500])
            sys.exit(1)
        r.ok("Every drawing stays on the chart")


if __name__ == "__main__":
    go(sys.argv[1], len(sys.argv) > 2 and sys.argv[2] == "live")
