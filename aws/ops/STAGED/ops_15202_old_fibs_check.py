"""ops 15202 - read-only browser check of the earlier Fib tools (jh-chart-drawpro.js 2.1.0, jh-chart-pro-draw.js 1.1.0).

Khalid, 2026-12-22 04:32 UTC: "i like old Fib extension retracement better. The ones you had before the update but keep every new
drawing tool just revert the Fibs back". The same clicks are made on the live chart three times: with the tools as they were before
the update, with the update, and with this branch. The shapes drawn before and now have to be the same, one by one. Then the new
bar, undo, templates, the phone sheet, and fibs drawn with the update, on the restored version. Drawings live in this browser only.
"""
import importlib.util
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
_s = importlib.util.spec_from_file_location("p15200", str(ROOT / "aws/ops/STAGED/ops_15200_draw_studio_preview.py"))
b = importlib.util.module_from_spec(_s)
_s.loader.exec_module(b)
ev, report, p8040 = b.ev, b.report, b.p8040

READY = """() => { const K = window.JHDrawKit, C = window.jhDrawCore, svg = document.querySelector('.jhdk-svg'), el = document.getElementById('chart');
  const pro = /chart-pro/.test(location.pathname), box = pro ? svg && svg.parentElement : el; if (!box) return null;
  const r = box.getBoundingClientRect(); let n = 0; try { n = pro ? (C ? C.bars().length : K._geom.times(K._state && window.__H || {}).n || 1) : C.bars().length; } catch (e) { n = pro ? 1 : 0; }
  let w = r.width; try { w = C.chart().timeScale().width(); } catch (e) {}
  return {pro, x: r.left, y: r.top, w: pro ? r.width : w, h: r.height, vh: innerHeight, n, v: (window.JHDrawPro || {}).VERSION || '', dv: (window.JHProDraw || {}).VERSION || '', k: (K || {}).VERSION || ''}; }"""
SET = """(k) => { const old = {fibext: 'fibx', fibtz: 'ftz', fibfan: 'ffan'}; if (window.jhSetTool) return window.jhSetTool(k); return window.JHDrawKit.setTool(old[k] || k); }"""
LIST = """() => { const C = window.jhDrawCore; if (C) return JSON.parse(JSON.stringify(C.drawings())); return JSON.parse(JSON.stringify(window.JHDrawKit._state.drawings)); }"""
WIPE = """() => { const C = window.jhDrawCore; if (C) { C.sel(null); C.drawings().map(d => d.id).forEach(i => C.remove(i)); C.setTool('cursor'); return; } const K = window.JHDrawKit; K._state.drawings = []; K._state.sel = null; K.setTool('cross'); K._render(); }"""
UNSEL = """() => { const C = window.jhDrawCore; if (C) { C.sel(null); return; } const K = window.JHDrawKit; K._state.sel = null; K._render(); }"""
# every line, box, dot and word of the last drawing: place, colour, thickness, text
SHAPES = """() => { const all = document.querySelectorAll('#chart svg [data-dp], .jhdk-svg [data-dp], .jhdk-svg g[data-k]'); const g = all[all.length - 1]; if (!g) return null;
  return [...g.querySelectorAll('line,rect,circle,path,text')].filter(e => !(e.getAttribute('class') || '').includes('jhdk-hit')).map(e => { const a = q => e.getAttribute(q), cs = getComputedStyle(e);
    const o = {t: e.tagName, fill: e.tagName === 'line' ? '' : cs.fill, st: cs.stroke, sw: cs.stroke === 'none' ? '' : cs.strokeWidth, da: cs.strokeDasharray, op: cs.opacity, tx: (e.textContent || '').replace(/\\s+/g, ' ')};
    if (e.tagName === 'text') { o.f = cs.fontSize + ' ' + cs.fontWeight + ' ' + cs.fontFamily; }
    o.xy = ['x', 'y', 'width', 'height', 'x1', 'y1', 'x2', 'y2', 'cx', 'cy', 'r'].map(k => a(k) == null ? null : Math.round(+a(k) * 10) / 10); return o; }); }"""
WAYS = {"fib": [(0.16, 0.66), (0.42, 0.24)], "fibext": [(0.10, 0.62), (0.26, 0.30), (0.40, 0.50)], "fibfan": [(0.14, 0.66), (0.40, 0.36)], "fibtz": [(0.12, 0.60), (0.16, 0.50)],
        "fibch": [(0.14, 0.66), (0.44, 0.30)], "fibarc": [(0.16, 0.30), (0.40, 0.62)], "fibwedge": [(0.14, 0.66), (0.40, 0.36)]}


class Fib(b.Run):
    def st(self):
        q = ev(self.page, READY) or {}
        ok = bool(q.get("w")) and q.get("n", 0) and (q["pro"] or q.get("v"))
        if q.get("pro") and self.want_pro and not q.get("dv"):
            ok = False
        return {"ready": ok, "bars": 99 if ok else 0, "box": q, "v": q.get("v"), "dv": q.get("dv"), "k": q.get("k")}


def make(br, r, label, vp, js, fails, shots, pro, want_pro, old=None):
    Fib.want_pro = want_pro
    url = "%s/chart-pro.html?s=%s&tf=%s&nocache=%d" if pro else "%s/chart.html?s=%s&tf=%s&nocache=%d"
    t = Fib(br, r, label, vp, js, fails, shots, url=url, old=old)
    if pro:
        ev(t.page, "() => { const e = document.querySelector('.jhdk-svg'); if (e) e.parentElement.scrollIntoView({block: 'center'}); }")
        t.wait(700)
    return t


def place(t, k):
    ev(t.page, SET, k)
    t.wait(250)
    for q in WAYS[k]:
        x, y = t.at(*q)
        if not t.touch:
            t.page.mouse.move(x - 9, y - 5)
        t.tap(x, y)
    t.wait(250)
    ds = ev(t.page, LIST)
    if not ds:
        t.shot("not_placed")
        t.r.log("not placed: " + json.dumps(ev(t.page, """(q) => ({q, st: window.JHDrawPro && JHDrawPro.debug.state(), tool: window.jhDrawCore && jhDrawCore.tool(), cls: document.documentElement.className, y: scrollY,
          under: q.map(p => { const e = document.elementFromPoint(p[0], p[1]); return e && (e.tagName + '.' + (e.getAttribute('class') || '') + '#' + e.id + ' in ' + ((e.closest('[id]') || {}).id)); })})""", [list(t.at(*q)) for q in WAYS[k]]))[:900])
    return ds


def same(a, c):
    """the first thing that differs between two lists of shapes, or None"""
    if not a or not c or len(a) != len(c):
        return {"count": [len(a or []), len(c or [])], "before": (a or [])[:2], "now": (c or [])[:2]}
    key = lambda o: json.dumps([o["t"], o["tx"], o["xy"]])
    for x, y in zip(sorted(a, key=key), sorted(c, key=key)):
        near = all((p is None) == (q is None) and (p is None or abs(p - q) <= 0.6) for p, q in zip(x["xy"], y["xy"]))
        if not near or any(x.get(f) != y.get(f) for f in ("t", "fill", "st", "sw", "da", "tx", "f")) or abs(float(x["op"]) - float(y["op"])) > 0.001:
            return {"before": x, "now": y}
    return None


def go(part, live):
    out = Path("shots")
    out.mkdir(exist_ok=True)
    pro, small = part.startswith("second"), part.endswith("phone")
    vp = {"viewport": {"width": 390, "height": 844}, "is_mobile": True, "has_touch": True, "device_scale_factor": 2} if small else {"viewport": {"width": 1440, "height": 900}}
    read = lambda d: {f.name: f.read_text() for f in sorted((ROOT / d).glob("jh-*.js"))}
    now = None if live else {f: (ROOT / f).read_text() for f in b.FILES}
    sets = [("before", read("checks/before")), ("update", read("checks/update")), ("restored", now)]
    kinds = ["fib", "fibext", "fibfan", "fibtz"] + ([] if pro else ["fibch", "fibarc"])
    shots, fails, got, made = {}, [], {}, {}
    with report("ops_15202_old_fibs_check") as r:
        sp = p8040.ensure_playwright(r.log)
        with sp() as p:
            br = p8040.launch(p, r.log)
            for name, js in sets + (sets[:1] + sets[2:] if pro else []):      # the second chart can open with a few bars more or fewer: a second try then
                if name in got and not any(same(got["before"].get(w), got["restored"].get(w)) for k in kinds for w in (k, k + " selected")):
                    break
                again = name in got
                r.section(name)
                t = make(br, r, "%s_%s" % (part, name), vp, js, fails, shots, pro, name != "before")
                r.kv(**{name: t.st()})
                got[name] = {}
                for k in (kinds if name != "update" else ["fib", "fibext"]):
                    ds = place(t, k)
                    if ds or name != "update":                                   # a button lay under the finger there before the repair
                        t.ok("%s is placed" % k, bool(ds) and len(ds) == 1, ds)
                    if name == "update" and ds:
                        made[k] = ds[0]
                    got[name][k + " selected"] = ev(t.page, SHAPES)
                    if k in ("fib", "fibext"):
                        t.shot(k)
                    ev(t.page, UNSEL)
                    if not t.touch:
                        t.page.mouse.move(*t.at(0.7, 0.08))
                    t.wait(250)
                    got[name][k] = ev(t.page, SHAPES)
                    ev(t.page, WIPE)
                    t.wait(200)
                if name == "restored" and not again:
                    after(t, pro, kinds)
                t.close()
            for k in kinds:
                for w in (k, k + " selected"):
                    d = same(got["before"].get(w), got["restored"].get(w))
                    n = len(got["restored"].get(w) or [])
                    (r.ok if d is None else r.warn)("%s %s: %s" % (part, w, "the same as before the update, all %d shapes" % n if d is None else "differs " + json.dumps(d)[:900]))
                    if d is not None:
                        fails.append("%s %s differs" % (part, w))
            # fibs drawn with the update open in the earlier look, beside one drawn before it
            r.section("fibs saved earlier")
            new = {"v": 2, "color": "#f7931a", "w": 2, "style": "solid"}
            made.setdefault("fib", {**new, "kind": "fib", "points": [{"time": 1772744552, "price": 665.51}, {"time": 1782869000, "price": 767.23}]})
            made.setdefault("fibext", {**new, "kind": "fibext", "points": [{"time": 1770418141, "price": 675.11}, {"time": 1776713172, "price": 752.66}, {"time": 1782182800, "price": 704.26}]})
            seed = list(made.values())
            for i, d in enumerate(seed):
                d["id"] = "u%d" % i
            if pro:
                old = {"jh-dk-v2:SPY": json.dumps(seed)}
                old2 = {"jh-dk-v1:SPY": json.dumps([{"id": "o2", "k": "fib", "pts": [{"t": 1780300000, "p": 700}, {"t": 1784000000, "p": 750}]}, {"id": "o3", "k": "fibx", "color": "#ffb000", "pts": [{"t": 1780300000, "p": 700}, {"t": 1784000000, "p": 750}, {"t": 1786000000, "p": 720}]}])}
            else:
                old = {"jh-chart-drawings": json.dumps({"SPY": seed + [b.OLD_MAIN[1]]})}
                old2 = None
            for tag, o in (("saved", old), ("kept", old2)):
                if not o:
                    continue
                t = make(br, r, "%s_%s" % (part, tag), vp, now, fails, shots, pro, True, old=o)
                q = ev(t.page, "() => [...document.querySelectorAll('#chart svg [data-dp], .jhdk-svg [data-dp]')].map(e => ({id: e.dataset.dp, c: [...new Set([...e.querySelectorAll('line')].map(x => x.getAttribute('stroke')))].length, tx: e.querySelectorAll('text').length}))")
                t.ok("fibs saved earlier open with every level in its own colour", q and len(q) >= 2 and all(x["c"] >= 5 and x["tx"] >= 7 for x in q), q)
                t.shot("fibs")
                t.close()
            br.close()
        for k, img in shots.items():
            (out / (k + ".jpg")).write_bytes(img)
        r.kv(fails=fails)
        if fails:
            r.fail("old fibs: %s" % "; ".join(fails)[:2500])
            sys.exit(1)
        r.ok("The earlier fibs are back")


def after(t, pro, kinds):
    """the new bar and what goes with it, on a restored fib"""
    st = lambda: b.ev(t.page, b.STATE) or {}
    one = lambda i: ev(t.page, b.ONE, i)
    ds = place(t, "fib")
    i = ds[0]["id"]
    s = st()
    t.ok("the new bar opens over the fib", s.get("sel") == i and "color" in (s.get("bar") or []) and "del" in s["bar"] and "levels" not in s["bar"], s.get("bar"))
    x, y = [ev(t.page, b.XY, i)[1][j] + s["box"][("x", "y")[j]] for j in (0, 1)]
    t.drag(x, y, x + 24, y - 30)
    a = ev(t.page, b.XY, i)[1]
    t.ok("an end can be dragged", abs(a[1] + s["box"]["y"] - y + 30) < 16, {"from": y, "to": a[1] + s["box"]["y"]})
    t.press('#jhdp-bar [data-a="width"]')
    t.press('#jhdp-pop [data-w="4"]')
    t.press('#jhdp-bar [data-a="color"]')
    t.press('#jhdp-pop .grid i:nth-child(17)')
    q, sh = one(i), ev(t.page, SHAPES)
    lines = [z for z in sh if z["t"] == "line" and z["da"] == "none"]
    t.ok("colour and thickness still work on it", q.get("w") == 4 and len({z["st"] for z in lines}) == 1 and lines[0]["sw"] in ("4px", "3.5px"), {"d": q, "l": lines[:2]})
    t.shot("restyled")
    if t.touch:
        t.press('#jhdp-bar [data-a="more"]')
        t.press('#jhdp-pop [data-a="undo"]')
    else:
        t.page.keyboard.press("Control+z")
    t.wait()
    t.ok("undo takes the colour back", (one(i) or {}).get("color") != q.get("color"), one(i))
    ev(t.page, "(id) => window.jhDrawCore.sel(id)", i)
    t.wait()
    t.press('#jhdp-bar [data-a="set"]')
    t.ok("the settings window opens", bool(ev(t.page, b.SPOT, "#jhdp-dlg .dx")))
    t.shot("settings")
    t.press("#jhdp-dlg [data-tplb]")
    ev(t.page, "() => { const e = document.getElementById('jhdp-tname'); e.value = 'Thick'; }")
    t.press("#jhdp-pop [data-tsave]")
    t.press("#jhdp-dlg [data-ok]")
    ev(t.page, WIPE)
    ev(t.page, "() => localStorage.removeItem('jh-dp-style')")
    ds = place(t, "fib")
    if not ds:
        t.ok("a fib is placed after the settings window", False)
        return
    i = ds[0]["id"]
    if t.touch:
        t.press('#jhdp-bar [data-a="more"]')
        t.press('#jhdp-pop [data-a="tpl"]')
    else:
        t.press('#jhdp-bar [data-a="tpl"]')
    t.press('#jhdp-pop [data-tpl="Thick"]')
    q = one(i)
    t.ok("a saved template goes on it and it stays the earlier fib", q.get("w") == 4 and not q.get("v"), q)
    t.press('#jhdp-bar [data-a="del"]')
    t.ok("Delete on the bar removes it", not one(i))
    # one press, drag and release still works, and a new tool keeps its new look
    d = t.draw("fib", (0.16, 0.66), (0.42, 0.24)) if False else None
    ev(t.page, SET, "fib")
    t.wait(200)
    a, c = t.at(0.16, 0.66), t.at(0.42, 0.24)
    t.drag(a[0], a[1], c[0], c[1])
    d = ev(t.page, LIST)
    t.ok("one drag places it as well", len(d) == 1 and d[0]["kind"] == "fib" and not d[0].get("v"), d)
    ev(t.page, WIPE)
    ev(t.page, SET, "trend")
    t.wait(200)
    t.drag(a[0], a[1], c[0], c[1])
    d = ev(t.page, LIST)
    t.ok("other tools keep the new look", len(d) == 1 and d[0].get("v") == 2 and d[0]["color"] == "#f7931a", d)
    ev(t.page, WIPE)
    if t.touch and t.press('#jhdk-bar [data-act="sheet"]' if pro else "#jhrk-tab"):
        t.wait(500)
        ev(t.page, "() => { const e = document.querySelector('#jhdp-sheet [data-t=\"fib\"]'); if (e) e.scrollIntoView({block: 'center'}); }")
        t.wait()
        t.press('#jhdp-sheet .tb[data-t="fib"]')
        for q in WAYS["fib"]:
            t.tap(*t.at(*q))
        d = ev(t.page, LIST)
        t.ok("the phone's tool sheet places it", len(d) == 1 and d[0]["kind"] == "fib", d)
        ev(t.page, WIPE)


if __name__ == "__main__":
    go(sys.argv[1], len(sys.argv) > 2 and sys.argv[2] == "live")
