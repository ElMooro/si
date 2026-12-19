"""ops 12000 - live proof: tools category icons under GO and drag to reorder (Khalid, 2026-12-19 15:22 UTC: "Put an icon for each
tools category below go and other icosn also i should be able to drag and change icons location").

In a real browser on justhodl.ai (desktop 1440 with a mouse, phone 390 with touch): the side drawer shows GO, then Chart and one icon
per tools category (Risk tools, Timing tools, Picking models, Score & alerts, Allocation, Turns & cycles); a press on a category
opens its pages under the icons; a mouse drag (desktop) or a press-and-hold then drag (phone) moves an icon; the order is kept after
a reload; a plain tap still opens; "Default icon order" puts it back. Screenshots in SHOT blocks. Changes nothing on the server.
"""
from pathlib import Path
import base64
import importlib.util
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
safe_eval = p8040.safe_eval

NAME = "ops_12000_tool_icons_drag_live"
BASE = "https://justhodl.ai"
PAGE = BASE + "/pick-models.html"
DEFAULT = ["home", "t-risk", "t-timing", "t-picks", "t-score", "t-alloc", "t-turns"]
TILES = "() => [].slice.call(document.querySelectorAll('#jhnav-tiles .jhnav-tile')).map(t => t.getAttribute('data-icon'))"
REC = "() => { try { return JSON.parse(localStorage.getItem('jh_navicons') || 'null'); } catch (e) { return null; } }"
BOX = """(id) => { const t = document.querySelector('#jhnav-tiles .jhnav-tile[data-icon="' + id + '"]'); if (!t) return null;
  const r = t.getBoundingClientRect(); return {x: r.left + r.width / 2, y: r.top + r.height / 2, w: r.width, h: r.height}; }"""
PANEL = """() => { const p = document.querySelector('.jhnav-tpanel'); if (!p) return null;
  return {title: (p.querySelector('.jhnav-tph') || {}).textContent || '', links: p.querySelectorAll('.jhnav-tlink').length}; }"""


def open_drawer(page, phone):
    for _ in range(40):
        if safe_eval(page, "() => !!document.querySelector('#jhnav-tiles .jhnav-tile')") is True:
            break
        page.wait_for_timeout(500)
    if phone:
        page.tap(".jhnav-handle")
    else:
        page.keyboard.press("Control+b")
    page.wait_for_timeout(700)
    return safe_eval(page, "() => document.getElementById('jhnav-drawer').classList.contains('jhnav-open')") is True


def touch(cdp, kind, x, y):
    pts = [] if kind == "touchEnd" else [{"x": x, "y": y, "id": 1, "radiusX": 4, "radiusY": 4, "force": 1}]
    cdp.send("Input.dispatchTouchEvent", {"type": kind, "touchPoints": pts})


with report(NAME) as r:
    fails, shots = [], {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    r.section("1. site serves the new files")
    live = False
    for _ in range(60):
        try:
            if "JHToolCats" in p8040.get("/jh-tool-cats.js") and "jhnav-tiles" in p8040.get("/jh-nav-drawer.js") \
                    and "overflow-wrap:anywhere" in p8040.get("/jh-nav-drawer.js"):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(30)
    if not check(live, "justhodl.ai serves jh-tool-cats.js and the side drawer with the icon tiles"):
        sys.exit(1)

    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, vw, vh, phone in (("desktop", 1440, 900, False), ("phone-390", 390, 844, True)):
            r.section(name)
            kw = dict(viewport={"width": vw, "height": vh})
            if phone:
                kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
            ctx = br.new_context(**kw)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:160]))
            page.goto(PAGE, wait_until="domcontentloaded", timeout=90000)
            page.evaluate("() => { try { localStorage.removeItem('jh_navicons'); } catch (e) {} }")
            page.goto(PAGE + "?r=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            check(open_drawer(page, phone), "%s: the side drawer opens" % name)
            tiles = page.evaluate(TILES)
            # 2026-12-19 16:20 UTC: the earnings growth thread added a seventh category (t-earn); read the served list
            dflt = ["home"] + (safe_eval(page, "() => window.JHToolCats ? window.JHToolCats.cats.map(c => c.id) : null") or DEFAULT[1:])
            go_y = page.evaluate("() => { const g = document.querySelector('.jhnav-go'); return g ? g.getBoundingClientRect().bottom : null; }")
            first = page.evaluate(BOX, "home")
            check(tiles == dflt and go_y is not None and first and first["y"] > go_y,
                  "%s: under GO sit Chart and the six tools category icons, in order: %s" % (name, tiles))
            # a press (tap on the phone) opens the category's pages
            if phone:
                page.tap('#jhnav-tiles .jhnav-tile[data-icon="t-picks"]')
            else:
                page.click('#jhnav-tiles .jhnav-tile[data-icon="t-picks"]')
            page.wait_for_timeout(500)
            pan = page.evaluate(PANEL)
            check(pan and "Picking models" in pan["title"] and pan["links"] >= 10, "%s: Picking models opens its pages: %s" % (name, pan))
            shots["%s-1-icons-and-panel" % name] = page.screenshot(type="jpeg", quality=60)
            # drag Turns & cycles onto Chart's place
            a, b = page.evaluate(BOX, "t-turns"), page.evaluate(BOX, "home")
            if phone:
                cdp = ctx.new_cdp_session(page)
                touch(cdp, "touchStart", a["x"], a["y"])
                page.wait_for_timeout(650)   # press and hold
                for i in range(1, 13):
                    touch(cdp, "touchMove", a["x"] + (b["x"] - b["w"] / 3 - a["x"]) * i / 12, a["y"] + (b["y"] - a["y"]) * i / 12)
                    page.wait_for_timeout(40)
                touch(cdp, "touchEnd", 0, 0)
            else:
                page.mouse.move(a["x"], a["y"])
                page.mouse.down()
                for i in range(1, 13):
                    page.mouse.move(a["x"] + (b["x"] - b["w"] / 3 - a["x"]) * i / 12, a["y"] + (b["y"] - a["y"]) * i / 12)
                    page.wait_for_timeout(40)
                page.mouse.up()
            page.wait_for_timeout(600)
            after, rec = page.evaluate(TILES), page.evaluate(REC)
            url_same = page.url.split("?")[0] == PAGE
            check(after and after[0] == "t-turns" and rec and (rec.get("order") or [None])[0] == "t-turns" and url_same,
                  "%s: %s moves Turns & cycles to the first place and keeps it: %s, saved %s, still on the page %s"
                  % (name, "press and hold, then drag" if phone else "a mouse drag", after, rec, url_same))
            shots["%s-2-dragged" % name] = page.screenshot(type="jpeg", quality=60)
            # a short touch that moves (a scroll) is not a drag
            if phone:
                c = page.evaluate(BOX, "t-alloc")
                touch(cdp, "touchStart", c["x"], c["y"])
                for i in range(1, 6):
                    touch(cdp, "touchMove", c["x"], c["y"] - 12 * i)
                    page.wait_for_timeout(20)
                touch(cdp, "touchEnd", 0, 0)
                page.wait_for_timeout(500)
                check(page.evaluate(TILES) == after, "%s: a quick swipe over an icon scrolls and moves nothing" % name)
            # the order is kept after a reload
            page.goto(PAGE + "?r=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            open_drawer(page, phone)
            kept = page.evaluate(TILES)
            check(kept == after, "%s: after a reload the icons stay where they were put: %s" % (name, kept))
            # Default icon order puts it back
            if phone:
                page.tap(".jhnav-treset")
            else:
                page.click(".jhnav-treset")
            page.wait_for_timeout(500)
            back = page.evaluate(TILES)
            check(back == dflt and not page.evaluate("() => !!document.querySelector('.jhnav-treset')"),
                  "%s: Default icon order puts every icon back: %s" % (name, back))
            shots["%s-3-default-order" % name] = page.screenshot(type="jpeg", quality=60)
            check(not errs, "%s: no page errors %s" % (name, errs[:3]))
            ctx.close()
        br.close()

    for nm, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (nm, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.kv(problems=len(fails), fails=fails[:12], screenshots=len(shots))
    if fails:
        r.fail("tool icons live: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("tools category icons under GO, drag to reorder (mouse and touch), order kept, reset works; desktop and phone")
