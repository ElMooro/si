"""ops 19100 - live proof of the permanent Copp icon (jh-fred-ui 1.8.0; Khalid 2026-12-27 23:32 UTC: "add a permanent icon for copp
next to yoy and %yoy"). chart.html in a real browser: desktop 1440 shows Delta YoY, %YoY, Copp side by side on the ticker line and
Copp draws the classic monthly Coppock curve (the Turns-line one, unit cop); phones 390 and 360 wide, icon rows folded (the default),
still show the three on the ticker line, inside the screen, and a tap draws Copp; opening the rows hides the pinned three so nothing
shows twice. Screenshots in SHOT blocks. Changes nothing on the site.
"""
from pathlib import Path
import base64
import importlib.util
import json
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

NAME = "ops_19100_copp_pin_live"
BASE = "https://justhodl.ai"

ICONS = """(sel) => { const vw = window.innerWidth; return [].slice.call(document.querySelectorAll(sel)).map(b => { const r = b.getBoundingClientRect(),
  cs = getComputedStyle(b), pc = getComputedStyle(b.parentNode); return {t: b.textContent, q: b.getAttribute('data-q'), x: Math.round(r.left), r: Math.round(r.right),
  y: Math.round(r.top), w: Math.round(r.width), h: Math.round(r.height), shown: r.width > 0 && r.height > 0 && cs.visibility !== 'hidden' && pc.display !== 'none',
  inside: r.left >= 0 && r.right <= vw + 0.5, title: (b.title || '').slice(0, 80)}; }); }"""
STATE = """() => { const v = window.jhGetView ? window.jhGetView() : {}; const L = window.jhFredUnits && window.jhFredUnits.last ? window.jhFredUnits.last() : null;
  return {mode: v.mode, n: L && L.points ? L.points.length : 0, last: L && L.points && L.points.length ? L.points[L.points.length - 1].value : null,
  folded: document.documentElement.classList.contains('jhfu-folded'), ver: window.__jhFredUi}; }"""


def icons(page, sel):
    v = safe_eval(page, ICONS, sel)
    return v if isinstance(v, list) else []


def wait(page, url):
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    for _ in range(90):
        if safe_eval(page, "() => !!((window.lastBars||[]).length > 100 && window.jhFredUnits && document.querySelector('#legend .jhfu-pin'))") is True:
            page.wait_for_timeout(2500)
            return True
        page.wait_for_timeout(1000)
    return False


def legend_shot(page, phone):
    try:
        box = page.evaluate("() => { const l = document.getElementById('legend'); const r = l.getBoundingClientRect(); return [r.left, r.top, r.width, r.height]; }")
        h = min(max(box[3] + 16, 140), 360)
        return page.screenshot(type="jpeg", quality=70, clip={"x": 0, "y": max(0, box[1] - 8), "width": page.viewport_size["width"], "height": h})
    except Exception:  # noqa: BLE001
        return page.screenshot(type="jpeg", quality=60)


with report(NAME) as r:
    fails, shots = [], {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    r.section("1. justhodl.ai serves jh-fred-ui 1.8.0")
    live = False
    for _ in range(60):
        try:
            js = p8040.get("/jh-fred-ui.js")
            if '__jhFredUi = "1.8.0"' in js and "jhfu-pin" in js:
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(30)
    if not check(live, "jh-fred-ui.js 1.8.0 with the pinned YoY, %YoY and Copp is live"):
        sys.exit(1)
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, vw, vh, phone in (("desktop", 1440, 900, False), ("phone-390", 390, 844, True), ("phone-360", 360, 780, True)):
            r.section(name)
            kw = dict(viewport={"width": vw, "height": vh})
            if phone:
                kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
            ctx = br.new_context(**kw)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:160]))
            for sym in (("^GSPC", "FRED:CPIAUCSL") if not phone else ("^GSPC",)):
                ok = False
                for _ in range(3):
                    ok = wait(page, "%s/chart.html?s=%s&nocache=%d" % (BASE, sym.replace("^", "%5E"), time.time() * 1000))
                    if ok:
                        break
                    page.wait_for_timeout(15000)
                if not check(ok, "%s %s: chart loaded" % (name, sym)):
                    continue
                tag = "%s-%s" % (name, sym.replace("^", "").replace(":", "-").lower())
                if not phone:
                    ic = icons(page, "#legend .jhfu-q [data-q^='unit:']")
                    r.log("%s ticker line: %s" % (tag, json.dumps(ic)[:1200]))
                    lab = [x["t"] for x in ic if x["shown"]]
                    near = len(ic) >= 3 and all(ic[i + 1]["x"] - ic[i]["r"] < 12 and abs(ic[i + 1]["y"] - ic[i]["y"]) < 4 for i in range(2))
                    check(lab[:3] == ["\u0394YoY", "%YoY", "Copp"] and near, "%s: \u0394YoY, %%YoY and Copp sit side by side on the ticker line (%s)" % (tag, lab[:4]))
                    pin = icons(page, "#legend .jhfu-pin [data-q]")
                    check(not any(x["shown"] for x in pin), "%s: the phone-only pinned copy stays hidden on a wide screen" % tag)
                    shots[tag + "-before"] = legend_shot(page, phone)
                    sel = "#legend .jhfu-q [data-q='unit:cop']"
                else:
                    st = safe_eval(page, STATE) or {}
                    check(st.get("folded") is True, "%s: icon rows folded by default (%s)" % (tag, st.get("folded")))
                    pin = icons(page, "#legend .jhfu-pin [data-q]")
                    r.log("%s pinned: %s" % (tag, json.dumps(pin)[:1200]))
                    lab = [x["t"] for x in pin if x["shown"]]
                    check(lab == ["\u0394YoY", "%YoY", "Copp"] and all(x["inside"] for x in pin) and all(x["h"] >= 14 for x in pin),
                          "%s: folded, the ticker line still shows \u0394YoY, %%YoY and Copp inside the screen (%s, right edge %s of %s)"
                          % (tag, lab, max([x["r"] for x in pin] or [0]), vw))
                    other = icons(page, "#legend .jhfu-q [data-q='unit:cop']")
                    check(not any(x["shown"] for x in other), "%s: the folded rows don't show a second Copp" % tag)
                    shots[tag + "-folded"] = legend_shot(page, phone)
                    sel = "#legend .jhfu-pin [data-q='unit:cop']"
                try:
                    (page.tap if phone else page.click)(sel, timeout=8000)
                except Exception as e:  # noqa: BLE001
                    check(False, "%s: press on Copp failed (%s)" % (tag, str(e)[:200]))
                    continue
                st = {}
                for _ in range(20):
                    page.wait_for_timeout(700)
                    st = safe_eval(page, STATE) or {}
                    if st.get("mode") == "fu_cop" and (st.get("n") or 0) > 50:
                        break
                lit = safe_eval(page, "(s) => { const b = document.querySelector(s); return !!(b && b.classList.contains('on')); }", sel)
                check(st.get("mode") == "fu_cop" and (st.get("n") or 0) > 50 and lit,
                      "%s: Copp draws the Coppock curve (%s points, last %s, lit %s)" % (tag, st.get("n"), st.get("last"), lit))
                shots[tag + "-copp"] = page.screenshot(type="jpeg", quality=60)
                if phone:
                    try:
                        page.tap("#legend .jhfu-fold", timeout=8000)
                        page.wait_for_timeout(1200)
                        st2 = safe_eval(page, STATE) or {}
                        pin2 = icons(page, "#legend .jhfu-pin [data-q]")
                        rows = icons(page, "#legend .jhfu-q [data-q^='unit:']")
                        check(st2.get("folded") is False and not any(x["shown"] for x in pin2) and [x["t"] for x in rows if x["shown"]][:3] == ["\u0394YoY", "%YoY", "Copp"],
                              "%s: rows opened, the pinned three step aside and the full row shows \u0394YoY, %%YoY, Copp" % tag)
                        shots[tag + "-open"] = legend_shot(page, phone)
                        page.tap("#legend .jhfu-fold", timeout=8000)
                    except Exception as e:  # noqa: BLE001
                        check(False, "%s: opening the rows failed (%s)" % (tag, str(e)[:200]))
                safe_eval(page, "() => { const b = document.querySelector(\"#legend [data-q='x:reset']\"); if (b) b.click(); return 1; }")
                page.wait_for_timeout(1200)
            r.kv(**{"%s_page_errors" % name: errs[:6]})
            if [e for e in errs if "fred" in e.lower() or "jhfu" in e.lower()]:
                fails.append("%s: page errors %s" % (name, errs[:3]))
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
        r.fail("Copp pin: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("Copp sits beside YoY and %YoY on desktop and on folded phones 390 and 360 wide, and draws the Coppock curve")
