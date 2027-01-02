"""ops 19111 - live proof of stretching indicator windows by their numbers (Khalid 2026-12-28 18:50 UTC "I should be able to make
indicators fit by expanding them and contracting them in side numbers"; jh-chart-indyoy 1.5.0): a real mouse drag on RSI's numbers
stretches it, a repaint keeps it, a double-click fits it again; on a phone a finger drag and a double tap do the same; Blood Indicator
in its year-change view fits below zero. Screenshots in SHOT blocks. Changes nothing."""
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
from ops_report import report  # noqa: E402
import door_browser as DOOR  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
safe_eval = p8040.safe_eval

NAME = "ops_19111_pane_scale_live"
BASE = "https://justhodl.ai"


def wait(page, url):
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    for _ in range(60):
        if safe_eval(page, "() => !!((window.lastBars||[]).length > 100 && window.jhToggleIndicator && window.JHIndYoY && window.JHIndYoY.scale)") is True:
            page.wait_for_timeout(1500)
            return True
        page.wait_for_timeout(1000)
    return False


def sc(page, oid):
    return safe_eval(page, "() => window.JHIndYoY.scale(%r)" % oid) or {}


def axis_box(page, oid):
    return safe_eval(page, """() => { const p = document.querySelector('#oscwrap .osc[data-oid="%s"]'); if (!p) return null;
      const el = p.querySelector('[data-jhps]') || p; const r = el.getBoundingClientRect(); return {x: r.right - 22, top: r.top, bottom: r.bottom, h: r.height}; }""" % oid)


def until(page, fn, n=40):
    v = None
    for _ in range(n):
        v = fn()
        if v:
            return v
        page.wait_for_timeout(500)
    return v


with report(NAME) as r:
    fails, shots = [], {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1800])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    live = False
    for _ in range(60):
        try:
            if 'function bindDrag' in p8040.get("/jh-chart-indyoy.js") and "jh-chart-indyoy" in p8040.get("/jh-fred-ui.js"):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(30)
    if not check(live, "jh-chart-indyoy 1.5.0 is live and loaded by the chart"):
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
            ctx.add_cookies([DOOR.cookie()])
            ctx.route("**/*", DOOR.as_the_app())
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:160]))
            ok = False
            for _ in range(3):
                ok = wait(page, "%s/chart.html?s=%%5EGSPC&nocache=%d" % (BASE, time.time() * 1000))
                if ok:
                    break
                page.wait_for_timeout(5000)
            if not check(ok, "%s: chart loaded" % name):
                ctx.close()
                continue
            safe_eval(page, "() => { try { sessionStorage.removeItem('jh-pane-scale'); } catch (e) {} window.jhToggleIndicator('rsi', true); return 1; }")
            s0 = until(page, lambda: (lambda v: v if v and v.get("range") else None)(sc(page, "rsi")))
            check(bool(s0) and s0.get("fitted") and s0.get("drag"), "%s: RSI window open, fitted, its numbers can be dragged (%s)" % (name, s0))
            page.wait_for_timeout(3000)   # the chart paints a second time after load on a phone; drag the window that stays
            s0 = sc(page, "rsi") or s0
            box = axis_box(page, "rsi")
            if not box:
                check(False, "%s: RSI window not found" % name)
                ctx.close()
                continue
            y0 = box["top"] + box["h"] * 0.45
            if not phone:
                page.mouse.move(box["x"], y0)
                page.mouse.down()
                for k in range(1, 9):
                    page.mouse.move(box["x"], y0 + k * 9)
                    page.wait_for_timeout(30)
                page.mouse.up()
            else:
                cdp = ctx.new_cdp_session(page)
                cdp.send("Input.dispatchTouchEvent", {"type": "touchStart", "touchPoints": [{"x": box["x"], "y": y0}]})
                for k in range(1, 9):
                    cdp.send("Input.dispatchTouchEvent", {"type": "touchMove", "touchPoints": [{"x": box["x"], "y": y0 + k * 9}]})
                    page.wait_for_timeout(30)
                cdp.send("Input.dispatchTouchEvent", {"type": "touchEnd", "touchPoints": []})
            page.wait_for_timeout(600)
            s1 = sc(page, "rsi")
            r0, r1 = (s0 or {}).get("range") or {}, s1.get("range") or {}
            span0 = abs((r0.get("top") or 0) - (r0.get("bot") or 0)); span1 = abs((r1.get("top") or 0) - (r1.get("bot") or 0))
            check(s1.get("fitted") is False and span0 > 0 and abs(span1 / span0 - 1) > 0.05 and s1.get("saved"),
                  "%s: a drag on the numbers stretched RSI (span %.1f -> %.1f), saved %s" % (name, span0, span1, s1.get("saved")))
            shots["%s-rsi-stretched" % name] = page.screenshot(type="jpeg", quality=65)
            # a repaint (as a live update or a new indicator does) keeps the scale
            safe_eval(page, "() => { window.jhToggleIndicator('rsi', true); return 1; }")
            page.wait_for_timeout(2500)
            s2 = sc(page, "rsi")
            r2 = s2.get("range") or {}
            same = r1 and r2 and abs((r2.get("top") or 0) - r1.get("top")) <= 0.03 * span1 and abs((r2.get("bot") or 0) - r1.get("bot")) <= 0.03 * span1
            check(s2.get("fitted") is False and bool(same), "%s: after a repaint RSI keeps the scale (%s vs %s)" % (name, r2, r1))
            box = axis_box(page, "rsi")
            if not phone:
                page.mouse.dblclick(box["x"], box["top"] + box["h"] * 0.5)
            else:
                cdp = ctx.new_cdp_session(page)
                for _ in range(2):
                    cdp.send("Input.dispatchTouchEvent", {"type": "touchStart", "touchPoints": [{"x": box["x"], "y": box["top"] + box["h"] * 0.5}]})
                    cdp.send("Input.dispatchTouchEvent", {"type": "touchEnd", "touchPoints": []})
                    page.wait_for_timeout(120)
            page.wait_for_timeout(800)
            s3 = sc(page, "rsi")
            check(s3.get("fitted") is True and not s3.get("saved"), "%s: a double %s on the numbers fits RSI again (%s)" % (name, "tap" if phone else "click", s3))
            safe_eval(page, "() => { window.jhToggleIndicator('rsi', false); return 1; }")
            if not phone:
                bid = safe_eval(page, """async () => { const d = await (await fetch('/data/khalid-indicators.json', {cache: 'no-store'})).json();
                  const l = (d.indicators || d.items || []); const i = l.find(x => /blood/i.test(x.name || '')); return i ? 'kh-' + i.id : ''; }""")
                if check(bool(bid), "desktop: Blood Indicator found (%s)" % bid):
                    safe_eval(page, "() => { window.JHIndYoY.setMode(%r, 'chg'); window.jhToggleIndicator(%r, true); return 1; }" % (bid, bid))
                    sb = until(page, lambda: (lambda v: v if v and v.get("range") else None)(sc(page, bid)), 60)
                    st = safe_eval(page, "() => window.JHIndYoY.state(%r)" % bid) or {}
                    rb = (sb or {}).get("range") or {}
                    check(bool(rb) and min(rb.get("top", 0), rb.get("bot", 0)) < 0 and st.get("value") is not None,
                          "desktop: Blood Indicator's year change fits below zero (window %s, now %s)" % (rb, st.get("value")))
                    page.wait_for_timeout(1000)
                    shots["desktop-blood-yoy"] = page.screenshot(type="jpeg", quality=65)
                    safe_eval(page, "() => { window.JHIndYoY.setMode(%r, ''); window.jhToggleIndicator(%r, false); return 1; }" % (bid, bid))
            r.kv(**{"%s_page_errors" % name: errs[:6]})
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
        r.fail("Indicator stretch: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("Indicator windows stretch by their numbers, keep it through a repaint, fit on a double click or tap; Blood year change below zero")
