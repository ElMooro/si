"""ops 8887 - live proof: change from a year ago and % on a year on the main chart's indicator windows.

Waits for jh-chart-indyoy.js and jh-fred-ui 1.5.12 on justhodl.ai, then on chart.html (desktop 1440, phone 390) turns on one
indicator at a time (RS line vs SPY rollover, RS Line, RSI, MACD, 12-1 momentum), presses its %YoY or ΔYoY button for real, and
checks the drawn value against the year-ago arithmetic of the line's own values, the year-ago date, the header readout, the lit
button, and that a second press puts the indicator back. Read-only (it clears its own picks).
"""

import base64
import importlib.util
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
BASE = "https://justhodl.ai"
NAME = "ops_8887_indicator_yoy_proof"
safe_eval = p8040.safe_eval

PANE = """id => { const p = document.querySelector('#oscwrap .osc[data-oid="' + id + '"]'); if (!p) return null;
  const b = [].map.call(p.querySelectorAll('.jhiy-b'), x => x.textContent + (x.classList.contains('on') ? '*' : ''));
  const tag = p.querySelector('.jhiy-v'); const head = p.querySelector('.osc-head');
  const st = window.JHIndYoY ? window.JHIndYoY.state(id) : null;
  return {buttons: b, tag: tag ? tag.textContent : null, tagTitle: tag ? tag.title : null, state: st,
    patched: !!(window.JHIndYoY && window.JHIndYoY.patched()), headOverflow: head ? head.scrollWidth - head.clientWidth : null}; }"""

CASES = [("rsline", "pct"), ("rsl", "chg"), ("rsi", "pct"), ("macd", "pct"), ("xmom", "chg")]


def wait(page, url):
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    for _ in range(90):
        if safe_eval(page, "() => !!((window.lastBars||[]).length > 300 && window.JHIndYoY && window.JHIndYoY.patched())") is True:
            page.wait_for_timeout(3000)
            return True
        page.wait_for_timeout(1000)
    return False


def year_back(t):
    d = datetime.fromtimestamp(t, tz=timezone.utc)
    import calendar
    last = calendar.monthrange(d.year - 1, d.month)[1]
    return d.replace(year=d.year - 1, day=min(d.day, last)).timestamp()


def check(name, oid, want, g, fails):
    st = (g or {}).get("state") or {}
    if not st:
        fails.append("%s %s: no year-ago state after the press (%s)" % (name, oid, g))
        return
    mode = st.get("mode")
    raw, ago, val = st.get("raw"), st.get("agoValue"), st.get("value")
    if raw is None or ago is None or val is None:
        fails.append("%s %s: missing numbers %s" % (name, oid, st))
        return
    if want == "pct" and not st.get("fell"):
        exp = (raw / ago - 1) * 100
    else:
        exp = raw - ago
    if mode != ("chg" if (want == "chg" or st.get("fell")) else "pct"):
        fails.append("%s %s: mode %s for %s" % (name, oid, mode, want))
    if abs(exp - val) > 1e-6 * max(1, abs(exp)):
        fails.append("%s %s: drew %s, year-ago arithmetic gives %s" % (name, oid, val, exp))
    t = st.get("time")
    if isinstance(t, (int, float)) and isinstance(st.get("agoTime"), (int, float)):
        yb = year_back(t)
        if not (yb - 31 * 86400 <= st["agoTime"] <= yb):
            fails.append("%s %s: year-ago date %s not within a month before %s" % (name, oid, st["agoTime"], yb))
    lab = "%YoY" if want == "pct" else "\u0394YoY"
    if not any(b == lab + "*" for b in g.get("buttons", [])):
        fails.append("%s %s: %s button not lit %s" % (name, oid, lab, g.get("buttons")))
    if not (g.get("tag") or "").strip():
        fails.append("%s %s: header readout empty" % (name, oid))


with report(NAME) as r:
    shots, fails = {}, []
    r.section("0. the site serves the indicator year-ago views")
    live = False
    for i in range(50):
        if "JHIndYoY" in p8040.get("/jh-chart-indyoy.js") and "jh-chart-indyoy.js?v=20261221b" in p8040.get("/jh-fred-ui.js"):
            live = True
            break
        time.sleep(30)
    r.kv(live=live)
    if not live:
        r.fail("justhodl.ai does not serve jh-chart-indyoy.js / jh-fred-ui 1.5.12 yet")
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
            ok = False
            for _ in range(4):
                ok = wait(page, "%s/chart.html?s=AAPL&nocache=%d" % (BASE, time.time() * 1000))
                if ok:
                    break
                page.wait_for_timeout(20000)
            r.kv(loaded=ok)
            if not ok:
                fails.append("%s: chart or jh-chart-indyoy did not load" % name)
                ctx.close()
                continue
            cases = CASES if not phone else [("rsline", "pct")]
            prev = None
            for oid, want in cases:
                if prev:
                    safe_eval(page, "() => { window.JHIndYoY.setMode('%s', ''); window.jhToggleIndicator('%s', false); return 1; }" % (prev, prev))
                safe_eval(page, "() => { window.jhToggleIndicator('%s', true); return 1; }" % oid)
                page.wait_for_timeout(6000 if oid in ("rsl", "xmom") else 3500)
                g0 = page.evaluate(PANE, oid)
                r.log("%s %s before: %s" % (name, oid, json.dumps(g0)[:400]))
                if not g0 or len(g0.get("buttons", [])) != 2:
                    fails.append("%s %s: no ΔYoY / %%YoY buttons in the window header (%s)" % (name, oid, g0))
                    prev = oid
                    continue
                sel = '#oscwrap .osc[data-oid="%s"] .jhiy-b[data-jhiy="%s"]' % (oid, want)
                try:
                    page.evaluate("s => document.querySelector(s).scrollIntoView({block:'center', inline:'center'})", sel)
                    (page.tap if phone else page.click)(sel, timeout=8000)
                    how = "pressed"
                except Exception as e:  # noqa: BLE001
                    r.log("%s %s real press failed (%s), pressing by script" % (name, oid, str(e).split("\n")[0][:90]))
                    safe_eval(page, "() => { const b = document.querySelector('%s'); if (b) b.click(); return !!b; }" % sel.replace("'", "\\'"))
                    how = "script"
                page.wait_for_timeout(3500)
                g = page.evaluate(PANE, oid)
                r.log("%s %s %s (%s): %s" % (name, oid, want, how, json.dumps(g)[:600]))
                check(name, oid, want, g, fails)
                if (g or {}).get("headOverflow") and g["headOverflow"] > 2:
                    r.log("%s %s header scrolls by %s px" % (name, oid, g["headOverflow"]))
                if oid in ("rsline", "macd") or phone:
                    shots["%s-%s-%s" % (name, oid, want)] = page.screenshot(type="jpeg", quality=62)
                try:
                    (page.tap if phone else page.click)(sel, timeout=8000)
                except Exception:  # noqa: BLE001
                    safe_eval(page, "() => { const b = document.querySelector('%s'); if (b) b.click(); return !!b; }" % sel.replace("'", "\\'"))
                page.wait_for_timeout(3000)
                g2 = page.evaluate(PANE, oid)
                if (g2 or {}).get("state") or any(b.endswith("*") for b in (g2 or {}).get("buttons", [])):
                    fails.append("%s %s: second press did not put the indicator back (%s)" % (name, oid, g2))
                prev = oid
            safe_eval(page, "() => { try { localStorage.removeItem('jh-ind-yoy'); } catch (e) {} return 1; }")
            r.kv(page_errors=errs[:6])
            ctx.close()
        br.close()

    for name, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (name, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.kv(fails=fails)
    if fails:
        r.fail("indicator year-ago views: %s" % "; ".join(fails))
        sys.exit(1)
    r.ok("ΔYoY and %YoY work on RS line vs SPY (rollover), RS Line, RSI, MACD and 12-1 momentum on desktop, and on the phone; values match the year-ago arithmetic; a second press puts each back")
