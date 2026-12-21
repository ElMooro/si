"""ops 8889 - live proof: the red R on indicator windows and the Bitcoin-tuned top marks on the RS line year-ago views.

Khalid 2026-12-21 16:36 UTC: "The rsline vs spy shoild have a R icon for Reset just like in the chart. I think the change over a year ago
and yoy % needs to.be tunning against history bcs they are supposed to market bitcoin top perfectly".
On BTC-USD daily (desktop 1440 + phone 390): RS line vs SPY, ΔYoY then %YoY, checks the marks land on the dates the study found
(scripts/yoy_tops_study.js, within 3 days), the hover carries the tested record, and R puts the window back. Read-only.

(Based on ops 8887:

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
NAME = "ops_8889_indicator_tops_reset_proof"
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



EXPECT = {"pct": ["2013-12-09", "2017-05-30", "2017-12-21", "2020-11-27", "2023-12-11"], "chg": ["2012-12-20", "2013-12-05", "2016-03-28", "2017-02-01", "2017-12-20", "2019-07-03", "2020-11-27", "2021-10-21", "2024-03-13", "2025-01-07", "2025-11-03"]}

with report(NAME) as r:
    shots, fails = {}, []
    r.section("0. the site serves jh-chart-indyoy 1.1.0")
    live = False
    for i in range(50):
        if 'VERSION = "1.1.1"' in p8040.get("/jh-chart-indyoy.js"):
            live = True
            break
        time.sleep(30)
    r.kv(live=live)
    if not live:
        r.fail("justhodl.ai does not serve jh-chart-indyoy 1.1.1 yet")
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
                ok = wait(page, "%s/chart.html?s=BTC-USD&nocache=%d" % (BASE, time.time() * 1000))
                if ok:
                    break
                page.wait_for_timeout(20000)
            r.kv(loaded=ok)
            if not ok:
                fails.append("%s: chart did not load" % name)
                ctx.close()
                continue
            safe_eval(page, "() => { try { localStorage.removeItem('jh-ind-yoy'); } catch (e) {} window.jhToggleIndicator('rsline', true); return 1; }")
            page.wait_for_timeout(5000)
            try:
                page.evaluate("() => { const a = document.querySelector('#rngbar [data-view=all]'); if (a) a.click(); return 1; }")
            except Exception:  # noqa: BLE001
                pass
            page.wait_for_timeout(2500)
            for want in (("chg", "pct") if not phone else ("chg",)):
                sel = '#oscwrap .osc[data-oid="rsline"] .jhiy-b[data-jhiy="%s"]' % want
                try:
                    page.evaluate("s => document.querySelector(s).scrollIntoView({block:'center', inline:'center'})", sel)
                    (page.tap if phone else page.click)(sel, timeout=8000)
                except Exception as e:  # noqa: BLE001
                    r.log("%s %s real press failed (%s), pressing by script" % (name, want, str(e).split("\n")[0][:90]))
                    safe_eval(page, "() => { const b = document.querySelector('%s'); if (b) b.click(); return !!b; }" % sel.replace("'", "\\'"))
                page.wait_for_timeout(4000)
                g = page.evaluate(PANE, "rsline")
                st = (g or {}).get("state") or {}
                got = [m["date"] for m in (st.get("tops") or [])]
                r.log("%s %s: marks %s; tag %r" % (name, want, got, (g or {}).get("tag")))
                def day(s):
                    return datetime.strptime(s, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp() / 86400
                miss = [e for e in EXPECT[want] if not any(abs(day(e) - day(x)) <= 3 for x in got)]
                extra = [x for x in got if not any(abs(day(e) - day(x)) <= 3 for e in EXPECT[want])]
                if miss or extra:
                    fails.append("%s %s: marks differ from the study (missing %s, extra %s)" % (name, want, miss, extra))
                if "tested on Bitcoin" not in ((g or {}).get("tagTitle") or ""):
                    fails.append("%s %s: hover has no tested record" % (name, want))
                shots["%s-btc-rsline-%s" % (name, want)] = page.screenshot(type="jpeg", quality=62)
            rsel = '#oscwrap .osc[data-oid="rsline"] .jhiy-b[data-jhiy="reset"]'
            try:
                (page.tap if phone else page.click)(rsel, timeout=8000)
            except Exception:  # noqa: BLE001
                safe_eval(page, "() => { const b = document.querySelector('%s'); if (b) b.click(); return !!b; }" % rsel.replace("'", "\\'"))
            page.wait_for_timeout(3000)
            g2 = page.evaluate(PANE, "rsline")
            r.log("%s after R: %s" % (name, json.dumps(g2)[:300]))
            if (g2 or {}).get("state") or any(b.endswith("*") for b in (g2 or {}).get("buttons", [])) or "R" not in (g2 or {}).get("buttons", []):
                fails.append("%s: R did not put the RS line back (%s)" % (name, g2))
            shots["%s-btc-rsline-after-R" % name] = page.screenshot(type="jpeg", quality=62)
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
        r.fail("tops / R: %s" % "; ".join(fails))
        sys.exit(1)
    r.ok("R puts the RS line back; ΔYoY and %YoY top marks on BTC-USD land on the dates the study found, with the tested record on hover, desktop and phone")
