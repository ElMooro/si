"""ops 11202 - rerun of 11201 (the Drawdown & Ulcer and Correlation hovers now name both test periods). Live proof of the second batch of quant tools (Khalid, 2026-12-19 04:49 UTC: "I loveeeee these mathematical
formulas keep adding whatever ones that you think would improve my system"): volatility risk premium, correlation & crash
link, CUSUM breaks, credit spread trend, drawdown & Ulcer, fragility.

chart.html in a real browser (desktop 1440 and phone 390): the Quant icon line carries the six new icons after CVaR with each
tool's tested record on hover; a real press on VRP and CUSUM turns their panes on; all six new panes draw on the S&P 500 and on
NVDA with a readout and the record on hover. Then quant-tools.html renders the new sections (today tiles, scorecard, gauges
with the change-on-a-year view, the risk board with the S&P 500 first). Screenshots in SHOT blocks. Changes nothing.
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

NAME = "ops_11202_quant_more_live_recheck"
BASE = "https://justhodl.ai"
OLD = ["xmom", "xvt", "xgarch", "xreg", "xhurst", "xcarry", "xcvar", "kalm"]
NEW = ["xvrp", "xcorr", "xcusum", "xcred", "xpain", "xfrag"]
ICONS = ["Mom", "VolT", "GARCH", "Regime", "Hurst", "Carry", "Kalman", "CVaR", "VRP", "Corr", "CUSUM", "Credit", "Pain", "Frag"]
WANT = {"xvrp": "Volatility risk premium", "xcorr": "Correlation with the S&P 500", "xcusum": "CUSUM:", "xcred": "Credit spread",
        "xpain": "Drawdown", "xfrag": "Fragility:"}
PANE = """(id) => { const p = document.querySelector(".osc[data-oid='" + id + "']"); if (!p) return null;
  const h = p.querySelector('.osc-host'), v = p.querySelector('.osc-v');
  return {read: v ? v.textContent : '', tip: v ? (v.title || '') : '', h: h ? Math.round(h.getBoundingClientRect().height) : 0,
          canvas: p.querySelectorAll('canvas').length}; }"""
QLINE = """() => { const q = document.querySelector('#legend .jhfu-qt'); if (!q) return null; const b = [].slice.call(q.querySelectorAll('[data-q]'));
  return {icons: b.map(x => x.textContent), shown: q.getBoundingClientRect().height > 0, titles: b.every(x => /Tested since 1996/.test(x.title || '') && /Verdict/.test(x.title || '')),
          right: Math.round(q.getBoundingClientRect().right), w: window.innerWidth}; }"""


def wait(page, url):
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    for _ in range(90):
        if safe_eval(page, "() => !!((window.lastBars||[]).length > 100 && window.JHQuant && window.JHQuant.ids_more && window.jhToggleIndicator)") is True:
            page.wait_for_timeout(2500)
            return True
        page.wait_for_timeout(1000)
    return False


def read_pane(page, pid):
    p = None
    for _ in range(45):
        p = page.evaluate(PANE, pid)
        if p and p.get("read") and "loading" not in p["read"]:
            break
        page.wait_for_timeout(1000)
    return p


with report(NAME) as r:
    fails, shots, readings = [], {}, {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    r.section("1. site serves the new files")
    live = False
    for _ in range(60):
        try:
            if 'VERSION="1.1.0"' in p8040.get("/jh-chart-quant.js") and '" in 1996-2010, "+p.predict_drawdown.test.ulcer' in p8040.get("/jh-chart-quant.js") and '{id:"xfrag",n:"' in p8040.get("/jh-chart-engine.js") \
                    and '__jhFredUi = "1.5.1"' in p8040.get("/jh-fred-ui.js") and "qt-rboard" in p8040.get("/quant-tools.html") \
                    and 'VERSION = "1.1.0"' in p8040.get("/jh-quant-tools.js"):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(30)
    if not check(live, "justhodl.ai serves jh-chart-quant.js 1.1.0, the engine with the six new panes, jh-fred-ui 1.5.1 and the new page"):
        sys.exit(1)

    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, vw, vh, phone in (("desktop", 1440, 900, False), ("phone-390", 390, 844, True)):
            kw = dict(viewport={"width": vw, "height": vh})
            if phone:
                kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
            ctx = br.new_context(**kw)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:160]))
            for sym, tag in (("%5EGSPC", "gspc"), ("NVDA", "nvda")):
                r.section("%s chart %s" % (name, tag))
                ok = False
                for _ in range(3):
                    ok = wait(page, "%s/chart.html?s=%s&nocache=%d" % (BASE, sym, time.time() * 1000))
                    if ok:
                        break
                    page.wait_for_timeout(15000)
                if not check(ok, "%s: chart.html loaded %s" % (name, tag)):
                    continue
                for pid in OLD + NEW:
                    safe_eval(page, "() => window.jhToggleIndicator('%s', false)" % pid)
                page.wait_for_timeout(1500)
                if tag == "gspc":
                    ql = safe_eval(page, QLINE) or {}
                    r.log("%s Quant line: %s" % (name, json.dumps(ql)[:900]))
                    check(ql.get("icons") == ICONS and ql.get("shown") and ql.get("titles"), "%s: 14 Quant icons with tested records (%s)" % (name, ql.get("icons")))
                    if phone:
                        check((ql.get("right") or 0) <= (ql.get("w") or 0) + 2, "phone: the Quant line wraps inside the screen (right %s of %s)" % (ql.get("right"), ql.get("w")))
                    for q in ("ind:xvrp", "ind:xcusum"):
                        try:
                            (page.tap if phone else page.click)("#legend .jhfu-qt [data-q='%s']" % q, timeout=8000)
                            page.wait_for_timeout(2000)
                        except Exception as e:  # noqa: BLE001
                            fails.append("%s: press on %s failed (%s)" % (name, q, str(e)[:160]))
                        check(safe_eval(page, "() => window.jhIndicatorOn('%s')" % q.split(":")[1]) is True, "%s: pressing %s turned its pane on" % (name, q))
                for pid in NEW:
                    if not safe_eval(page, "() => window.jhIndicatorOn('%s')" % pid):
                        safe_eval(page, "() => window.jhToggleIndicator('%s', true)" % pid)
                        page.wait_for_timeout(800)
                for pid in NEW:
                    p = read_pane(page, pid)
                    rd = (p or {}).get("read") or ""
                    bad = (not p) or (not rd) or any(w in rd for w in ("could not", "NaN", "undefined", "needs")) or p.get("canvas", 0) < 1 or p.get("h", 0) < 30
                    if p and not (WANT[pid] in rd or phone):
                        bad = True
                    if p and not ("Verdict:" in (p.get("tip") or "") and "2011-2026" in (p.get("tip") or "")):
                        bad = True
                    if check(not bad, "%s %s %s: %s" % (name, tag, pid, rd[:260] if p else "no pane")):
                        readings["%s-%s" % (tag, pid)] = p
                page.evaluate("() => window.scrollTo(0, 0)")
                shots["%s-%s-top" % (name, tag)] = page.screenshot(type="jpeg", quality=60)
                page.evaluate("() => { const p = document.querySelector(\".osc[data-oid='xfrag']\"); if (p) p.scrollIntoView({block:'end'}); }")
                page.wait_for_timeout(800)
                shots["%s-%s-panes" % (name, tag)] = page.screenshot(type="jpeg", quality=60)
                for pid in NEW:
                    safe_eval(page, "() => window.jhToggleIndicator('%s', false)" % pid)
            r.kv(**{"%s_page_errors" % name: errs[:6]})
            if [e for e in errs if "quant" in e.lower()]:
                fails.append("%s: page errors from the quant panes %s" % (name, errs[:3]))

            r.section(name + " quant-tools.html")
            page.goto("%s/quant-tools.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for _ in range(60):
                if safe_eval(page, "() => document.documentElement.getAttribute('data-qt-ready')"):
                    break
                page.wait_for_timeout(1000)
            info = safe_eval(page, """() => { const rows = [].slice.call(document.querySelectorAll('#qt-rboard tbody tr'));
              return {ready: document.documentElement.getAttribute('data-qt-ready'), first: rows.length ? rows[0].textContent.slice(0, 60) : '',
                      second: rows.length > 1 ? rows[1].textContent.slice(0, 60) : '', rows: rows.length,
                      tiles: document.querySelectorAll('#qt-more-today .qt-tile').length, score: document.querySelectorAll('#qt-more-score tbody tr').length,
                      gauges: ['qt-g-vrp','qt-g-cred','qt-g-frag'].map(i => (document.getElementById(i) || {}).querySelector ? document.getElementById(i).querySelectorAll('canvas').length : 0),
                      kelly: /half-Kelly/.test((document.getElementById('qt-more-score') || {}).textContent || ''),
                      wide: document.documentElement.scrollWidth > window.innerWidth + 4}; }""") or {}
            r.log("%s page: %s" % (name, json.dumps(info)[:900]))
            check(info.get("ready") == "1" and "S&P 500" in (info.get("first") or "") and (info.get("rows") or 0) >= 38 and info.get("tiles") == 5
                  and info.get("score") == 6 and info.get("gauges") == [1, 1, 1] and info.get("kelly"),
                  "%s: new sections ready, risk board S&P 500 first then %s, %s rows, 5 tiles, 6 scorecard rows, 3 gauges" % (name, (info.get("second") or "")[:30], info.get("rows")))
            if phone:
                check(not info.get("wide"), "phone: page fits the screen width")
            page.evaluate("() => { const e = document.getElementById('s-more'); if (e) e.scrollIntoView({block:'start'}); }")
            page.wait_for_timeout(600)
            shots["%s-page-more" % name] = page.screenshot(type="jpeg", quality=60)
            try:
                (page.tap if phone else page.click)("[data-qt-gm='yoy']", timeout=8000)
                page.wait_for_timeout(800)
            except Exception as e:  # noqa: BLE001
                fails.append("%s: change-on-a-year press failed (%s)" % (name, str(e)[:120]))
            page.evaluate("() => { const e = document.getElementById('s-gauges'); if (e) e.scrollIntoView({block:'start'}); }")
            page.wait_for_timeout(600)
            shots["%s-page-gauges-yoy" % name] = page.screenshot(type="jpeg", quality=60)
            page.evaluate("() => { const e = document.getElementById('s-rboard'); if (e) e.scrollIntoView({block:'start'}); }")
            page.wait_for_timeout(600)
            shots["%s-page-rboard" % name] = page.screenshot(type="jpeg", quality=60)
            ctx.close()
        br.close()

    r.section("readings and records on hover")
    for k, p in readings.items():
        r.log("%s: %s || %s" % (k, (p.get("read") or "")[:300], (p.get("tip") or "").replace("\n", " | ")[:500]))
    for nm, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (nm, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.kv(problems=len(fails), fails=fails[:12], screenshots=len(shots))
    if fails:
        r.fail("quant tools second batch: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("second batch live on chart.html desktop and phone and on quant-tools.html")
