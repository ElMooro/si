"""ops 11805 - recheck after jh-chart-quant.js 1.4.1 (stock score pane redraws when its pick ranks arrive) and engine 1.0.1 (growth curve): live proof of the combined score on the site, chart, phone (Khalid, 2026-12-19 14:02 UTC: "Build all six").

In a real browser (desktop 1440 and phone 390): chart.html's Quant icon line ends with a Score icon carrying its record on
hover; a real press on it turns the Combined score pane on; the pane draws on the S&P 500 (^GSPC), EURUSD and an S&P 500
stock (AAPL, which shows the picking blend) with a readout and the record on hover. combined-score.html renders every section
(S&P 500 first on the board, tools, record with growth of $1 and the change-on-a-year view, score history, stocks, trend replica,
earnings drift, signal alerts, allocation). portfolio-builder.html offers the risk parity and score portfolios once the
engine has published them. Screenshots in SHOT blocks. Changes nothing.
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

NAME = "ops_11805_combined_score_live_recheck"
BASE = "https://justhodl.ai"
PANE = """(id) => { const p = document.querySelector(".osc[data-oid='" + id + "']"); if (!p) return null;
  const h = p.querySelector('.osc-host'), v = p.querySelector('.osc-v');
  return {read: v ? v.textContent : '', tip: v ? (v.title || '') : '', h: h ? Math.round(h.getBoundingClientRect().height) : 0,
          canvas: p.querySelectorAll('canvas').length}; }"""
QLINE = """() => { const q = document.querySelector('#legend .jhfu-qt'); if (!q) return null; const b = [].slice.call(q.querySelectorAll('[data-q]'));
  const s = b.filter(x => x.textContent === 'Score')[0];
  return {icons: b.map(x => x.textContent), last: b.length ? b[b.length - 1].textContent : '', tip: s ? (s.title || '') : '',
          right: Math.round(q.getBoundingClientRect().right), w: window.innerWidth}; }"""


def wait(page, url):
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    for _ in range(90):
        if safe_eval(page, "() => !!((window.lastBars||[]).length > 100 && window.JHQuant && window.JHQuant.scoreId && window.jhToggleIndicator)") is True:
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
    for _ in range(80):
        try:
            if 'VERSION="1.4.1"' in p8040.get("/jh-chart-quant.js") and '{id:"xscore",n:"' in p8040.get("/jh-chart-engine.js") \
                    and '__jhFredUi = "1.5.4"' in p8040.get("/jh-fred-ui.js") and "cs-board" in p8040.get("/combined-score.html") \
                    and 'VERSION = "1.0.0"' in p8040.get("/jh-combined-score.js") and "1.1.0" in p8040.get("/jh-portfolio-builder.js")[:300]:
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(30)
    if not check(live, "justhodl.ai serves jh-chart-quant.js 1.4.1, the engine with xscore, jh-fred-ui 1.5.4, combined-score.html and jh-portfolio-builder.js 1.1.0"):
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
            for sym, tag, want in (("%5EGSPC", "gspc", "Combined score"), ("EURUSD", "eurusd", "Combined score"), ("AAPL", "aapl", "Stock score")):
                r.section("%s chart %s" % (name, tag))
                ok = False
                for _ in range(3):
                    ok = wait(page, "%s/chart.html?s=%s&nocache=%d" % (BASE, sym, time.time() * 1000))
                    if ok:
                        break
                    page.wait_for_timeout(15000)
                if not check(ok, "%s: chart.html loaded %s" % (name, tag)):
                    continue
                for pid in ["xscore", "xliq", "xvts", "xpick", "xrun", "xvol", "xchop", "xspr", "xpve", "xtrend", "xbeta", "xyoy"]:
                    safe_eval(page, "() => window.jhToggleIndicator('%s', false)" % pid)
                page.wait_for_timeout(1500)
                if tag == "gspc":
                    ql = safe_eval(page, QLINE) or {}
                    r.log("%s Quant line: %s" % (name, json.dumps(ql)[:900]))
                    check(ql.get("last") == "Score" and "2011-2026" in (ql.get("tip") or "") and "Verdict:" in (ql.get("tip") or ""),
                          "%s: Score icon ends the Quant line with its tested record (%d icons)" % (name, len(ql.get("icons") or [])))
                    if phone:
                        check((ql.get("right") or 0) <= (ql.get("w") or 0) + 2, "phone: the Quant line wraps inside the screen (right %s of %s)" % (ql.get("right"), ql.get("w")))
                    try:
                        (page.tap if phone else page.click)("#legend .jhfu-qt [data-q='ind:xscore']", timeout=8000)
                        page.wait_for_timeout(2000)
                    except Exception as e:  # noqa: BLE001
                        fails.append("%s: press on Score failed (%s)" % (name, str(e)[:160]))
                    check(safe_eval(page, "() => window.jhIndicatorOn('xscore')") is True, "%s: pressing Score turned the combined score pane on" % name)
                if not safe_eval(page, "() => window.jhIndicatorOn('xscore')"):
                    safe_eval(page, "() => window.jhToggleIndicator('xscore', true)")
                    page.wait_for_timeout(800)
                p = read_pane(page, "xscore")
                rd = (p or {}).get("read") or ""
                bad = (not p) or (not rd) or any(w in rd for w in ("could not", "NaN", "undefined", "no data")) or p.get("canvas", 0) < 1 or p.get("h", 0) < 30
                if p and not (rd.startswith(want) or (phone and rd.startswith("Score"))):
                    bad = True
                if p and "combined-score" not in (p.get("tip") or ""):
                    bad = True
                if check(not bad, "%s %s xscore: %s" % (name, tag, rd[:300] if p else "no pane")):
                    readings["%s-%s" % (name, tag)] = p
                page.evaluate("() => { const p = document.querySelector(\".osc[data-oid='xscore']\"); if (p) p.scrollIntoView({block:'end'}); }")
                page.wait_for_timeout(800)
                shots["%s-%s-score" % (name, tag)] = page.screenshot(type="jpeg", quality=60)
                safe_eval(page, "() => window.jhToggleIndicator('xscore', false)")
            r.kv(**{"%s_chart_errors" % name: errs[:6]})
            if [e for e in errs if "quant" in e.lower() or "score" in e.lower()]:
                fails.append("%s: page errors from the score pane %s" % (name, errs[:3]))

            r.section(name + " combined-score.html")
            errs2 = []
            page.on("pageerror", lambda e: errs2.append(str(e)[:160]))
            page.goto("%s/combined-score.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for _ in range(60):
                if safe_eval(page, "() => document.body.getAttribute('data-cs-ready') && document.querySelectorAll('#cs-trend table').length && document.querySelectorAll('#cs-alerts table').length && document.querySelectorAll('#cs-hist canvas').length"):
                    break
                page.wait_for_timeout(1000)
            page.wait_for_timeout(2500)
            info = safe_eval(page, """() => ({ready: document.body.getAttribute('data-cs-ready'),
                      first: (document.querySelector('#cs-board tbody tr') || {}).getAttribute ? document.querySelector('#cs-board tbody tr').getAttribute('data-sym') : null,
                      board: document.querySelectorAll('#cs-board tbody tr').length, tools: document.querySelectorAll('#cs-tools tbody tr').length,
                      tiles: document.querySelectorAll('#cs-today .pm-tile').length, curve: document.querySelectorAll('#cs-curve canvas').length,
                      hist: document.querySelectorAll('#cs-hist canvas').length, years: document.querySelectorAll('#cs-years .pm-yr').length,
                      stocks: document.querySelectorAll('#cs-stocks tbody tr').length, trend: document.querySelectorAll('#cs-trend table').length,
                      earn: document.querySelectorAll('#cs-earn table').length, alerts: document.querySelectorAll('#cs-alerts tbody tr').length,
                      alloc: document.querySelectorAll('#cs-alloc tbody tr').length, status: (document.getElementById('cs-status') || {}).textContent,
                      bad: /NaN|undefined/.test(document.querySelector('.container').textContent),
                      wide: document.documentElement.scrollWidth > window.innerWidth + 4})""") or {}
            r.log("%s page: %s" % (name, json.dumps(info)[:1800]))
            check(info.get("ready") == "1" and info.get("first") == "SPY" and info.get("board", 0) >= 45 and info.get("tools") == 13 and info.get("tiles") == 4
                  and info.get("curve") == 1 and info.get("hist") == 1 and info.get("years", 0) > 25 and info.get("stocks", 0) >= 20 and info.get("trend", 0) >= 2
                  and info.get("earn", 0) >= 1 and info.get("alerts") == 9 and info.get("alloc", 0) >= 4 and not info.get("bad"),
                  "%s: every section drawn, S&P 500 first on the board" % name)
            if phone:
                check(not info.get("wide"), "phone: page fits the screen width")
            for sec in ("s-today", "s-board", "s-record", "s-hist", "s-trend", "s-earn", "s-alloc", "s-alerts"):
                page.evaluate("(s) => { const e = document.getElementById(s); if (e) e.scrollIntoView({block:'start'}); }", sec)
                page.wait_for_timeout(500)
                shots["%s-page-%s" % (name, sec)] = page.screenshot(type="jpeg", quality=60)
            try:
                page.evaluate("() => { const e = document.getElementById('s-record'); if (e) e.scrollIntoView({block:'start'}); }")
                (page.tap if phone else page.click)("button[data-cs-view='yoy']", timeout=8000)
                page.wait_for_timeout(900)
                shots["%s-page-record-yoy" % name] = page.screenshot(type="jpeg", quality=60)
            except Exception as e:  # noqa: BLE001
                fails.append("%s: change-on-a-year press failed (%s)" % (name, str(e)[:120]))
            r.kv(**{"%s_page_errors" % name: errs2[:6]})
            if errs2:
                fails.append("%s: page errors on combined-score.html %s" % (name, errs2[:3]))

            r.section(name + " portfolio-builder.html")
            page.goto("%s/portfolio-builder.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            pb = None
            for _ in range(60):
                pb = safe_eval(page, "() => { const b = [].map.call(document.querySelectorAll('#pb-picks [data-pick]'), x => x.getAttribute('data-pick')); return b.length ? b : null; }")
                if pb:
                    break
                page.wait_for_timeout(1000)
            r.log("%s portfolio picks: %s" % (name, pb))
            if pb and "erc" in pb:
                try:
                    (page.tap if phone else page.click)("#pb-picks [data-pick='erc']", timeout=8000)
                    page.wait_for_timeout(1200)
                except Exception as e:  # noqa: BLE001
                    fails.append("%s: risk parity press failed (%s)" % (name, str(e)[:120]))
                shots["%s-pb-erc" % name] = page.screenshot(type="jpeg", quality=60)
            check(bool(pb) and "erc" in pb and "bl_score" in pb, "%s: portfolio builder offers risk parity and the score portfolio (%s)" % (name, pb))
            ctx.close()
        br.close()

    r.section("readings and records on hover")
    for k, p in readings.items():
        r.log("%s: %s || %s" % (k, (p.get("read") or "")[:320], (p.get("tip") or "").replace("\n", " | ")[:500]))
    for nm, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (nm, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.kv(problems=len(fails), fails=fails[:12], screenshots=len(shots))
    if fails:
        r.fail("combined score live: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("combined score live on chart.html, combined-score.html and portfolio-builder.html, desktop and phone")
