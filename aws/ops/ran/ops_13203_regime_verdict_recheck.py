"""ops 13203 - live recheck after the chart icon was renamed Verdict (the Quant line already had Regime for the HMM tool); live proof of the market regime verdict (Khalid, 2026-12-19 17:48 UTC: "consolidate all my engines to be able
to come up with one unified decision that takes all the info from various engines and process them and analyze them to come up
with one single decision for ex: risk on , risk off, inflation, deflation etc").

  1. waits for the site to serve regime-verdict.html, jh-regime-verdict.js, jh-tool-cats.js with t-regime, jh-chart-quant.js
     1.8.0, the chart engine with xrgm and jh-fred-ui 1.5.10.
  2. in a real browser (desktop 1440, phone 390): regime-verdict.html draws the decision, 7 axis tiles, the readings table, the
     history chart (score and change on a year), every other engine (S&P 500 first) and the record; a press on an axis tile
     switches the readings and history; the side drawer shows the Market regime icon under GO and a press opens its pages;
     chart.html's Quant line ends with Regime and a real press turns the pane on with today's decision. Screenshots in SHOT blocks.
Changes nothing.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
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

NAME = "ops_13203_regime_verdict_recheck"
BASE = "https://justhodl.ai"
BUCKET = "justhodl-dashboard-live"
T0 = time.time()
PANE = """(id) => { const p = document.querySelector(".osc[data-oid='" + id + "']"); if (!p) return null;
  const h = p.querySelector('.osc-host'), v = p.querySelector('.osc-v');
  return {read: v ? v.textContent : '', tip: v ? (v.title || '') : '', h: h ? Math.round(h.getBoundingClientRect().height) : 0,
          canvas: p.querySelectorAll('canvas').length}; }"""
QLINE = """() => { const q = document.querySelector('#legend .jhfu-qt'); if (!q) return null; const b = [].slice.call(q.querySelectorAll('[data-q]'));
  return {icons: b.map(x => x.textContent), right: Math.round(q.getBoundingClientRect().right), w: window.innerWidth}; }"""


def body(s3, key):
    raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def wait_chart(page, url):
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    for _ in range(90):
        if safe_eval(page, "() => !!((window.lastBars||[]).length > 100 && window.JHQuant && window.JHQuant.rvTip && window.jhToggleIndicator)") is True:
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
            if 'VERSION="1.8.0"' in p8040.get("/jh-chart-quant.js") and '{id:"xrgm",n:"' in p8040.get("/jh-chart-engine.js") \
                    and '__jhFredUi = "1.5.10"' in p8040.get("/jh-fred-ui.js") and "rv-engines" in p8040.get("/regime-verdict.html") \
                    and 'VERSION = "1.0.0"' in p8040.get("/jh-regime-verdict.js") and '"t-regime"' in p8040.get("/jh-tool-cats.js"):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(30)
    if not check(live, "justhodl.ai serves regime-verdict.html, jh-regime-verdict.js, jh-tool-cats.js with t-regime, jh-chart-quant.js 1.8.0, the engine with xrgm and jh-fred-ui 1.5.10"):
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
            press = page.tap if phone else page.click

            r.section(name + " regime-verdict.html")
            page.goto("%s/regime-verdict.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for _ in range(60):
                if safe_eval(page, "() => document.body.getAttribute('data-rv-ready') && document.body.getAttribute('data-rv-hist')"):
                    break
                page.wait_for_timeout(1000)
            page.wait_for_timeout(2000)
            info = safe_eval(page, """() => ({ready: document.body.getAttribute('data-rv-ready'), hist: document.body.getAttribute('data-rv-hist'),
                      call: ((document.querySelector('#rv-head .rv-call') || {}).textContent || ''), macro: ((document.querySelector('#rv-head .rv-call2') || {}).textContent || ''),
                      tiles: document.querySelectorAll('#rv-tiles .rv-tile').length, legs: document.querySelectorAll('#rv-legs tbody tr').length,
                      canvas: document.querySelectorAll('#rv-hist canvas').length, eng_first: ((document.querySelector('#rv-engines tbody tr') || {}).textContent || '').slice(0, 40),
                      engines: document.querySelectorAll('#rv-engines tbody tr').length, record: document.querySelectorAll('#rv-record tbody tr').length,
                      status: (document.getElementById('rv-status') || {}).textContent,
                      bad: /NaN|undefined|\\[object/.test(document.querySelector('.container').textContent),
                      wide: document.documentElement.scrollWidth > window.innerWidth + 4})""") or {}
            r.log("%s page: %s" % (name, json.dumps(info)[:1800]))
            check(info.get("ready") == "1" and info.get("hist") == "1" and info.get("call", "").startswith("RISK") and info.get("tiles") == 7
                  and info.get("legs", 0) >= 10 and info.get("canvas") == 1 and "S&P 500" in (info.get("eng_first") or "") and info.get("engines", 0) >= 12
                  and info.get("record", 0) >= 11 and not info.get("bad"), "%s: decision, 7 axes, readings, history, engines (S&P 500 first) and record drawn" % name)
            if phone:
                check(not info.get("wide"), "phone: page fits the screen width")
            for sec in ("s-today", "s-axes", "s-history", "s-engines", "s-record"):
                page.evaluate("(s) => { const e = document.getElementById(s); if (e) e.scrollIntoView({block:'start'}); }", sec)
                page.wait_for_timeout(500)
                shots["%s-page-%s" % (name, sec)] = page.screenshot(type="jpeg", quality=60)
            try:
                page.evaluate("() => { const e = document.getElementById('s-history'); if (e) e.scrollIntoView({block:'start'}); }")
                press("button[data-rv-hv='yoy']", timeout=8000)
                page.wait_for_timeout(900)
                shots["%s-page-history-yoy" % name] = page.screenshot(type="jpeg", quality=60)
                press("button[data-rv-hv='score']", timeout=8000)
                page.evaluate("() => { const e = document.getElementById('s-today'); if (e) e.scrollIntoView({block:'start'}); }")
                press("#rv-tiles .rv-tile[data-ax='inflation']", timeout=8000)
                page.wait_for_timeout(1500)
                sw = safe_eval(page, "() => ({legs: ((document.querySelector('#rv-legs .pm-note b') || {}).textContent || ''), hax: ((document.querySelector('[data-rv-hax].on') || {}).textContent || '')})") or {}
                check(sw.get("legs") == "Inflation" and sw.get("hax") == "Inflation", "%s: a press on the Inflation tile switches the readings and the history: %s" % (name, sw))
                page.evaluate("() => { const e = document.getElementById('s-history'); if (e) e.scrollIntoView({block:'start'}); }")
                page.wait_for_timeout(700)
                shots["%s-page-inflation" % name] = page.screenshot(type="jpeg", quality=60)
            except Exception as e:  # noqa: BLE001
                fails.append("%s: page press failed (%s)" % (name, str(e)[:160]))

            r.section(name + " icon under GO")
            page.evaluate("() => { try { localStorage.removeItem('jh_navicons'); } catch (e) {} }")
            page.goto("%s/regime-verdict.html?r=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for _ in range(40):
                if safe_eval(page, "() => !!document.querySelector('#jhnav-tiles .jhnav-tile')") is True:
                    break
                page.wait_for_timeout(500)
            try:
                if phone:
                    page.tap(".jhnav-handle")
                else:
                    page.keyboard.press("Control+b")
                page.wait_for_timeout(800)
                tiles = safe_eval(page, "() => [].map.call(document.querySelectorAll('#jhnav-tiles .jhnav-tile'), t => t.getAttribute('data-icon'))") or []
                check("t-regime" in tiles, "%s: the Market regime icon sits under GO: %s" % (name, tiles))
                press('#jhnav-tiles .jhnav-tile[data-icon="t-regime"]', timeout=8000)
                page.wait_for_timeout(600)
                pan = safe_eval(page, "() => { const p = document.querySelector('.jhnav-tpanel'); return p ? {title: (p.querySelector('.jhnav-tph') || {}).textContent, links: p.querySelectorAll('.jhnav-tlink').length} : null; }")
                check(bool(pan) and "Market regime" in (pan.get("title") or "") and pan.get("links", 0) >= 10, "%s: a press opens its pages: %s" % (name, pan))
                shots["%s-drawer-regime-icon" % name] = page.screenshot(type="jpeg", quality=60)
            except Exception as e:  # noqa: BLE001
                fails.append("%s: drawer check failed (%s)" % (name, str(e)[:160]))

            for sym, tag in (("%5EGSPC", "gspc"), ("NVDA", "nvda")):
                r.section("%s chart %s" % (name, tag))
                ok = False
                for _ in range(3):
                    ok = wait_chart(page, "%s/chart.html?s=%s&nocache=%d" % (BASE, sym, time.time() * 1000))
                    if ok:
                        break
                    page.wait_for_timeout(15000)
                if not check(ok, "%s: chart.html loaded %s" % (name, tag)):
                    continue
                for pid in ["xrgm", "xeps", "xdxy", "xscore", "xliq", "xvts", "xpick", "xrun", "xvol", "xchop", "xspr", "xpve", "xtrend", "xbeta", "xyoy"]:
                    safe_eval(page, "() => window.jhToggleIndicator('%s', false)" % pid)
                page.wait_for_timeout(1500)
                if tag == "gspc":
                    ql = safe_eval(page, QLINE) or {}
                    r.log("%s Quant line: %s" % (name, json.dumps(ql)[:900]))
                    ic = ql.get("icons") or []
                    check(ic[-1:] == ["Verdict"] and ic.count("Regime") == 1, "%s: Verdict ends the Quant line (%d icons)" % (name, len(ic)))
                    if phone:
                        check((ql.get("right") or 0) <= (ql.get("w") or 0) + 2, "phone: the Quant line wraps inside the screen")
                try:
                    press("#legend .jhfu-qt [data-q='ind:xrgm']", timeout=8000)
                    page.wait_for_timeout(2500)
                except Exception as e:  # noqa: BLE001
                    fails.append("%s: press on Verdict failed (%s)" % (name, str(e)[:160]))
                if not safe_eval(page, "() => window.jhIndicatorOn('xrgm')"):
                    fails.append("%s %s: pressing Verdict did not turn the pane on" % (name, tag))
                    safe_eval(page, "() => window.jhToggleIndicator('xrgm', true)")
                    page.wait_for_timeout(800)
                p = read_pane(page, "xrgm")
                rd = (p or {}).get("read") or ""
                bad = (not p) or any(w in rd for w in ("could not", "NaN", "undefined", "no data", "loading", "no regime")) or p.get("canvas", 0) < 1 or p.get("h", 0) < 30
                if p and not (rd.startswith("Regime verdict") or (phone and rd.startswith("Risk"))):
                    bad = True
                if p and ("regime-verdict" not in (p.get("tip") or "") or "1996-2010" not in (p.get("tip") or "")):
                    bad = True
                if check(not bad, "%s %s xrgm: %s" % (name, tag, rd[:300] if p else "no pane")):
                    readings["%s-%s-xrgm" % (name, tag)] = p
                page.evaluate("() => { const p = document.querySelector(\".osc[data-oid='xrgm']\"); if (p) p.scrollIntoView({block:'end'}); }")
                page.wait_for_timeout(800)
                shots["%s-%s-regime-pane" % (name, tag)] = page.screenshot(type="jpeg", quality=60)
                safe_eval(page, "() => window.jhToggleIndicator('xrgm', false)")
            r.kv(**{"%s_errors" % name: errs[:6]})
            if [e for e in errs if "regime" in e.lower() or "quant" in e.lower() or "toolcat" in e.lower()]:
                fails.append("%s: page errors %s" % (name, errs[:3]))
            ctx.close()
        br.close()

    r.section("readings and records on hover")
    for k, p in readings.items():
        r.log("%s: %s || %s" % (k, (p.get("read") or "")[:320], (p.get("tip") or "").replace("\n", " | ")[:900]))
    for nm, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (nm, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.kv(problems=len(fails), fails=fails[:12], screenshots=len(shots))
    if fails:
        r.fail("regime verdict live: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("market regime verdict live: page, icon under GO, Regime pane, desktop and phone")
