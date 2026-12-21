"""ops 13403 - live proof of the final decisions page (Khalid, 2026-12-21 14:45 UTC: "unifiying different data from different
engines and pages to come with with one unified decision ... Analyze them all , rank them based on their importance and grade
them all and finally come up with one final conclusion").

  1. waits for the site to serve decisions.html, jh-decision-desk.js and jh-tool-cats.js with t-decide, and for the engine's
     data/decision-desk.json.
  2. in a real browser (desktop 1440, phone 390): decisions.html draws the conclusion, the reward-for-risk table (S&P 500 first),
     17 topic tiles (S&P 500 first), the ranked and graded engine table, the history chart (score and change on a year), the
     record and the sector board; a press on the Gold tile switches the engine table and history to gold; the side drawer shows
     the Final decisions icon under GO and a press opens its pages. Screenshots in SHOT blocks.
Changes nothing.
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

NAME = "ops_13403_decision_desk_live"
BASE = "https://justhodl.ai"

with report(NAME) as r:
    fails, shots = [], {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    r.section("1. site serves the page and the engine's document")
    live = False
    for _ in range(80):
        try:
            if "dd-engines" in p8040.get("/decisions.html") and 'VERSION = "1.0.0"' in p8040.get("/jh-decision-desk.js") \
                    and '"t-decide"' in p8040.get("/jh-tool-cats.js") and '"justhodl-decision-desk"' in p8040.get("/data/decision-desk.json?x=%d" % time.time()):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(30)
    if not check(live, "justhodl.ai serves decisions.html, jh-decision-desk.js, jh-tool-cats.js with t-decide and data/decision-desk.json"):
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

            r.section(name + " decisions.html")
            page.goto("%s/decisions.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for _ in range(60):
                if safe_eval(page, "() => document.body.getAttribute('data-dd-ready') && document.body.getAttribute('data-dd-hist')"):
                    break
                page.wait_for_timeout(1000)
            page.wait_for_timeout(2000)
            info = safe_eval(page, """() => ({ready: document.body.getAttribute('data-dd-ready'), hist: document.body.getAttribute('data-dd-hist'),
                      stance: ((document.querySelector('#dd-head .rv-call') || {}).textContent || ''), why: ((document.querySelector('#dd-head') || {}).textContent || '').slice(0, 600),
                      reward_first: ((document.querySelector('#dd-reward tbody tr') || {}).textContent || '').slice(0, 40), reward: document.querySelectorAll('#dd-reward tbody tr').length,
                      tiles: document.querySelectorAll('#dd-tiles .dd-tile').length, first_tile: ((document.querySelector('#dd-tiles .dd-tile') || {}).getAttribute ? document.querySelector('#dd-tiles .dd-tile').getAttribute('data-dd-topic') : ''),
                      engines: document.querySelectorAll('#dd-engines tbody tr').length, grades: document.querySelectorAll('#dd-engines .dd-g').length,
                      canvas: document.querySelectorAll('#dd-hist canvas').length, record: document.querySelectorAll('#dd-record tbody tr').length,
                      sectors: document.querySelectorAll('#dd-sectors tbody tr').length, status: (document.getElementById('dd-status') || {}).textContent,
                      bad: /NaN|undefined|\\[object/.test(document.querySelector('.container').textContent),
                      wide: document.documentElement.scrollWidth > window.innerWidth + 4})""") or {}
            r.log("%s page: %s" % (name, json.dumps(info)[:2400]))
            check(info.get("ready") == "1" and info.get("hist") == "1" and len(info.get("stance") or "") > 3 and info.get("tiles") == 17
                  and info.get("first_tile") == "spy" and "S&P 500" in (info.get("reward_first") or "") and info.get("reward") == 9
                  and info.get("engines", 0) >= 10 and info.get("grades", 0) >= 10 and info.get("canvas") == 1 and info.get("record", 0) >= 17
                  and info.get("sectors", 0) >= 9 and not info.get("bad"),
                  "%s: conclusion, reward table (S&P 500 first), 17 topics (S&P 500 first), graded engines, history, record and sectors drawn" % name)
            if phone:
                check(not info.get("wide"), "phone: page fits the screen width")
            for sec in ("s-today", "s-topics", "s-engines", "s-history", "s-record", "s-sectors"):
                page.evaluate("(s) => { const e = document.getElementById(s); if (e) e.scrollIntoView({block:'start'}); }", sec)
                page.wait_for_timeout(500)
                shots["%s-page-%s" % (name, sec)] = page.screenshot(type="jpeg", quality=60)
            try:
                page.evaluate("() => { const e = document.getElementById('s-history'); if (e) e.scrollIntoView({block:'start'}); }")
                press("button[data-dd-hv='yoy']", timeout=8000)
                page.wait_for_timeout(900)
                shots["%s-page-history-yoy" % name] = page.screenshot(type="jpeg", quality=60)
                press("button[data-dd-hv='score']", timeout=8000)
                page.evaluate("() => { const e = document.getElementById('s-topics'); if (e) e.scrollIntoView({block:'start'}); }")
                press("#dd-tiles .dd-tile[data-dd-topic='gold']", timeout=8000)
                page.wait_for_timeout(1500)
                sw = safe_eval(page, "() => ({eng: ((document.querySelector('#dd-engines .pm-note b') || {}).textContent || ''), ht: ((document.querySelector('[data-dd-ht].on') || {}).textContent || ''), t: ((document.querySelector('[data-dd-t].on') || {}).textContent || '')})") or {}
                check(sw.get("eng") == "Gold" and sw.get("ht") == "Gold", "%s: a press on the Gold tile switches the engines and the history: %s" % (name, sw))
                page.evaluate("() => { const e = document.getElementById('s-engines'); if (e) e.scrollIntoView({block:'start'}); }")
                page.wait_for_timeout(700)
                shots["%s-page-gold-engines" % name] = page.screenshot(type="jpeg", quality=60)
            except Exception as e:  # noqa: BLE001
                fails.append("%s: page press failed (%s)" % (name, str(e)[:160]))

            r.section(name + " icon under GO")
            page.evaluate("() => { try { localStorage.removeItem('jh_navicons'); } catch (e) {} }")
            page.goto("%s/decisions.html?r=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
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
                check("t-decide" in tiles, "%s: the Final decisions icon sits under GO: %s" % (name, tiles))
                press('#jhnav-tiles .jhnav-tile[data-icon="t-decide"]', timeout=8000)
                page.wait_for_timeout(600)
                pan = safe_eval(page, "() => { const p = document.querySelector('.jhnav-tpanel'); return p ? {title: (p.querySelector('.jhnav-tph') || {}).textContent, links: p.querySelectorAll('.jhnav-tlink').length} : null; }")
                check(bool(pan) and "Final decisions" in (pan.get("title") or "") and pan.get("links", 0) >= 10, "%s: a press opens its pages: %s" % (name, pan))
                shots["%s-drawer-decide-icon" % name] = page.screenshot(type="jpeg", quality=60)
            except Exception as e:  # noqa: BLE001
                fails.append("%s: drawer check failed (%s)" % (name, str(e)[:160]))
            r.kv(**{"%s_errors" % name: errs[:6]})
            if [e for e in errs if "decision" in e.lower() or "toolcat" in e.lower()]:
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
        r.fail("final decisions live: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("final decisions live: page, icon under GO, desktop and phone")
