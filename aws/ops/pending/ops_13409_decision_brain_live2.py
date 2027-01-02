"""ops 13409 - live proof of the final decisions page with the brain notes engine (coordinator relay 2026-12-21 18:36 UTC: his brain notes feed his engines, Final decisions included), re-running every 13406 check. Earlier text kept below:
live proof of the final decisions page visuals (Khalid, 2026-12-21 16:37 UTC: "Final conclusion in final Decisions
is amazing. Improve it even further. Keep whats in there dont change it. Just add things to it that would improve it and add
visuals to process all the data easily. I love visuals"). Re-runs every 13403 check (nothing that was there may change) and adds
the new visuals: every call on one scale, reward vs risk map, grade ring, agreement, the overall call since 1996 (three views),
what pushes each decision, the engine map, the heat map since 1996 (two views), rule vs hold and sector bars.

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

NAME = "ops_13409_decision_brain_live2"
EXPECT_BRAIN_SPY = True  # set from ops 13407's read of data/brain-check.json by_topic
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
            if "dd-engines" in p8040.get("/decisions.html") and 'Brain notes: the rules' in p8040.get("/decisions.html") and '"1.0.2"' in p8040.get("/data/decision-desk.json?y=%d" % time.time()) and "s-heat" in p8040.get("/decisions.html") \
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
            for _ in range(30):
                if safe_eval(page, "() => document.body.getAttribute('data-dd-viz') && document.body.getAttribute('data-dd-viz2')"):
                    break
                page.wait_for_timeout(1000)
            page.wait_for_timeout(1200)
            vz = safe_eval(page, """() => ({viz: document.body.getAttribute('data-dd-viz'), viz2: document.body.getAttribute('data-dd-viz2'),
                      meter: document.querySelectorAll('#dd-meter .dd-mrow[data-dd-go]').length, meter_first: ((document.querySelector('#dd-meter .dd-mrow[data-dd-go]') || {}).getAttribute ? document.querySelector('#dd-meter .dd-mrow[data-dd-go]').getAttribute('data-dd-go') : ''),
                      bars: document.querySelectorAll('#dd-meter .dd-mbar').length, ya: document.querySelectorAll('#dd-meter .dd-mya').length,
                      dots: document.querySelectorAll('#dd-rmap circle').length, ring: document.querySelectorAll('#dd-gmix .dd-donut path').length, gbars: document.querySelectorAll('#dd-gmix .dd-grow').length,
                      agree: document.querySelectorAll('#dd-agree .dd-arow[data-dd-go]').length, stnow: ((document.querySelector('#dd-stsum .dd-stnow .big') || {}).textContent || ''),
                      stcanvas: document.querySelectorAll('#dd-stchart canvas').length, strec: document.querySelectorAll('#dd-strec tbody tr').length,
                      pull: document.querySelectorAll('#dd-pull .dd-prow').length, pull_t: ((document.querySelector('#dd-pull .pm-sub') || {}).textContent || '').slice(0, 80),
                      emap: document.querySelectorAll('#dd-emap tbody tr').length, ecells: document.querySelectorAll('#dd-emap td.dd-ecell[data-dd-go]').length,
                      heat: document.querySelectorAll('#dd-heat canvas').length, heat_h: ((document.querySelector('#dd-heat canvas') || {}).clientHeight || 0),
                      recviz: document.querySelectorAll('#dd-recviz .dd-drow[data-dd-go]').length, secviz: document.querySelectorAll('#dd-secviz .dd-srow').length,
                      secs: [].map.call(document.querySelectorAll('section[data-jh-sec]'), s => s.id).join(','),
                      bad: /NaN|undefined|\\[object/.test(document.querySelector('.container').textContent)})""") or {}
            r.log("%s visuals: %s" % (name, json.dumps(vz)[:2400]))
            brn = safe_eval(page, """() => ({eng: /Brain notes/.test((document.getElementById('dd-engines') || {}).textContent || ''),
                      map: [].some.call(document.querySelectorAll('#dd-emap td.nm'), td => /Brain notes/.test(td.textContent))})""") or {}
            r.log("%s brain: %s" % (name, brn))
            if EXPECT_BRAIN_SPY:
                check(brn.get("eng") is True, "%s: Brain notes graded under the S&P 500 decision" % name)
            check(vz.get("viz") == "1" and vz.get("viz2") == "1" and vz.get("meter", 0) >= 15 and vz.get("meter_first") == "spy" and vz.get("bars", 0) >= 14 and vz.get("ya", 0) >= 10
                  and vz.get("dots") == 9 and vz.get("ring", 0) >= 4 and vz.get("gbars") == 17 and vz.get("agree", 0) >= 15 and len(vz.get("stnow") or "") > 3
                  and vz.get("stcanvas") == 1 and vz.get("strec") == 5 and vz.get("pull", 0) >= 3 and "S&P 500" in (vz.get("pull_t") or "")
                  and vz.get("emap") == 30 and vz.get("ecells", 0) >= 60 and vz.get("heat") == 1 and vz.get("heat_h", 0) >= 200 and vz.get("recviz") == 9 and vz.get("secviz", 0) >= 9
                  and vz.get("secs") == "s-today,s-glance,s-overall,s-topics,s-engines,s-map,s-history,s-heat,s-record,s-sectors,s-method" and not vz.get("bad"),
                  "%s: every new visual drawn (meter S&P 500 first, reward map 9 markets, grade ring, agreement, overall call since 1996 + record, pull, engine map, heat map, rule vs hold, sector bars), sections in order" % name)
            if phone:
                check(not info.get("wide"), "phone: page fits the screen width")
            for sec in ("s-today", "s-glance", "s-overall", "s-topics", "s-engines", "s-map", "s-history", "s-heat", "s-record", "s-sectors"):
                page.evaluate("(s) => { const e = document.getElementById(s); if (e) e.scrollIntoView({block:'start'}); }", sec)
                page.wait_for_timeout(500)
                shots["%s-page-%s" % (name, sec)] = page.screenshot(type="jpeg", quality=60)
            try:
                page.evaluate("() => { const e = document.getElementById('s-history'); if (e) e.scrollIntoView({block:'start'}); }")
                press("button[data-dd-hv='yoy']", timeout=8000)
                page.wait_for_timeout(900)
                shots["%s-page-history-yoy" % name] = page.screenshot(type="jpeg", quality=60)
                press("button[data-dd-hv='score']", timeout=8000)
                for sv in ("yoy", "breadth"):
                    page.evaluate("() => { const e = document.getElementById('s-overall'); if (e) e.scrollIntoView({block:'start'}); }")
                    press("button[data-dd-sv='%s']" % sv, timeout=8000)
                    page.wait_for_timeout(800)
                    on = safe_eval(page, "() => ((document.querySelector('[data-dd-sv].on') || {}).getAttribute ? document.querySelector('[data-dd-sv].on').getAttribute('data-dd-sv') : '') + '|' + document.querySelectorAll('#dd-stchart canvas').length")
                    check(on == "%s|1" % sv, "%s: overall call view %s draws: %s" % (name, sv, on))
                    shots["%s-overall-%s" % (name, sv)] = page.screenshot(type="jpeg", quality=60)
                press("button[data-dd-sv='score']", timeout=8000)
                page.evaluate("() => { const e = document.getElementById('s-heat'); if (e) e.scrollIntoView({block:'start'}); }")
                press("button[data-dd-hm='yoy']", timeout=8000)
                page.wait_for_timeout(800)
                hm = safe_eval(page, "() => ((document.querySelector('[data-dd-hm].on') || {}).textContent || '') + '|' + document.querySelectorAll('#dd-heat canvas').length")
                check(hm == "Change on a year|1", "%s: heat map change on a year draws: %s" % (name, hm))
                shots["%s-heat-yoy" % name] = page.screenshot(type="jpeg", quality=60)
                page.evaluate("() => { const e = document.getElementById('s-map'); if (e) e.scrollIntoView({block:'start'}); }")
                press("button[data-dd-emall]", timeout=8000)
                page.wait_for_timeout(600)
                em = safe_eval(page, "() => document.querySelectorAll('#dd-emap tbody tr').length") or 0
                check(em > 30, "%s: Show all opens every engine in the map: %s rows" % (name, em))
                page.evaluate("() => { const e = document.getElementById('s-topics'); if (e) e.scrollIntoView({block:'start'}); }")
                press("#dd-tiles .dd-tile[data-dd-topic='gold']", timeout=8000)
                page.wait_for_timeout(1500)
                sw = safe_eval(page, "() => ({eng: ((document.querySelector('#dd-engines .pm-note b') || {}).textContent || ''), ht: ((document.querySelector('[data-dd-ht].on') || {}).textContent || ''), t: ((document.querySelector('[data-dd-t].on') || {}).textContent || '')})") or {}
                check(sw.get("eng") == "Gold" and sw.get("ht") == "Gold", "%s: a press on the Gold tile switches the engines and the history: %s" % (name, sw))
                pg = safe_eval(page, "() => ((document.querySelector('#dd-pull .pm-sub') || {}).textContent || '').slice(0, 60)") or ""
                check("Gold" in pg, "%s: what pushes the decision follows the topic: %s" % (name, pg))
                page.evaluate("() => { const e = document.getElementById('s-engines'); if (e) e.scrollIntoView({block:'start'}); }")
                page.wait_for_timeout(700)
                shots["%s-page-gold-engines" % name] = page.screenshot(type="jpeg", quality=60)
                page.evaluate("() => { const e = document.getElementById('s-glance'); if (e) e.scrollIntoView({block:'start'}); }")
                press("#dd-meter .dd-mrow[data-dd-go='bonds']", timeout=8000)
                page.wait_for_timeout(1200)
                mb = safe_eval(page, "() => ((document.querySelector('#dd-engines .pm-note b') || {}).textContent || '')") or ""
                check(mb == "Long Treasuries", "%s: a press on a meter row opens that topic's engines: %s" % (name, mb))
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
    r.ok("final decisions visuals live: every earlier check plus the new visuals, desktop and phone")
