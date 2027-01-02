"""ops 14601 - live proof of proven tools first (Khalid, 2026-12-21 22:02 UTC, "Build all three").

In a real browser, desktop 1440 and phone 390, on justhodl.ai:
  1. proven-tools.html: counts, the S&P 500 held first in every list, the return against worst fall picture, its hover and its toggle.
  2. chart.html: Turns and Quant icons proven first, Reference closed, one press opens it, a reference icon still draws its pane and
     stays in view when the group closes; the Indicators menu's QUANT part in three groups with all its rows.
  3. bb-go.html: Proven and Cuts risk right after Popular, Reference last, no command lost, a saved favourite still there.
  4. the side drawer: the Proven tools icon and the Risk tools panel in groups with every page; quant-tools.html proven first.
Changes nothing on the site. Screenshots in SHOT blocks.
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
NAME = "ops_14601_proven_tools_live"
BASE = "https://justhodl.ai"

GROUPS = """() => { const f = (q) => q ? {seq: [].map.call(q.children, c => c.classList.contains('jhfu-gl') || c.classList.contains('jhfu-rt') ? '#' + c.textContent.replace(/[^A-Za-z ]/g,'').trim() : (c.getAttribute('data-q') ? c.textContent : '')).filter(Boolean),
   vis: [].filter.call(q.querySelectorAll('[data-q]'), b => b.offsetParent).length, n: q.querySelectorAll('[data-q]').length} : null;
   const q = document.querySelector('#legend .jhfu-qt'); return {quant: f(q), turns: f(document.querySelector('#legend .jhfu-t:not(.jhfu-qt)'))}; }"""

with report(NAME) as r:
    fails, shots = [], {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    r.section("1. the site serves it")
    live = False
    for _ in range(70):
        try:
            if "pt-map" in p8040.get("/proven-tools.html") and 'VERSION = "1.0.0"' in p8040.get("/jh-tool-verdicts.js") and '"t-proven"' in p8040.get("/jh-tool-cats.js") \
                    and "verdictGroups" in p8040.get("/jh-fred-ui.js") and "byVerdict" in p8040.get("/bb-go.html") and '"justhodl-tool-verdicts"' in p8040.get("/data/tool-verdicts.json?x=%d" % time.time()):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(20)
    if not check(live, "justhodl.ai serves the page, the shared file and data/tool-verdicts.json"):
        sys.exit(1)

    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, vw, vh, phone in (("desktop", 1440, 900, False), ("phone", 390, 844, True)):
            kw = dict(viewport={"width": vw, "height": vh})
            if phone:
                kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
            ctx = br.new_context(**kw)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:160]))
            press = page.tap if phone else page.click

            def shot(k):
                shots["%s-%s" % (name, k)] = page.screenshot(type="jpeg", quality=60)

            def go(path, ready, secs=60):
                page.goto("%s%s%snocache=%d" % (BASE, path, "&" if "?" in path else "?", time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                for _ in range(secs):
                    if safe_eval(page, ready) is True:
                        return True
                    page.wait_for_timeout(1000)
                return False

            r.section(name + " proven-tools.html")
            go("/proven-tools.html", "() => document.querySelectorAll('.pt-dot').length > 5")
            info = safe_eval(page, """() => ({status: document.getElementById('pt-status').textContent, tiles: [].map.call(document.querySelectorAll('.pt-tile .big'), e => +e.textContent), dots: document.querySelectorAll('.pt-dot').length,
                 first: ['pt-proven','pt-risk','pt-ref'].map(i => document.querySelector('#' + i + ' tbody tr').getAttribute('data-t')), rows: ['pt-proven','pt-risk','pt-ref','pt-untested','pt-rules'].map(i => document.querySelectorAll('#' + i + ' tr[data-id]').length),
                 bad: /NaN|undefined|\\[object/.test(document.querySelector('.container').textContent), wide: document.documentElement.scrollWidth > window.innerWidth + 4})""") or {}
            r.log(json.dumps(info)[:1500])
            t, w = info.get("tiles") or [0, 0, 0, 0], info.get("rows") or []
            check(info.get("first") == ["SPY"] * 3 and w[:4] == t and t[0] >= 15 and info.get("dots", 0) >= 20 and not info.get("bad") and not info.get("wide"), "%s: page draws, S&P 500 held first in each list, counts match rows %s" % (name, t))
            shot("page-top")
            page.evaluate("() => document.getElementById('s-map').scrollIntoView()")
            page.wait_for_timeout(500)
            safe_eval(page, "() => document.querySelector('.pt-dot[data-id=\"vrp\"]').dispatchEvent(new MouseEvent('mouseenter'))")
            page.wait_for_timeout(300)
            tip = safe_eval(page, "() => { const e = document.querySelector('.pt-tip'); return e.hidden ? '' : e.textContent; }")
            check("Volatility risk premium" in str(tip), "%s: a mark tells its numbers: %s" % (name, tip))
            shot("page-map")
            press("[data-pt-half='early']")
            page.wait_for_timeout(500)
            check((safe_eval(page, "() => document.querySelectorAll('.pt-dot').length") or 0) >= 20, "%s: 1996-2010 view draws" % name)
            shot("page-map-early")
            for s in ("s-proven", "s-ref", "s-untested"):
                page.evaluate("(s) => document.getElementById(s).scrollIntoView()", s)
                page.wait_for_timeout(300)
                shot("page-" + s)

            r.section(name + " chart")
            got = go("/chart.html?s=SPY", "() => !!document.querySelector('#legend .jhfu-qt .jhfu-rt')", 90)
            page.wait_for_timeout(2500)
            g = safe_eval(page, GROUPS) or {}
            r.log(json.dumps(g)[:1500])
            q, tn = g.get("quant") or {}, g.get("turns") or {}
            check(got and [x for x in q.get("seq", []) if x.startswith("#")] == ["#Proven", "#Cuts risk", "#Reference"] and [x for x in tn.get("seq", []) if x.startswith("#")] == ["#Proven", "#Cuts risk", "#Reference"]
                  and q.get("n") == 28 and tn.get("n") == 5 and q.get("vis", 99) < 28, "%s: Turns and Quant icons in three groups, all 33 still there" % name)
            shot("chart-grouped")
            press("#legend .jhfu-qt .jhfu-rt")
            page.wait_for_timeout(400)
            o = (safe_eval(page, GROUPS) or {}).get("quant") or {}
            check(o.get("vis") == 28, "%s: one press on Reference shows every icon (%s)" % (name, o.get("vis")))
            shot("chart-reference-open")
            press("#legend .jhfu-qt [data-q='ind:xhurst']")
            page.wait_for_timeout(2500)
            press("#legend .jhfu-qt .jhfu-rt")
            page.wait_for_timeout(400)
            h = safe_eval(page, "() => ({on: window.jhIndicatorOn('xhurst'), pane: !!document.querySelector(\".osc[data-oid='xhurst']\"), seen: !!document.querySelector(\"#legend .jhfu-qt [data-q='ind:xhurst']\").offsetParent})") or {}
            check(h.get("on") and h.get("pane") and h.get("seen"), "%s: a reference icon still opens its pane and stays in view while it is on: %s" % (name, h))
            safe_eval(page, "() => { window.jhToggleIndicator('xhurst', false); return 1; }")
            safe_eval(page, "() => { document.getElementById('btn-ind').click(); return 1; }")
            page.wait_for_timeout(900)
            m = safe_eval(page, """() => { const m = document.getElementById('menu'), l = [].map.call(m.querySelectorAll('.lab'), e => e.textContent.trim()); const ids = [].map.call(m.querySelectorAll('.irow [data-tog]'), e => e.getAttribute('data-tog'));
                 return {labs: l.filter(x => /^QUANT/.test(x)), badges: m.querySelectorAll('.jhtv').length, quant: ['xmom','xgarch','xhurst','xrgm','xval','kalm','xdxy'].every(i => ids.indexOf(i) >= 0), n: ids.length}; }""") or {}
            check(len(m.get("labs") or []) == 3 and m.get("quant") and m.get("badges", 0) >= 30, "%s: Indicators menu grouped: %s" % (name, m))
            safe_eval(page, "() => { const e = document.querySelector('#menu .lab[data-jhtv=proven]'); if (e) e.scrollIntoView(); return 1; }")
            page.wait_for_timeout(300)
            shot("chart-indicators-menu")

            r.section(name + " GO")
            page.evaluate("() => localStorage.setItem('jh_favs', JSON.stringify(['/theme-heat.html']))")
            go("/bb-go.html", "() => !!document.getElementById('g-tv-proven')")
            page.wait_for_timeout(1500)
            b = safe_eval(page, """() => { const s = [].filter.call(document.querySelectorAll('#board .grp'), x => x.style.display !== 'none').map(x => [x.id, x.querySelectorAll('.fn').length]); const u = new Set([].map.call(document.querySelectorAll('#board .grp:not(.pop):not(.fav) .fn'), x => x.dataset.fn));
                 return {s: s, unique: u.size, moved: [].map.call(document.querySelectorAll('#board .grp:not(.pop):not(.fav) .fn'), x => 1).length, all: window.jhBbGo.catalog().length, fav: document.querySelectorAll('#favgrid .fn').length}; }""") or {}
            r.log(json.dumps(b)[:1500])
            ids = [x[0] for x in b.get("s") or []]
            check(ids[:4] == ["g-fav", "g-popular", "g-tv-proven", "g-tv-risk"] and ids[-1:] == ["g-tv-ref"] and b.get("unique") == b.get("all") == b.get("moved") and b.get("fav") == 1, "%s: GO board: proven and cuts risk first, reference last, all %s commands there once, favourite kept" % (name, b.get("all")))
            page.evaluate("() => document.getElementById('g-tv-proven').scrollIntoView()")
            page.wait_for_timeout(300)
            shot("go-proven")
            page.evaluate("() => localStorage.removeItem('jh_favs')")

            r.section(name + " drawer and quant tools")
            go("/quant-tools.html", "() => document.querySelectorAll('#qt-score tr.grp').length >= 2 && !!document.querySelector('#jhnav-tiles .jhnav-tile')")
            k = safe_eval(page, "() => ({heads: [].map.call(document.querySelectorAll('#qt-score tr.grp'), e => e.textContent), first: document.querySelector('#qt-score tbody tr:nth-child(2) .qt-v').textContent})") or {}
            check(len(k.get("heads") or []) == 3 and "EDGE" in str(k.get("first")), "%s: quant tools scorecard proven first: %s" % (name, k))
            page.evaluate("() => document.getElementById('s-score').scrollIntoView()")
            page.wait_for_timeout(300)
            shot("quant-tools-score")
            try:
                if phone:
                    page.tap(".jhnav-handle")
                else:
                    page.keyboard.press("Control+b")
                page.wait_for_timeout(800)
                for tid, least in (("t-proven", 30), ("t-risk", 13)):
                    press('#jhnav-tiles .jhnav-tile[data-icon="%s"]' % tid, timeout=8000)
                    page.wait_for_timeout(700)
                    p = safe_eval(page, "() => { const p = document.querySelector('.jhnav-tpanel'); return p ? {t: p.querySelector('.jhnav-tph').textContent, g: [].map.call(p.querySelectorAll('.jhnav-tgh'), e => e.textContent), n: p.querySelectorAll('.jhnav-tlink').length} : null; }") or {}
                    check(p.get("n", 0) >= least and len(p.get("g") or []) >= 3, "%s: %s panel grouped: %s" % (name, tid, p))
                    shot("drawer-" + tid)
            except Exception as e:  # noqa: BLE001
                check(False, "%s: drawer check failed (%s)" % (name, str(e)[:200]))
            r.kv(**{"%s_errors" % name: errs[:6]})
            check(not [e for e in errs if "verdict" in e.lower() or "proven" in e.lower() or "JHTool" in e], "%s: no script errors from the new files" % name)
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
        r.fail("proven tools live: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("proven tools live on desktop and phone")
