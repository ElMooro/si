"""ops 19301 - the S&P 500 drop box on the chart (jh-chart-spx.js; Khalid, 2026-12-30 15:23 UTC "add more sp 500 indicator to my chart under a
drop box sp500 also add ccc semi worst indicator there and financial conditions indicator and us treasuries total fails"). Real presses on a
desktop 1440 screen and phones of 390 and 360, every one of the box's own windows, a stock's chart, the year change buttons. Before the engine
edit is live it runs as a preview: the live engine with the ledger layer's edits put in, inside this browser only. Nothing is written anywhere
and nothing is charged. Pictures and readings are sealed for the session that asked (some rows are licensed)."""
from pathlib import Path
import base64
import hashlib
import importlib.util
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
from ops_report import report  # noqa: E402
import door_browser as DOOR  # noqa: E402
from sealed_report import seal  # noqa: E402

CERT = """-----BEGIN CERTIFICATE-----
MIIEGzCCAoOgAwIBAgIUByJa8VW4Mc9FqcTpUUGttxWKLwcwDQYJKoZIhvcNAQEL
BQAwHTEbMBkGA1UEAwwSb3BzLXNlYWxlZC1zcHgtYm94MB4XDTI2MTIzMDE1Mjcw
M1oXDTI3MDIwODE1MjcwM1owHTEbMBkGA1UEAwwSb3BzLXNlYWxlZC1zcHgtYm94
MIIBojANBgkqhkiG9w0BAQEFAAOCAY8AMIIBigKCAYEA1XOY4MOXTyXgAu7mD1IT
ZfZa18P2bwMc4fURDId0mieBTAUwDn4b+SeLAKRb6vJqWfEKW85YrUZcvkj3iktL
tbikehzsJ3t2ddHmkS56KeXDaP8dJk1fgFZ/kU6LSvn+sr6orkjGQYLXy0UWmzTc
90SlCyVyCLUAajHJY/G5qPIiVv8ENoxHQqEjdxmFgd4/aahDzlGgrrDJ+d7/FxXJ
4k60H5Vi4IbND9DpMLDfYPnF1wocJ4RBzOpT7fR3yPg6MN/4EGrdFa9OM1Kw66qv
Ymn1sBTrMuqR6I03fIAhWKzIFD5f9etb769i4KfzRsDvHqCxYVjUoqgCzaDTUCsu
k6wyNedH0EDbpc6JaM8M+4yxlOsHSIHmaD5IqVpaSRwfyDwDZIT629q9hyl2Ezc3
SBtHaHuqdPoXs2lPzYBWUu11Xk5nKpacILukQuAJn0TrlAjFZu12hI/3OhN54pU6
YJfI6Qfj50bNBozzgdWSuTeVi0EwkF2Rg07mvg5zAzqrAgMBAAGjUzBRMB0GA1Ud
DgQWBBQ1ceKtYuEKawCy6fLzodxbdfFqjzAfBgNVHSMEGDAWgBQ1ceKtYuEKawCy
6fLzodxbdfFqjzAPBgNVHRMBAf8EBTADAQH/MA0GCSqGSIb3DQEBCwUAA4IBgQBT
qzYUsHpGtz//yMJ2qWJXoR9zjMSxPjInRYN33U4JBl1l9Piz7qfkHypREmn+WD5F
jLq8eU5DS3msuQfTBHtpYQ+/cRWAFG4A5eFMZNhvy+5cwkfn9+DRyVtxn79wbVzY
RQTLU+MCzHnPjs1ZxK5GxM8eCor5U4bNKvlq7n4cPp+20rWdGKW7zAEc3CL89c+y
8qlly/tlG62bmbVUpgOgoOb1y2KKMbj94+M9fa4WgfbCzLNuxKUyUziOSd+1F7xK
KWUxyyfGiUaBxU399vvXsXdsNwEyngKBzehx4lSzUQFZuLfrleCko2iUdu9EJ/P6
7Cc3Z2E1aFw7LBXFrdfLphQqoCC34QN4ezwkImNtvxSSn01NflkaQb5PFCG0kWW7
uOlATLxjdqfdXS6jRwf1p1VsjzVDgiRt2iQhp9jEfNmN30QUUl+91YHSkJ2aMPJV
iXhSs+CRVDPtNujZRNAL8nyJ1zoACG8VsScTdEZugvXYz+zkd6UBwGmmROe/ifY=
-----END CERTIFICATE-----
"""
_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
safe_eval = p8040.safe_eval
LAYER = json.loads((ROOT / "tests/fixtures/chart-spx-box/pairs.json").read_text())["jh-chart-engine.js"]
READY = "() => !!((window.lastBars||[]).length > 100 && window.jhToggleIndicator && window.JHSpx && document.getElementById('btn-spx'))"
PANE = """(i) => { const p = document.querySelector(".osc[data-oid='" + i + "']"); if (!p) return null; const v = p.querySelector('.osc-v'), b = p.getBoundingClientRect();
  return {read: v ? v.textContent : '', tip: v ? v.title.length : 0, canvas: p.querySelectorAll('canvas').length, h: Math.round(b.height), info: !!p.querySelector('.jhsp-i'), yoy: p.querySelectorAll('.jhiy-b').length}; }"""
MENU = """() => { const m = document.getElementById('jhsp-menu'); if (!m) return null; const b = m.getBoundingClientRect();
  return {on: m.classList.contains('on'), labs: [...m.querySelectorAll('.lab .gn')].map(x => x.textContent), sub: [...m.querySelectorAll('.lab .gi')].map(x => x.textContent), rows: [...m.querySelectorAll('button.go')].map(x => [x.dataset.id, x.querySelector('.nm').textContent, x.querySelector('.v').textContent, x.querySelector('.y').textContent, !!x.querySelector('.hot')]),
  l: b.left, r: b.right, t: b.top, b: b.bottom, vw: innerWidth, vh: innerHeight, over: m.querySelector('.body').scrollWidth - m.querySelector('.body').clientWidth}; }"""
BAR = """() => { const t = document.getElementById('tfbar'), i = document.getElementById('btn-ind'), s = document.getElementById('btn-spx'); if (!t || !i || !s) return null; 
  return {h: t.offsetHeight, ind: i.offsetTop, spx: s.offsetTop, without: (() => { s.style.display = 'none'; const x = t.offsetHeight; s.style.display = ''; return x; })(), prev: s.previousElementSibling && s.previousElementSibling.id, tops: [...new Set([...t.children].filter(x => x.offsetParent).map(x => x.offsetTop))], right: s.getBoundingClientRect().right, next: s.nextElementSibling && s.nextElementSibling.id}; }"""

with report("ops_19301_spx_box") as r:
    fails, shots, notes = [], {}, []

    def check(ok, what):
        r.log(("PASS " if ok else "FAIL ") + str(what)[:600])
        if not ok:
            fails.append(str(what)[:200])
        return ok
    live_eng = p8040.get("/jh-chart-engine.js?n=%d" % time.time())
    PRE = ROOT / "aws/ops/STAGED/ops_19301_preview.json"                                                    # there only while a change waits to go live
    pre = json.loads(PRE.read_text()) if PRE.exists() else None
    preview = pre is not None
    r.kv(mode="preview" if preview else "live")
    eng = live_eng
    if preview:
        for new, old in pre["undo"]:
            assert eng.count(new) == 1, "the live engine moved on"
            eng = eng.replace(new, old)
        for new, old in pre["redo"]:
            assert eng.count(old) == 1, "the live engine moved on"
            eng = eng.replace(old, new)
    else:
        check("jh-chart-spx.js" in p8040.get("/jh-chart-ai-desk.js?n=%d" % time.time()), "the live chart loads the box")
        here = re.sub(r"\?v=[\w.]+", "?v=", (ROOT / "jh-chart-engine.js").read_text())                      # the site's build stamps ?v= with a content hash
        eng_raw, eng = eng, re.sub(r"\?v=[\w.]+", "?v=", eng)
        at = next((i for i, (x, y) in enumerate(zip(eng, here)) if x != y), None) if eng != here else -1
        check(eng == here, "the live engine is the one in the repository (first difference at %s of %d / %d: live %r)" % (at, len(eng), len(here), eng[at:at + 60] if at and at > 0 else ""))
        eng = eng_raw
    box_js = pre["spx"] if preview else ""
    IDS = re.findall(r'\{id:"(sp\w+)"[^}]*k:"spxb"', eng)

    def own(route):                                                                                      # preview only: our two edited files
        u = route.request.url
        if "jh-chart-engine.js" in u:
            return route.fulfill(status=200, content_type="application/javascript", body=eng)
        if "jh-chart-spx.js" in u:
            return route.fulfill(status=200, content_type="application/javascript", body=box_js)
        return route.fallback()

    def wait(page, sym):
        for _ in range(3):
            page.goto("https://justhodl.ai/chart.html?s=%s&nocache=%d" % (sym, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for _ in range(45):
                if safe_eval(page, READY) is True:
                    page.wait_for_timeout(2500)
                    return True
                page.wait_for_timeout(1000)
        return False

    def pane(page, i, secs=40):
        p = None
        for _ in range(secs * 2):
            p = safe_eval(page, PANE, i)
            if isinstance(p, dict) and p.get("read") and "loading" not in p["read"]:
                break
            page.wait_for_timeout(500)
        return p or {}
    sync_playwright = p8040.ensure_playwright(r.log)
    with sync_playwright() as pw:
        br = p8040.launch(pw, r.log)
        for name, w, h in (("desktop", 1440, 900), ("phone-390", 390, 844), ("phone-360", 360, 780)):
            phone = w < 640
            kw = {"viewport": {"width": w, "height": h}}
            if phone:
                kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
            ctx = br.new_context(**kw)
            ctx.add_cookies([DOOR.cookie()])
            ctx.route("**/*", DOOR.as_the_app())
            if preview:
                ctx.route(re.compile(r"/jh-chart-(engine|spx)\.js"), own)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:200]))
            press = (lambda q: page.tap(q, timeout=8000)) if phone else (lambda q: page.click(q, timeout=8000))

            def shot(n, q=70):
                shots[name + "-" + n] = page.screenshot(type="jpeg", quality=q)

            def bar():
                if not phone:
                    page.mouse.move(720, 60)
                    page.wait_for_timeout(300)
                    page.mouse.move(720, 2)
                    page.wait_for_timeout(900)
            try:
                if not check(wait(page, "%5EGSPC"), name + ": the chart and the drop box load"):
                    shot("failed")
                    continue
                safe_eval(page, "() => { (window.OSC||[]).forEach(o => { if (o.on) window.jhToggleIndicator(o.id, false); }); return 1; }")
                bar()
                b = safe_eval(page, BAR) or {}
                notes.append([name, "bar", b])
                check(b and b.get("prev") == "btn-khalid" and b.get("h") == b.get("without") and (phone or b.get("ind") == b.get("spx")), "%s: the button stands after Khalid and adds no line to the top bar %s" % (name, b))
                press("#btn-spx")
                m = {}
                for _ in range(80):
                    m = safe_eval(page, MENU) or {}
                    if m.get("rows") and not any(x[2] == "…" for x in m["rows"]):
                        break
                    page.wait_for_timeout(500)
                notes.append([name, "menu", m])
                rows = {x[0]: x for x in m.get("rows") or []}
                check(m.get("on") and len(m.get("labs") or []) == 8 and len(rows) == len(IDS) + 11, "%s: the box opens with %d indicators in %d groups" % (name, len(rows), len(m.get("labs") or [])))
                miss = [i for i in IDS if not rows.get(i) or rows[i][2] in ("…", "not read", "–", "")]
                check(not miss, "%s: today's reading beside every one of the box's own %d %s" % (name, len(IDS), miss))
                full = safe_eval(page, "() => { const o = window.JHSpx.data('spdd'); return o ? new Date(o.first * 1000).toISOString().slice(0, 10) : ''; }")
                check(str(full).startswith("1927"), "%s: the S&P 500's fall from its high is measured since 1927 (%s)" % (name, full))
                check(m.get("l", -1) >= 0 and m.get("r", 9999) <= m.get("vw", 0) + 1 and m.get("b", 9999) <= m.get("vh", 0) + 1 and m.get("over", 9) <= 1, "%s: the box fits the screen" % name)
                shot("menu-top")
                for g in ("Company profits", "Valuation ratios"):
                    press("#jhsp-menu [data-group='%s']" % g)
                    page.wait_for_timeout(250)
                shot("menu-stocks")
                safe_eval(page, "() => { const m = document.querySelector('#jhsp-menu .body'); m.scrollTop = 0; return 1; }")
                press("#jhsp-menu [data-group='Company profits']")
                press("#jhsp-menu [data-group='How many stocks']")
                press("#jhsp-menu [data-group='Valuation ratios']")
                page.wait_for_timeout(300)
                shot("menu-ratios")
                check(safe_eval(page, "() => document.querySelectorAll('#jhsp-menu .grp:not(.shut)').length") == 1, name + ": groups open and close")
                first = ["spccc", "spni", "spath"] if phone else ["spccc", "spni", "spcape", "spps", "spab"]
                word = {"spccc": "ccc", "spni": "total profits", "spcape": "shiller", "spps": "price to sales", "spab": "200-day", "spath": "all-time high"}
                for i in first:
                    page.fill("#jhsp-menu input", word[i])
                    page.wait_for_timeout(250)
                    press("#jhsp-menu [data-id='%s']" % i)
                    page.wait_for_timeout(400)
                shot("menu-search")
                page.fill("#jhsp-menu input", "ccc")
                check(all(safe_eval(page, "(i) => window.jhIndicatorOn(i)", i) is True for i in first), name + ": a press switches a window on")
                press("#jhsp-menu [data-nfo='spccc']")
                page.wait_for_timeout(500)
                c = safe_eval(page, "() => { const c = document.getElementById('jhsp-card'); if (!c) return null; const b = c.getBoundingClientRect(); return {t: c.textContent, l: b.left, r: b.right, b: b.bottom}; }") or {}
                notes.append([name, "card", c])
                check("BAMLH0A3HYCSYTW" in (c.get("t") or "") and "Dec 31, 1996" in c["t"] and c.get("l", -1) >= 0 and c.get("r", 9999) <= w + 1, name + ": the i opens what it is, its source and its record")
                shot("card")
                press("#jhsp-card .x")
                page.keyboard.press("Escape")
                page.wait_for_timeout(500)
                check((safe_eval(page, MENU) or {}).get("on") is False, name + ": the box closes")
                for i in first:
                    p = pane(page, i)
                    notes.append([name, i, p])
                    check(p.get("canvas", 0) >= 1 and p.get("h", 0) >= 30 and p.get("info") and not re.search(r"could not|NaN|undefined|not be read|loading", p.get("read") or "loading"), "%s: %s draws" % (name, i))
                safe_eval(page, "() => { const p = document.querySelector('.osc'); if (p) p.scrollIntoView({block: 'start'}); return 1; }")
                page.wait_for_timeout(1500)
                shot("windows")
                # the year change button the windows get by themselves
                q = ".osc[data-oid='spccc'] .jhiy-b"
                p = safe_eval(page, "(q) => [...document.querySelectorAll(q)].map(x => x.textContent)", q)
                notes.append([name, "year buttons", p])
                if check(bool(p), name + ": the CCC window has its change on a year buttons %s" % p):
                    safe_eval(page, "(q) => { const b = [...document.querySelectorAll(q)].filter(x => /YoY/.test(x.textContent))[0]; if (b) b.click(); return 1; }", q)
                    page.wait_for_timeout(1500)
                    shot("windows-year")
                    safe_eval(page, "(q) => { const b = [...document.querySelectorAll(q)].filter(x => x.classList.contains('on'))[0]; if (b) b.click(); return 1; }", q)
                rest = [i for i in IDS if i not in first] if name != "phone-360" else []
                for k in range(0, len(rest), 5):
                    safe_eval(page, "() => { (window.OSC||[]).forEach(o => { if (o.on) window.jhToggleIndicator(o.id, false); }); return 1; }")
                    grp = rest[k:k + 5]
                    for i in grp:
                        safe_eval(page, "(i) => window.jhToggleIndicator(i, true)", i)
                    for i in grp:
                        p = pane(page, i)
                        notes.append([name, i, p])
                        check(p.get("canvas", 0) >= 1 and p.get("h", 0) >= 30 and p.get("tip", 0) > 100 and not re.search(r"could not|NaN|undefined|not be read|loading", p.get("read") or "loading"), "%s: %s draws" % (name, i))
                    safe_eval(page, "() => { const p = document.querySelector('.osc'); if (p) p.scrollIntoView({block: 'start'}); return 1; }")
                    page.wait_for_timeout(900)
                    shot("windows-%d" % (k // 5 + 2), 62)
                if name == "desktop":
                    notes.append(["desktop", "fedq", safe_eval(page, "() => { const o = {}; ['spbuf', 'spq'].forEach(i => { const d = window.JHSpx.data(i); if (d) o[i] = {t: d.t, v: d.v}; }); return o; }")])
                    for i in ("spni", "spath", "spcape"):
                        safe_eval(page, "(i) => { window.JHSpx.card(i); return 1; }", i)
                        page.wait_for_timeout(300)
                        shot("card-" + i)
                    press("#jhsp-card .x")
                    safe_eval(page, "() => { (window.OSC||[]).forEach(o => { if (o.on) window.jhToggleIndicator(o.id, false); }); ['spccc','spfail'].forEach(i => window.jhToggleIndicator(i, true)); return 1; }")
                    page.wait_for_timeout(1500)
                    check(wait(page, "NVDA"), "desktop: a stock's chart")
                    for i in ("spccc", "spfail"):
                        p = pane(page, i)
                        notes.append([name, "NVDA " + i, p])
                        check(p.get("canvas", 0) >= 1 and "loading" not in (p.get("read") or "loading"), "desktop: %s is still on after opening the page again, on a stock" % i)
                    shot("nvda")
                    bar()
                    press("#btn-ind")
                    page.wait_for_timeout(700)
                    shot("indicators-list")
                    press("#menu [data-spx-box]")
                    page.wait_for_timeout(700)
                    check((safe_eval(page, MENU) or {}).get("on") is True, "desktop: the S&P 500 line in the Indicators list opens the box")
                    press("#jhsp-menu .off")
                    page.wait_for_timeout(700)
                    check(safe_eval(page, "() => (window.OSC||[]).filter(o => o.on && o.k === 'spxb').length") == 0, "desktop: Turn these off clears them")
                    shot("cleared")
            except Exception as e:  # noqa: BLE001
                shot("failed")
                check(False, "%s: a real press failed (%s)" % (name, str(e)[:300]))
            finally:
                check(not errs, "%s: no script errors %s" % (name, errs[:3]))
                ctx.close()
        br.close()
    sealed = seal(json.dumps({"notes": notes, "shots": {k: base64.b64encode(v).decode() for k, v in shots.items()}}), CERT)
    r.lines.append("<!-- SEALED")
    r.lines.append(sealed if isinstance(sealed, str) else sealed.decode())
    r.lines.append("SEALED-END -->")
    r.kv(problems=len(fails), pictures=len(shots), windows=len(IDS))
    if fails:
        r.fail("; ".join(fails[:8]))
        sys.exit(1)
    r.ok("the S&P 500 drop box works: list, windows, cards, a stock's chart, phones")
