"""ops 19307 - proof that nothing lies on an indicator's line (jh-chart-indyoy.js 1.7.0; Khalid 2027-01-01 06:08 UTC "All the arrow you put
in the indicators are inconvenient bcs they hide the indicator"): marks, records and line names stand in the strip above each plot. CCC and
other windows of the S&P 500 box, the Khalid menu and the ones with arrows of their own, at desktop 1440 and phones 390 and 360. Mode early
serves the repository's files inside this browser while the site is older; live replaces nothing. His tags and choices are never read."""
from pathlib import Path
import base64
import importlib.util
import json
import re
import subprocess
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
URL = "https://justhodl.ai/chart.html?s=%5EGSPC"
READY = "() => !!((window.lastBars||[]).length > 100 && window.jhToggleIndicator && window.JHKhalidTags && window.JHSpx && window.JHIndYoY && window.JHIndYoY.patched() && document.getElementById('btn-spx'))"
LAB = "claude/spx-lane-lab"
FILES = ["jh-chart-ai-desk.js", "jh-fred-ui.js", "jh-chart-indyoy.js", "jh-chart-indturn.js", "jh-chart-spx.js"]
CLEAR = """(i) => { const o = document.querySelector(".osc[data-oid='" + i + "']"), L = window.JHIndYoY.lane(i); if (!o || !L) return {marks: 0};
  const h = o.querySelector('.osc-host'), b = h.getBoundingClientRect(), c = o.querySelector('.jhlane canvas').getBoundingClientRect(), ch = h.__jhChart;
  let amber = 0; const kids = [...h.querySelectorAll('*')].filter(e => e.children.length === 0 && e.textContent.trim() && !e.closest('svg,style,script')).length;
  if (window.JHIndYoY.modes()[i]) { const t = ch.timeScale(), w = t.width(), B = window.lastBars, end = t.timeToCoordinate(B[B.length - 1].time);
    h.querySelectorAll('canvas').forEach(k => { const q = k.getBoundingClientRect(), r = k.width / q.width, x1 = Math.min(w, end === null ? w : end - 6); if (q.left - b.left > 5 || q.height < 40) return;
      const d = k.getContext('2d').getImageData(0, 0, Math.max(1, Math.floor(x1 * r)), k.height).data; for (let j = 0; j < d.length; j += 4) if (d[j] > 245 && Math.abs(d[j + 1] - 179) < 6 && d[j + 2] < 12 && d[j + 3] > 200) amber++; }); }
  return {marks: L.marks.length, first: L.marks.slice(-3), above: c.bottom <= b.top + 0.5, words: kids, logo: [...document.querySelectorAll('#tv-attr-logo')].filter(e => getComputedStyle(e).display !== 'none').map(e => !!e.closest('.osc')).join(), amber, strip: L.words}; }"""
SEE = """(i) => { const o = document.querySelector(".osc[data-oid='" + i + "']"), q = (s) => { const x = o && o.querySelector(s); return x && getComputedStyle(x).display !== 'none' ? x : null; }; if (!o) return null;
  const c = q('.jhit-c'), t = q('.jhiy-t'), v = q('.osc-v'), y = q('.jhiy-v'), h = o.querySelector('.osc-head').getBoundingClientRect(), x = o.querySelector('[data-act=x]'), xr = x && x.getBoundingClientRect();
  return {chip: c ? c.textContent : '', tip: c ? c.title : '', color: c ? getComputedStyle(c).color : '', turns: t ? t.classList.contains('on') : null, v: v ? v.textContent.slice(0, 120) : '', yoy: y ? y.textContent : '', close: xr ? xr.right <= innerWidth + 1 && xr.width > 0 : false, tall: Math.round(h.height), seen: window.JHIndTurn ? window.JHIndTurn.seen(i) : null}; }"""


def plain(t):
    t = re.sub(r"rgba?\([^)]*\)", "rgb", t)                                                                  # the site's build restyles colors
    return re.sub(r"#[0-9a-fA-F]{6}\b", "#", re.sub(r"\?v=[\w.]+", "", t))


with report("ops_19307_ind_lane") as r:
    fails, shots, notes = [], {}, []

    def check(ok, what):
        r.log(("PASS " if ok else "FAIL ") + str(what)[:700])
        if not ok:
            fails.append(str(what)[:200])
        return ok

    def live(f):
        try:
            return plain(p8040.get("/%s?n=%d" % (f, time.time())))
        except Exception:  # noqa: BLE001
            return ""
    lab = subprocess.run(["git", "rev-parse", "-q", "--verify", "origin/" + LAB], cwd=ROOT, capture_output=True).returncode == 0                # a trial copy, while there is one
    ours = {f: subprocess.run(["git", "show", "origin/%s:%s" % (LAB, f)], cwd=ROOT, capture_output=True, check=True).stdout.decode() if lab else (ROOT / f).read_text() for f in FILES}
    late = [f for f in FILES if live(f) != plain(ours[f])]
    r.kv(mode="early" if late else "live", not_live_yet=", ".join(late))

    for f in late:
        x, y = live(f), plain(ours[f])
        at = next((i for i, (p, q) in enumerate(zip(x, y)) if p != q), min(len(x), len(y)))
        r.log("%s differs at %d (%d live, %d here): live %r, here %r" % (f, at, len(x), len(y), x[at - 20:at + 60], y[at - 20:at + 60]))

    def own(route):
        f = route.request.url.split("?")[0].rsplit("/", 1)[-1]
        return route.fulfill(status=200, content_type="application/javascript", body=ours[f]) if f in late else route.fallback()
    sync_playwright = p8040.ensure_playwright(r.log)
    with sync_playwright() as pw:
        br = p8040.launch(pw, r.log)
        phone = {"is_mobile": True, "has_touch": True, "device_scale_factor": 2}
        for name, kw in (("desktop", {"viewport": {"width": 1440, "height": 900}}), ("phone-390", dict(phone, viewport={"width": 390, "height": 844})), ("phone-360", dict(phone, viewport={"width": 360, "height": 780}))):
            ctx = br.new_context(**kw)
            ctx.add_cookies([DOOR.cookie()])
            ctx.route("**/*", DOOR.as_the_app())
            ctx.route("**/*.js*", own)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:160]))
            touch = name != "desktop"
            press = (lambda q: page.tap(q, timeout=8000)) if touch else (lambda q: page.click(q, timeout=8000))

            def shot(k, clip=None):
                shots[name + "-" + k] = page.screenshot(type="jpeg", quality=80, **({"clip": clip} if clip else {}))

            def js(code, arg=None):
                return safe_eval(page, code) if arg is None else page.evaluate(code, arg)

            def window_(i, k):                                                                       # one window alone, in the middle of the screen
                b = js("(i) => { const o = document.querySelector(\".osc[data-oid='\" + i + \"']\"); o.scrollIntoView({block: 'center'}); return 1; }", i)
                page.wait_for_timeout(900)
                b = js("(i) => { const b = document.querySelector(\".osc[data-oid='\" + i + \"']\").getBoundingClientRect(); return {x: Math.max(0, b.left), y: Math.max(0, b.top), width: Math.min(innerWidth, b.width), height: Math.min(innerHeight - Math.max(0, b.top), b.height)}; }", i)
                shot(k, b)

            def see(i):
                x = js(SEE, i)
                notes.append([name, i, x])
                return x or {}

            def show(i, mode, turns=True):
                js("([i, m, t]) => { const s = JSON.parse(localStorage.getItem('jh-ind-yoy') || '{}'); if (m) s[i] = m; else delete s[i]; localStorage.setItem('jh-ind-yoy', JSON.stringify(s)); window.JHIndTurn.want(i, t); window.jhToggleIndicator(i, true); return 1; }", [i, mode, turns])
                x = {}
                for _ in range(25):
                    page.wait_for_timeout(700)
                    x = js(SEE, i) or {}
                    if re.search(r"\d", x.get("v", "")) and "loading" not in x["v"] and (not turns or x.get("chip") or x.get("seen")):
                        break
                page.wait_for_timeout(600)
                return see(i)

            def clear(i):                                                                            # marks in the strip, and none of their colors on the plot before the last reading
                z = js(CLEAR, i) or {}
                notes.append([name, i, "clear", z])
                check(z.get("marks", 0) >= 1 and z.get("above") is True and z.get("words") == 0 and z.get("amber", 1) == 0 and z.get("logo") == "false", "%s: %s has %s marks above its plot and nothing on its line (%s)" % (name, i, z.get("marks"), {k: z.get(k) for k in ("above", "words", "amber", "logo")}))
                return z

            def zoom(tf):
                js("(tf) => { const b = document.querySelector(\"#tfbar [data-tf='\" + tf + \"']\") || [...document.querySelectorAll('#tfbar button')].find(x => x.textContent.trim() === tf); if (b) b.click(); return !!b; }", tf)
                page.wait_for_timeout(4000)
            try:
                page.goto(URL, wait_until="domcontentloaded", timeout=90000)
                ok = False
                for _ in range(60):
                    if safe_eval(page, READY) is True:
                        ok = True
                        break
                    page.wait_for_timeout(1000)
                if not check(ok, name + ": the chart loads"):
                    shot("failed")
                    continue
                page.wait_for_timeout(3000)
                check(js("() => window.JHIndYoY.version + ' ' + (window.JHIndTurn || {}).version + ' ' + window.JHSpx.version") == "1.7.0 1.2.0 2.1.2", name + ": the new versions run")
                zoom("W")                                                                            # the weekly chart of his photo
                x = show("spccc", "pct", False)
                check(x.get("turns") is False and not x.get("chip"), name + ": with Turns off the window is as it was: %s" % x.get("yoy"))
                window_("spccc", "ccc-before")
                x = show("spccc", "pct")
                s = x.get("seen") or {}
                check(x.get("turns") is True and bool(x.get("chip")) and s.get("marks", 0) >= 10, "%s: CCC on %%YoY: %s, %s marks, in three months %s" % (name, x.get("chip"), s.get("marks"), s.get("in3")))
                own_ = js("() => { const q = document.querySelector(\".osc[data-oid='spccc'] .jhlane-i\"), b = q && q.getBoundingClientRect(), h = document.querySelector(\".osc[data-oid='spccc'] .osc-host\").getBoundingClientRect(); return q ? {t: q.innerText.replace(/\\n/g, ' | '), r: b.right, w: innerWidth, above: b.bottom <= h.top + 0.5} : null; }") or {}
                check(bool(re.search(r"color .+ \d+ of \d+ false", own_.get("t", ""))) and own_.get("above") is True and own_.get("r", 9999) <= own_.get("w", 0), name + ": its own record stands above the plot: %s" % own_)
                clear("spccc")
                if not touch:
                    lg = js("() => { const d = window.JHSpx.data('spccc'), T = window.JHIndTurn, now = Date.now() / 1000, a = performance.now(); let r; for (let i = 0; i < 10; i++) r = T.calc(d.t, d.v, 'pct', now); const ms = (performance.now() - a) / 10; const day = w => new Date(T.friday(r.from + w) * 1000).toISOString().slice(0, 10), late = s => s.filter(f => day(f.w) >= '2024-10-01').map(f => day(f.e) + (f.d > 0 ? ' bottom ' : ' top ') + (f.w - f.e)); return {ms, color: late(r.flips), arrow: late(r.turns)}; }") or {}
                    check(lg.get("ms", 99) < 25, "desktop: one window's turns take %.1f ms to work out" % lg.get("ms", -1))
                    check(any(z.startswith("2025-04") and " top " in z for z in lg.get("color", [])) and any(z.startswith("2025-04") and " top " in z for z in lg.get("arrow", [])), "desktop: the April 2025 top of CCC has its color and its arrow; weeks after each turn: color %s, arrow %s" % (lg.get("color"), lg.get("arrow")))
                check("Its own record since" in x.get("tip", "") and "did not call the S&P 500" in x.get("tip", ""), name + ": the hover holds its own record")
                check(x.get("close") is True, name + ": the window's own buttons stay on the screen (head %s px)" % x.get("tall"))
                window_("spccc", "ccc-after")
                shot("ccc-screen")
                for i, mode in ([("spoil", "pct"), ("spab", "pct"), ("spfci", "chg"), ("spni", "pct"), ("spccc", ""), ("rsi", "chg"), ("kh-blood", ""), ("kh-blood", "chg")] if not touch else [("spfci", "pct"), ("spab", "pct"), ("kh-blood", "")]):
                    x = show(i, mode, True)
                    s = x.get("seen") or {}
                    check(bool(x.get("chip")) and s.get("marks", 0) >= 3, "%s: %s %s: %s, %s marks" % (name, i, mode or "plain", x.get("chip"), s.get("marks")))
                    clear(i)
                    window_(i, "w-" + i + ("-plain" if not mode else ""))
                    js("(i) => { window.jhToggleIndicator(i, false); return 1; }", i)
                for i in (["rsline", "xspk", "xlag"] if not touch else ["rsline"]):                       # windows with arrows of their own
                    js("(i) => { window.jhToggleIndicator(i, true); return 1; }", i)
                    page.wait_for_timeout(3500)
                    z = js(CLEAR, i) or {}
                    notes.append([name, i, z])
                    if z.get("marks"):
                        check(z.get("above") is True and z.get("words") == 0, "%s: %s keeps its %s marks above the plot: %s" % (name, i, z.get("marks"), z.get("first")))
                    else:
                        r.log("%s: %s shows no mark on this stretch" % (name, i))
                    window_(i, "o-" + i)
                    js("(i) => { window.jhToggleIndicator(i, false); return 1; }", i)
                show("spccc", "pct")
                b = js("() => { const c = document.querySelector(\".osc[data-oid='spccc'] .jhlane canvas\"); c.scrollIntoView({block: 'center'}); return 1; }")
                page.wait_for_timeout(600)
                b = js("() => { const c = document.querySelector(\".osc[data-oid='spccc'] .jhlane canvas\").getBoundingClientRect(), m = window.JHIndYoY.lane('spccc').marks.slice(-2)[0]; return {x: c.left + m.x, y: c.top + 6, say: m.say}; }")
                (page.touchscreen.tap if touch else page.mouse.move)(b["x"], b["y"])
                page.wait_for_timeout(300)
                t_ = js("() => { const t = document.querySelector(\".osc[data-oid='spccc'] .jhlane-t\"); return t && getComputedStyle(t).display !== 'none' ? t.textContent : ''; }")
                check(t_ == b["say"] and "20" in t_, "%s: %s on a mark says what it is: %s" % (name, "a tap" if touch else "the pointer", t_))
                window_("spccc", "ccc-tip")
                if not touch:
                    zoom("D")
                    x = show("spccc", "pct")
                    s = x.get("seen") or {}
                    check(s.get("marks", 0) >= 10, "desktop: the daily chart marks the same turns (%s): %s" % (s.get("marks"), x.get("chip")))
                    window_("spccc", "ccc-daily")
                    press(".osc[data-oid='spccc'] .jhiy-t")
                    page.wait_for_timeout(1500)
                    check(see("spccc").get("turns") is False, "desktop: a press on Turns switches it off")
                    press(".osc[data-oid='spccc'] .jhiy-t")
                    page.wait_for_timeout(1500)
                    check(see("spccc").get("turns") is True, "desktop: and on again")
                js("() => { ['spccc'].forEach(i => window.jhToggleIndicator(i, false)); try { localStorage.removeItem('jh-spx-open'); } catch (e) {} window.scrollTo(0, 0); return 1; }")
                page.wait_for_timeout(800)
                if not touch:
                    page.mouse.move(720, 60)
                    page.wait_for_timeout(300)
                    page.mouse.move(720, 2)
                    page.wait_for_timeout(900)
                press("#btn-spx")
                m = {}
                for _ in range(25):
                    page.wait_for_timeout(1000)
                    m = js("() => { const m = document.getElementById('jhsp-menu'), b = m.getBoundingClientRect(), y = m.querySelector('.body'); return {n: m.querySelectorAll('.trow').length, rows: m.querySelectorAll('.row').length, lab: (m.querySelector('.turns .lab') || {}).textContent || '', t: (m.querySelector('.turns') || {}).innerText || '', over: y.scrollWidth - y.clientWidth, l: b.left, r: b.right, vw: innerWidth}; }") or {}
                    if m.get("n") and m.get("rows") == 121:
                        break
                notes.append([name, "menu", m])
                check(m.get("n", 0) >= 3 and m.get("rows") == 121, "%s: the list opens with the ones turning now: %s, %s rows under it" % (name, m.get("lab"), m.get("rows")))
                check(m.get("l", -1) >= 0 and m.get("r", 9999) <= m.get("vw", 0) + 1 and m.get("over", 9) <= 1, name + ": the box fits the screen")
                page.wait_for_timeout(600)
                shot("menu")
                i = js("() => document.querySelector('#jhsp-menu [data-turn]').dataset.turn")
                press("#jhsp-menu [data-turn='%s']" % i)
                page.wait_for_timeout(3500)
                x = see(i)
                check(bool(x.get("chip")) and bool(x.get("yoy")), "%s: a press opens %s on its change from a year ago, turns marked: %s %s" % (name, i, x.get("yoy"), x.get("chip")))
                row = js("(i) => window.JHSpx && document.querySelector(\"#jhsp-menu [data-turn='\" + i + \"'] .v\").textContent", i)
                check((row or "")[:1] == x.get("chip", "")[:1], "%s: the list and the window say the same: %s / %s" % (name, row, x.get("chip")))
                js("() => { window.JHSpx.card('spccc'); return 1; }")
                page.wait_for_timeout(2500)
                c = js("() => { const c = document.getElementById('jhsp-card'), b = c.getBoundingClientRect(); return {t: c.innerText, l: b.left, r: b.right, vw: innerWidth}; }") or {}
                check("How its change from a year ago turns" in c.get("t", "") and c.get("l", -1) >= 0 and c.get("r", 9999) <= c.get("vw", 0) + 1, name + ": the i tells how it turns and fits")
                shot("card")
            except Exception as e:  # noqa: BLE001
                shot("failed")
                check(False, "%s: a real press failed (%s)" % (name, str(e)[:400]))
            check(not errs, "%s: no script errors %s" % (name, errs[:3]))
            ctx.close()
        br.close()
    sealed = seal(json.dumps({"notes": notes, "shots": {k: base64.b64encode(v).decode() for k, v in shots.items()}}), CERT)
    r.lines.append("<!-- SEALED")
    r.lines.append(sealed if isinstance(sealed, str) else sealed.decode())
    r.lines.append("SEALED-END -->")
    r.kv(problems=len(fails), pictures=len(shots))
    if fails:
        r.fail("; ".join(fails[:8]))
        sys.exit(1)
    r.ok("the turns draw on desktop and phones")
