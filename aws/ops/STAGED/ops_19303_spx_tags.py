"""ops 19303 - proof of the color tags in the S&P 500 drop box (jh-chart-spx.js 1.2.0 with jh-chart-khalid-tags.js 1.1.0; Khalid 2026-12-31 00:33
UTC "Now add color tag to sp500 with ref tagged indicators moved to top"): desktop 1440, then phones 390 and 360 that must show the tags the
desktop set. While the site still serves the older files, the repository's own are put in their place inside this browser (mode "early"); once
they are live nothing is replaced (mode "live"). All of it in the proofs' own slot at the door, which empties itself after an hour; his tags are
never read or changed. Pictures are sealed for the session that asked."""
from pathlib import Path
import base64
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
URL = "https://justhodl.ai/chart.html?s=%5EGSPC"
READY = "() => !!((window.lastBars||[]).length > 100 && window.jhToggleIndicator && window.JHKhalidTags && window.JHSpx && document.getElementById('btn-spx'))"
LOOK = """() => { const m = document.getElementById('jhsp-menu'), y = m && m.querySelector('.body'); if (!y) return null; const t = m.querySelector('.jhkt-top'), b = m.getBoundingClientRect(); return {
  top: t ? [...t.querySelectorAll('.row')].map(x => x.dataset.row + ' ' + getComputedStyle(x.querySelector('.jhkt-m')).backgroundColor) : [], first: y.firstElementChild.className, rows: m.querySelectorAll('.row').length, ids: new Set([...m.querySelectorAll('.row')].map(x => x.dataset.row)).size,
  tags: m.querySelectorAll('[data-ktag]').length, groups: [...m.querySelectorAll('[data-group]')].map(x => x.textContent), over: y.scrollWidth - y.clientWidth, l: b.left, r: b.right, vw: innerWidth, on: m.classList.contains('on'), thin: Math.min(...[...m.querySelectorAll('.row .nm')].filter(x => x.offsetParent).map(x => x.offsetWidth)), tall: Math.max(...[...m.querySelectorAll('.row')].map(x => x.offsetHeight))}; }"""
YELLOW, GREEN, ORANGE, RED = "rgb(255, 242, 0)", "rgb(43, 255, 43)", "rgb(255, 149, 0)", "rgb(255, 45, 45)"
WANT = ["spfail " + RED, "spccc " + RED, "spcape " + YELLOW, "spni " + GREEN, "spab " + ORANGE]
FILES = ["jh-chart-ai-desk.js", "jh-chart-khalid.js", "jh-chart-khalid-tags.js", "jh-chart-spx.js"]


def plain(t):
    return re.sub(r"#[0-9a-fA-F]{6}\b", "#", re.sub(r"\?v=[\w.]+", "", t))                                                                   # the site's build stamps ?v= itself and restyles some colors


with report("ops_19303_spx_tags") as r:
    fails, shots, notes = [], {}, []

    def check(ok, what):
        r.log(("PASS " if ok else "FAIL ") + str(what)[:600])
        if not ok:
            fails.append(str(what)[:200])
        return ok
    ours = {f: (ROOT / f).read_text() for f in FILES}
    late = [f for f in FILES if plain(p8040.get("/%s?n=%d" % (f, time.time()))) != plain(ours[f])]
    r.kv(mode="early" if late else "live", not_live_yet=", ".join(late))
    for f in late:
        live, here = plain(p8040.get("/%s?n=%d" % (f, time.time()))), plain(ours[f])
        at = next((i for i, (x, y) in enumerate(zip(live, here)) if x != y), min(len(live), len(here)))
        r.log("%s differs at %d (%d live, %d here): live %r, here %r" % (f, at, len(live), len(here), live[at:at + 60], here[at:at + 60]))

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

            def shot(k):
                shots[name + "-" + k] = page.screenshot(type="jpeg", quality=70)

            def wait():
                page.goto(URL, wait_until="domcontentloaded", timeout=90000)
                for _ in range(60):
                    if safe_eval(page, READY) is True:
                        page.wait_for_timeout(2500)
                        return True
                    page.wait_for_timeout(1000)
                return False

            def menu():
                if safe_eval(page, "() => { const m = document.getElementById('jhsp-menu'); return !!(m && m.classList.contains('on')); }") is True:
                    return
                if not touch:
                    page.mouse.move(720, 60)
                    page.wait_for_timeout(300)
                    page.mouse.move(720, 2)
                    page.wait_for_timeout(900)
                press("#btn-spx")
                page.wait_for_timeout(700)

            def group(i):                                                                                    # opens the group a row sits in
                if not safe_eval(page, "() => { const x = document.querySelector(\"#jhsp-menu [data-row='%s']\"); return !!(x && x.offsetParent); }" % i):
                    safe_eval(page, "() => { document.querySelector(\"#jhsp-menu [data-row='%s']\").parentNode.previousElementSibling.click(); return 1; }" % i)
                    page.wait_for_timeout(200)

            def tag(i, col):
                group(i)
                press("#jhsp-menu [data-ktag='%s']" % i)
                page.wait_for_timeout(200)
                press("#jhsp-menu [data-kid='%s'][data-kcol='%s']" % (i, col))
                page.wait_for_timeout(300)

            def look(k):
                m = safe_eval(page, LOOK) or {}
                notes.append([name, k, m])
                return m
            try:
                if not check(wait(), name + ": the chart, the box and the tags load"):
                    shot("failed")
                    continue
                check(safe_eval(page, "() => window.JHSpx.version + ' ' + window.JHKhalidTags.version") == "1.2.1 1.2.0", name + ": the new versions run")
                if not touch:
                    safe_eval(page, "() => { window.JHKhalidTags.list().forEach(x => window.JHKhalidTags.set(x.id, '')); return 1; }")
                    menu()
                    page.wait_for_timeout(6000)
                    m = look("before")
                    check(m.get("rows") == 70 and m.get("ids") == 70 and m.get("tags") == 70 and not m.get("top") and len(m.get("groups") or []) == 8, "desktop: 70 rows in 8 groups, each with its tag button")
                    for i, col in (("spab", "orange"), ("spcape", "yellow"), ("spccc", "red"), ("spni", "green")):
                        tag(i, col)
                    group("spfail")
                    press("#jhsp-menu [data-ktag='spfail']")
                    page.wait_for_timeout(300)
                    shot("pick")
                    press("#jhsp-menu [data-kid='spfail'][data-kcol='red']")
                    page.wait_for_timeout(400)
                    m = look("tagged")
                    check(m.get("top") == WANT and "jhkt-top" in m.get("first", "") and m.get("rows") == 70 and m.get("ids") == 70 and m.get("on"), "desktop: red on top, then yellow, green, orange; none lost, none twice: %s" % m.get("top"))
                    safe_eval(page, "() => { document.querySelector('#jhsp-menu .body').scrollTop = 0; return 1; }")
                    shot("tagged")
                    page.fill("#jhsp-menu input", "Shiller")
                    page.wait_for_timeout(300)
                    m = look("search")
                    check(m.get("top") == ["spcape " + YELLOW], "desktop: the search finds a tagged one: %s" % m.get("top"))
                    page.fill("#jhsp-menu input", "")
                    tag("spcape", "red")
                    m = look("changed")
                    check((m.get("top") or [""])[0] == "spcape " + RED, "desktop: a color can be changed, the newest red stands first")
                    tag("spcape", "")
                    m = look("off")
                    check(len(m.get("top") or []) == 4 and m.get("rows") == 70, "desktop: a tag can be taken off and the row goes back to its group")
                    tag("spcape", "yellow")
                    press("#jhsp-menu .jhkt-top [data-id='spccc']")
                    page.wait_for_timeout(1500)
                    check(safe_eval(page, "() => window.jhIndicatorOn('spccc')") is True, "desktop: a tagged one still opens its window")
                    shot("on")
                    press("#jhsp-menu .jhkt-top [data-nfo='spccc']")
                    page.wait_for_timeout(400)
                    check(bool(safe_eval(page, "() => !!document.getElementById('jhsp-card')")), "desktop: its i still opens the card")
                    safe_eval(page, "() => { window.JHSpx.close(); window.jhToggleIndicator('spccc', false); return 1; }")
                    page.wait_for_timeout(1500)
                    safe_eval(page, "() => { window.jhKhalid.open(); return 1; }")
                    page.wait_for_timeout(500)
                    k = safe_eval(page, "() => { const m = document.getElementById('jhk-menu'), f = m.querySelector('[data-ktag]'), i = f.getAttribute('data-ktag'); f.click(); m.querySelector(\"[data-kid='\" + i + \"'][data-kcol='yellow']\").click(); const x = m.querySelector('.jhkt-top'), o = {top: x ? [...x.querySelectorAll('[data-row]')].map(n => n.dataset.row) : [], sp: /spccc|spni/.test(x ? x.innerHTML : ''), h: f.offsetWidth, css: x ? getComputedStyle(x.querySelector('.jhkt-m')).backgroundColor : ''}; window.JHKhalidTags.set(i, ''); return o; }") or {}
                    notes.append([name, "khalid", k])
                    check(len(k.get("top") or []) == 1 and not k.get("sp") and k.get("css") == YELLOW, "desktop: the Khalid menu's own tags work as before, without the S&P 500 ones: %s" % k)
                    q = safe_eval(page, "() => { const m = document.getElementById('jhk-menu'), T = window.JHKhalidTags, ids = [...m.querySelectorAll('[data-ktag]')].map(x => x.dataset.ktag).slice(0, 5); [['orange', 0], ['red', 1], ['green', 2], ['yellow', 3], ['red', 4]].forEach(p => T.set(ids[p[1]], p[0])); window.jhKhalid.paint(); m.scrollTop = 0; return {ids: ids, top: [...m.querySelectorAll('.jhkt-top [data-row]')].map(n => n.dataset.row), tags: T.list().length}; }") or {}
                    i5 = q.get("ids") or [""] * 5
                    notes.append([name, "khalid order", q])
                    check(len(i5) == 5 and q.get("top") == [i5[4], i5[1], i5[3], i5[2], i5[0]], "desktop: the Khalid menu puts red first, the newest red ahead, then yellow, green, orange: %s" % q)
                    shot("khalid")
                    safe_eval(page, "() => { %s.forEach(i => window.JHKhalidTags.set(i, '')); return 1; }" % json.dumps(i5))
                    page.wait_for_timeout(1500)
                    check(wait(), "desktop: opened again")
                    menu()
                    m = look("again")
                    check(sorted(m.get("top") or []) == sorted(WANT), "desktop: the tags are still there after opening the page again")
                else:
                    for _ in range(18):
                        safe_eval(page, "() => { window.JHKhalidTags.pull(true); return 1; }")
                        page.wait_for_timeout(4000)
                        if len(safe_eval(page, "() => window.JHKhalidTags.list().map(x => x.id)") or []) >= 5:
                            break
                    menu()
                    page.wait_for_timeout(5000)
                    m = look("tagged")
                    check(set(WANT) <= set(m.get("top") or []) and (m.get("top") or [""])[0].endswith(RED), "%s: the tags set on the desktop are here too, red on top: %s" % (name, m.get("top")))
                    check(m.get("l", -1) >= 0 and m.get("r", 9999) <= m.get("vw", 0) + 1 and m.get("over", 9) <= 1 and m.get("thin", 0) >= 90 and m.get("tall", 999) <= 90, "%s: the box fits, names keep their room (narrowest %s px, tallest row %s px)" % (name, m.get("thin"), m.get("tall")))
                    shot("tagged")
                    group("spbb")
                    press("#jhsp-menu [data-ktag='spbb']")
                    page.wait_for_timeout(300)
                    shot("pick")
                    press("#jhsp-menu [data-kid='spbb'][data-kcol='green']")
                    page.wait_for_timeout(400)
                    m = look("touched")
                    check("spbb " + GREEN in (m.get("top") or []), name + ": a tag can be set by touch")
                    shot("touched")
                    k = safe_eval(page, "() => { window.JHSpx.close(); const T = window.JHKhalidTags; window.jhKhalid.open(); const m = document.getElementById('jhk-menu'), ids = [...m.querySelectorAll('[data-ktag]')].map(x => x.dataset.ktag).slice(0, 2); T.set(ids[0], 'yellow'); T.set(ids[1], 'red'); window.jhKhalid.paint(); m.scrollTop = 0; return {ids: ids, top: [...m.querySelectorAll('.jhkt-top [data-row]')].map(n => n.dataset.row)}; }") or {}
                    check(len(k.get("ids") or []) == 2 and k.get("top") == k["ids"][::-1], "%s: the Khalid menu puts red first too: %s" % (name, k))
                    shot("khalid")
                    safe_eval(page, "() => { %s.forEach(i => window.JHKhalidTags.set(i, '')); document.getElementById('jhk-menu').classList.remove('on'); return 1; }" % json.dumps(k.get("ids") or []))
                    menu()
                    group("spgc")
                    safe_eval(page, "() => { document.querySelector(\"#jhsp-menu [data-row='spab5']\").scrollIntoView(); return 1; }")
                    shot("group")
                    tag("spbb", "")
                    page.wait_for_timeout(1500)
            except Exception as e:  # noqa: BLE001
                shot("failed")
                check(False, "%s: a real press failed (%s)" % (name, str(e)[:300]))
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
    r.ok("the drop box carries color tags: red on top, kept, and the same on the phones")
