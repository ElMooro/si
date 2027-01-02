"""ops 19305 - proof of the professionals' direction gauges in the S&P 500 drop box (jh-chart-spx.js 2.0.0 with data/sp500-direction.json;
Khalid 2026-12-31 11:12 UTC "Keep adding popula tools and metrics that  hedge funds and institutions use to predict direction of future
sp500 moves"): the list, every new window, the cards and the scores at desktop 1440 and phones 390 and 360. While the site still serves the
older files, the repository's own are put in their place inside this browser (mode "early"); once they are live nothing is replaced
(mode "live"). It works in the proofs' own slot at the door; his tags are never read or changed. Pictures are sealed."""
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
FILES = ["jh-chart-engine.js", "jh-chart-ai-desk.js", "jh-chart-khalid.js", "jh-chart-khalid-tags.js", "jh-chart-spx.js"]


def plain(t):
    return re.sub(r"#[0-9a-fA-F]{6}\b", "#", re.sub(r"\?v=[\w.]+", "", t))                                                                   # the site's build stamps ?v= itself and restyles some colors


with report("ops_19305_spx_direction") as r:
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
                if not check(wait(), name + ": the chart and the box load"):
                    shot("failed")
                    continue
                check(safe_eval(page, "() => window.JHSpx.version") == "2.0.0", name + ": the new version runs")
                safe_eval(page, "() => { window.JHKhalidTags.list().forEach(x => window.JHKhalidTags.set(x.id, '')); try { localStorage.removeItem('jh-spx-open'); } catch (e) {} return 1; }")
                menu()
                for _ in range(25):
                    page.wait_for_timeout(1000)
                    if safe_eval(page, "() => { const m = document.getElementById('jhsp-menu'); return !![...m.querySelectorAll('.lab')].find(x => /Best tested/.test(x.textContent)) && ![...m.querySelectorAll('.v')].some(x => x.textContent === '…'); }") is True:
                        break
                m = look("list")
                g = m.get("groups") or []
                unread = safe_eval(page, "() => [...document.querySelectorAll('#jhsp-menu .row')].filter(x => ['not read', '…'].includes(x.querySelector('.v').textContent)).map(x => x.dataset.row)")
                check(m.get("rows") == 121 and m.get("ids") == 121 and len(g) == 13 and "Best tested for direction" in (g or [""])[0], "%s: 121 rows in 13 groups, the best tested first (%s rows, %s)" % (name, m.get("rows"), [x[:40] for x in g]))
                check(unread == [], name + ": every reading arrives %s" % unread)
                check(m.get("l", -1) >= 0 and m.get("r", 9999) <= m.get("vw", 0) + 1 and m.get("over", 9) <= 1, name + ": the box fits the screen")
                best = safe_eval(page, "() => window.JHSpx.shown()[0][1]") or []
                group(best[0])
                group("spcta")
                m = look("open")
                check(m.get("thin", 0) >= 90 and m.get("tall", 999) <= 105, "%s: names keep their room (narrowest %s px, tallest row %s px)" % (name, m.get("thin"), m.get("tall")))
                safe_eval(page, "() => { document.querySelector('#jhsp-menu .body').scrollTop = 0; return 1; }")
                shot("best")
                safe_eval(page, "() => { document.querySelector(\"#jhsp-menu [data-row='spcta']\").scrollIntoView(); return 1; }")
                shot("money")
                safe_eval(page, "() => { const b = document.querySelector('#jhsp-menu .body'); b.scrollTop = b.scrollHeight; return 1; }")
                shot("foot")
                safe_eval(page, "() => { document.querySelector('#jhsp-menu .body').scrollTop = 0; return 1; }")
                press("#jhsp-menu [data-nfo='%s']" % best[0])
                page.wait_for_timeout(2500)
                c = safe_eval(page, "() => { const c = document.getElementById('jhsp-card'), b = c.getBoundingClientRect(); return {t: c.innerText, l: b.left, r: b.right, vw: innerWidth}; }") or {}
                notes.append([name, "card", c])
                check("Since 2011" in c.get("t", "") and "50 is a coin" in c.get("t", "") and c.get("l", -1) >= 0 and c.get("r", 9999) <= c.get("vw", 0) + 1, name + ": the i shows the tested record and fits: %s" % c.get("t", "")[:200].replace("\n", " "))
                shot("card")
                safe_eval(page, "() => { window.JHSpx.close(); return 1; }")
                new = safe_eval(page, "() => window.JHSpx.ids.filter(i => window.JHSpx.def(i).lite)") or []
                check(len(new) == 50, "%s: 50 new windows (%d)" % (name, len(new)))
                todo = new if not touch else best[:3] + ["spntfs", "spalloc", "spsea"]
                for a in range(0, len(todo), 5):
                    some = todo[a:a + 5]
                    safe_eval(page, "() => { %s.forEach(i => window.jhIndicatorOn(i) || window.jhToggleIndicator(i, true)); return 1; }" % json.dumps(some))
                    got = {}
                    for _ in range(20):
                        page.wait_for_timeout(700)
                        got = safe_eval(page, "() => Object.fromEntries(%s.map(i => { const o = document.querySelector(\".osc[data-oid='\" + i + \"']\"), v = o && o.querySelector('.osc-v'); return [i, v ? [v.textContent, v.title.length, !!o.querySelector('canvas')] : ['']]; }))" % json.dumps(some)) or {}
                        if all(re.search(r"\d", str(got.get(i, [""])[0])) and "loading" not in got[i][0] for i in some):
                            break
                    for i in some:
                        v = got.get(i) or [""]
                        check(bool(re.search(r"\d", v[0])) and "loading" not in v[0] and "not be read" not in v[0] and len(v) == 3 and v[1] > 200 and v[2], "%s: %s draws: %s" % (name, i, v[0][:260]))
                    if a in (0, 5, 40) or touch:
                        safe_eval(page, "() => { const o = document.querySelector(\".osc[data-oid='%s']\"); if (o) o.scrollIntoView({block: 'center'}); return 1; }" % some[-1])
                        page.wait_for_timeout(900)
                        shot("windows-%d" % a)
                    safe_eval(page, "() => { %s.forEach(i => window.jhToggleIndicator(i, false)); return 1; }" % json.dumps(some))
                    page.wait_for_timeout(300)
                if not touch:
                    menu()
                    tag(best[1], "red")
                    m = look("tagged")
                    check((m.get("top") or [""])[0] == best[1] + " " + RED and m.get("rows") == 121 and m.get("ids") == 121, "desktop: a red tag stands above the best tested ones, none lost, none twice: %s" % m.get("top"))
                    safe_eval(page, "() => { document.querySelector('#jhsp-menu .body').scrollTop = 0; return 1; }")
                    shot("tagged")
                    page.fill("#jhsp-menu input", "curve")
                    page.wait_for_timeout(300)
                    m = look("search")
                    check(2 <= m.get("rows", 0) <= 12, "desktop: the search finds the curves (%s)" % m.get("rows"))
                    page.fill("#jhsp-menu input", "")
                    safe_eval(page, "() => { window.JHKhalidTags.set('%s', ''); window.JHSpx.close(); return 1; }" % best[1])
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
    r.ok("the direction gauges draw, with their scores, on desktop and phones")
