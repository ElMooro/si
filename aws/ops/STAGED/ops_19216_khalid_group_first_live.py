"""ops 19216 - live proof of "The group first" (Khalid menu on the chart) and of the indicator "Market splits in two", the daily pass over Khalid's notes of Jan 1 2027.
Real presses on desktop and a phone, on stocks, a fund and the index. Pictures are sealed. Changes nothing of his."""
from pathlib import Path
import base64
import importlib.util
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
from ops_report import report  # noqa: E402
import door_browser as DOOR  # noqa: E402
from sealed_report import seal  # noqa: E402

CERT = """-----BEGIN CERTIFICATE-----
MIIEITCCAomgAwIBAgIUaqdOf+B7eH3tJBpRfWrMVx5nU+QwDQYJKoZIhvcNAQEL
BQAwIDEeMBwGA1UEAwwVb3BzLXNlYWxlZC1raGFsaWQtaW5kMB4XDTI2MTIyODE2
MDIxM1oXDTI3MDIwNjE2MDIxM1owIDEeMBwGA1UEAwwVb3BzLXNlYWxlZC1raGFs
aWQtaW5kMIIBojANBgkqhkiG9w0BAQEFAAOCAY8AMIIBigKCAYEA8+bMeLAKTZmn
HhSasTBTCUQsyE6ChgQpth7mLWZuMaOqE1jPKqbxaHyodZ+A0U1cQj6oayaP3H11
VgLAK0DJtchxAycBa6V/tYdGvB3X4DBPGxflAUQ7oa/wHbujyekWpx33Wz2+fTyq
T7Qbd2tSK/1XxK4IyGCnbjYv9G0wJAcAJ1duQXKt3NJdgRXu8sl0AxLTcETZXG6p
e3szerQde4L2PUMFTzZjnU9TRplFM6vrUzon2dipfgefD5ZVVmy8W6DksmsoZyJ4
Noka/o+imguHtMiGjEUWDNdR9NOb1UEEk9eJYA34AALPVxH9m2KXAMXKVoX8KP31
EKquyFQ9gsCFEJwOHE6y2JgJyZvAaeIJcJQSeRILMOPinenmn5VJb0jjLBqFmqzq
YWTQG1tXfg59evnx95DzJskq4hntAubzFEy0ROFKlbOp1Tc+Aa/0W44K2KY5wmii
b6U25zUJzhfw0ZkXIdSentdwwIQEMUkbI74jL5TGz3T3kolxMYmxAgMBAAGjUzBR
MB0GA1UdDgQWBBSrabu3PKXazVucoj4b1QdgVQPEJTAfBgNVHSMEGDAWgBSrabu3
PKXazVucoj4b1QdgVQPEJTAPBgNVHRMBAf8EBTADAQH/MA0GCSqGSIb3DQEBCwUA
A4IBgQCKys7FY55Xnrx+ujdPoRkZ5R2GZlkzjrZxNLn6FboxhoEMiBIhatdcm/fB
jIYeGS55OZoFSlizK5ueD4lChtgZ5OC2aRGryiVXveb3ZDas0IMFGsiQkaEPezlb
Druhb5uyFY/fsjPyeJr64iyatOUxfr/2Fn0+9LNdILDb8rKwD5aWTXPbFD5CinGl
Bjn4lfJNthqqaE9WudqPfIHQcI2MOiHIAcM1Cu2T/n7AvOk0OyqI+tYaMZIWhI/v
mVzzzs6plHO+ukqTTBfhw6NXrVrJYBOIljDJj653qBUaLj+ViKJ6KeGu5Dy9ok/7
DgfnKwP6a6b/j7BIOacsmpz+m0yxuBPg+T7X2/zxacb+RJfk1KgETxp2ICnYkcSi
5p4KeRIAS8fDHQXMtkjEIUglO0+fAPnMDzsMslFwFq8ff0lmOf4qPtcyUw6RhYIv
O933FjihYb2Qt2v4XvPcfRy0nB5moSRAUxMdwT4kEesASP0pGbsa4xkOXeSICSC6
o/ysRLA=
-----END CERTIFICATE-----
"""
_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
safe_eval = p8040.safe_eval
BASE = "https://justhodl.ai"
PANE = """(id) => { const p = document.querySelector(".osc[data-oid='" + id + "']"); if (!p) return null; const v = p.querySelector('.osc-v'), h = p.querySelector('.osc-host');
  return {read: v ? v.textContent : '', tip: v ? (v.title || '') : '', h: h ? Math.round(h.getBoundingClientRect().height) : 0, canvas: p.querySelectorAll('canvas').length, i: !!p.querySelector('.khi-i'), yoy: /YoY/.test(p.textContent)}; }"""


def wait(page, url):
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    for _ in range(60):
        if safe_eval(page, "() => !!((window.lastBars||[]).length > 100 && window.jhToggleIndicator && window.JHKhalidInd && window.JHKhalidInd.items().length && window.JHKhalidTools)") is True:
            page.wait_for_timeout(2000)
            return True
        page.wait_for_timeout(1000)
    return False


with report("ops_19216_khalid_group_first_live") as r:
    fails, shots, notes = [], {}, []

    def check(ok, what):
        r.log(("PASS " if ok else "FAIL ") + what)
        if not ok:
            fails.append(what)
        return ok
    BOX = "(q) => { const c = document.querySelector(q); if (!c) return null; const b = c.getBoundingClientRect(); return {t: c.innerText, l: b.left, r: b.right, vw: innerWidth, over: c.scrollWidth - c.clientWidth, rows: c.querySelectorAll('[data-row]').length, first: (c.querySelector('[data-mv]') || {getAttribute() { return ''; }}).getAttribute('data-mv')}; }"
    fits = lambda c: c.get("l", -1) >= -1 and c.get("r", 9999) <= c.get("vw", 0) + 1 and c.get("over", 9) <= 1 and not any(w in str(c.get("t")) for w in ("undefined", "NaN", "could not"))  # noqa: E731
    sync_playwright = p8040.ensure_playwright(r.log)
    with sync_playwright() as pw:
        br = p8040.launch(pw, r.log)
        for name, kw in (("desktop", {"viewport": {"width": 1440, "height": 1000}}), ("phone", {"viewport": {"width": 390, "height": 844}, "is_mobile": True, "has_touch": True, "device_scale_factor": 2})):
            ctx = br.new_context(**kw)
            ctx.add_cookies([DOOR.cookie()])
            ctx.route("**/*", DOOR.as_the_app())
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:160]))
            press = (lambda q: page.tap(q, timeout=8000)) if name == "phone" else (lambda q: page.click(q, timeout=8000))
            shot = lambda k: shots.__setitem__(name + "-" + k, page.screenshot(type="jpeg", quality=70))  # noqa: E731

            def menu():
                if safe_eval(page, "() => { const m = document.getElementById('jhk-menu'); return !!m && m.classList.contains('on'); }") is not True:
                    if name == "desktop":
                        page.mouse.move(720, 60)
                        page.wait_for_timeout(300)
                        page.mouse.move(720, 2)
                        page.wait_for_timeout(900)
                    press("#btn-khalid")
                    page.wait_for_timeout(700)
            try:
                for s, want in (("NVDA", "NVDA"), ("F", "F"), ("GLD", "GLD"), ("%5EGSPC", "GSPC")):
                    if not check(wait(page, BASE + "/chart.html?s=" + s), "%s: %s, the chart and the tools load" % (name, want)):
                        shot("failed-" + want)
                        continue
                    stock = want in ("NVDA", "F")
                    for _ in range(20):
                        if safe_eval(page, "() => !!window.JHKhalidGroup") is True:
                            break
                        page.wait_for_timeout(500)
                    menu()
                    if s == "NVDA":
                        shot("menu")
                    press("#jhk-menu [data-ktool='group']")
                    c = {}
                    for _ in range(25):
                        page.wait_for_timeout(800)
                        c = safe_eval(page, BOX, "#jhkt-then.gf") or {}
                        if c.get("rows"):
                            break
                    m = safe_eval(page, "() => { const p = document.querySelector('#jhkt-then.gf'), h = p && p.querySelector('[data-hist]'); return h ? [p.getAttribute('data-kind'), +p.getAttribute('data-weeks'), (p.querySelector('[data-say]') || {}).innerText || '', +h.getAttribute('data-hist'), p.querySelector('[data-groups] tr:nth-child(2)').innerText] : []; }") or []
                    notes.append([name, want, c, m])
                    m = (m + ["", 0, "", 0, ""])[:5]
                    check(fits(c) and c.get("rows") == 20 and m[3] > 1000 and "S&P 500" in m[4], "%s: %s, %s groups, %s weeks of history: %s" % (name, want, c.get("rows"), m[3], m[2]))
                    check((m[0] in ("0", "1", "-1")) is stock and (m[1] > 10) is stock, "%s: %s, places itself only for a stock (%s, led or trailed in %s weeks)" % (name, want, m[0], m[1]))
                    shot("group-" + want)
                    if want == "NVDA":
                        for q, y in enumerate((650, 1300)):
                            page.evaluate("(y) => { const b = document.getElementById('jhkt-then'), q = b.querySelector('.jhkt-body'); b.scrollTop = y; if (q) q.scrollTop = y; }", y)
                            page.wait_for_timeout(300)
                            shot("group-%d-%s" % (q + 2, want))
                        press("#jhkt-then [data-groups] tr:nth-child(4) [data-g]")
                        page.wait_for_timeout(2500)
                        o = safe_eval(page, "() => { const p = document.querySelector('#jhkt-then.gf'); return [p.querySelectorAll('h5')[0].innerText, p.querySelectorAll('[data-hist]').length]; }") or ["", 0]
                        check(o[1] == 1, "%s: a press on a group opens its history (%s)" % (name, o[0]))
                        press("#jhkt-then [data-all]")
                        page.wait_for_timeout(1200)
                        o = safe_eval(page, "() => document.querySelectorAll('#jhkt-then [data-row]').length")
                        check((o or 0) > 60, "%s: all %s groups open" % (name, o))
                    press("#jhkt-then .khi-x")
                n = safe_eval(page, "() => window.JHKhalidInd.items().map(i => i.id)") or []
                has = "splitmarket" in n
                r.log("%s: %s indicators, the new one on the list: %s" % (name, len(n), has))
                if has:
                    safe_eval(page, "() => { window.jhToggleIndicator('kh-splitmarket', true); return 1; }")
                    v = {}
                    for _ in range(20):
                        page.wait_for_timeout(700)
                        v = safe_eval(page, PANE, "kh-splitmarket") or {}
                        if str(v.get("read"))[:1].isdigit():
                            break
                    check(str(v.get("read"))[:1].isdigit() and v.get("canvas", 0) > 0, "%s: it draws (%s)" % (name, str(v.get("read"))[:40]))
                    menu()
                    press("#jhk-menu [data-khi='splitmarket']")
                    page.wait_for_timeout(1500)
                    c = safe_eval(page, BOX, "#khi-card") or {}
                    notes.append([name, "splitmarket", c])
                    check(fits(c) and any(w in str(c.get("t")).lower() for w in ("promising, not proven", "held up in both")), "%s: its card shows its record" % name)
                    shot("splitmarket")
                    press("#khi-card .khi-x")
                    safe_eval(page, "() => { window.jhToggleIndicator('kh-splitmarket', false); return 1; }")
                menu()
                press("#jhk-menu [data-ktool='lessons']")
                g = 0
                for _ in range(20):
                    page.wait_for_timeout(700)
                    safe_eval(page, "() => { const b = document.querySelector('#jhkt-then [data-now=rest]'); if (b) b.click(); return 1; }")
                    g = safe_eval(page, "() => (document.querySelector('#jhkt-then [data-list]') || {innerText: ''}).innerText.split(/strong group|weak group|group number/).length - 1") or 0
                    if g:
                        break
                shot("lessons")
                check(g > 0, "%s: the videos' signs name the group of %s stocks" % (name, g))
            except Exception as e:  # noqa: BLE001
                check(False, "%s: a real press failed (%s)" % (name, str(e)[:300]))
                shot("error")
            check(not errs, "%s: no script errors %s" % (name, errs[:3]))
            ctx.close()
        br.close()
    doc = json.dumps({"notes": notes, "shots": {k: base64.b64encode(v).decode() for k, v in shots.items()}})
    sealed = seal(doc, CERT)
    r.lines.append("<!-- SEALED")
    r.lines.append(sealed if isinstance(sealed, str) else sealed.decode())
    r.lines.append("SEALED-END -->")
    r.kv(problems=len(fails), pictures=len(shots))
    if fails:
        r.fail("; ".join(fails[:8]))
        sys.exit(1)
    r.ok("the group first is live")
