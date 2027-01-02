"""ops 19205 - live proof of the chart tools built from what Khalid's brain notes come back to (jh-chart-khalid-tools.js; Khalid 2026-12-28 18:41 UTC
"any new indicators or chart tools you can build. Test them first and give them a score"): shade the chart, then and now, your levels. Real presses on
desktop 1440 and a phone. Pictures are sealed for the session that asked. Changes nothing."""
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


with report("ops_19205_khalid_chart_tools_live") as r:
    fails, shots, notes = [], {}, []

    def check(ok, what):
        r.log(("PASS " if ok else "FAIL ") + what)
        if not ok:
            fails.append(what)
        return ok
    BOX = "(q) => { const c = document.querySelector(q); if (!c) return null; const b = c.getBoundingClientRect(); return {t: c.innerText, l: b.left, r: b.right, vw: innerWidth, over: c.scrollWidth - c.clientWidth, lines: +((c.querySelector('canvas') || {getAttribute() { return 0; }}).getAttribute('data-lines') || 0), rows: c.querySelectorAll('[data-lv]').length, done: (c.querySelector('[data-here]') || {getAttribute() { return ''; }}).getAttribute('data-done')}; }"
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

            def menu(q):
                if safe_eval(page, "() => { const m = document.getElementById('jhk-menu'); return !!m && m.classList.contains('on'); }") is not True:
                    if name == "desktop":
                        page.mouse.move(720, 60)
                        page.wait_for_timeout(300)
                        page.mouse.move(720, 2)
                        page.wait_for_timeout(900)
                    press("#btn-khalid")
                    page.wait_for_timeout(600)
                press(q)
                page.wait_for_timeout(1500)
            if not check(wait(page, BASE + "/chart.html?s=%5EGSPC"), name + ": the chart and the tools load"):
                shot("failed")
                continue
            try:
                menu("#jhk-menu [data-ktool='then']")
                page.wait_for_timeout(1500)
                c = safe_eval(page, BOX, "#jhkt-then") or {}
                notes.append([name, "then", c])
                check(fits(c) and c.get("lines", 0) >= 7 and "alike" in str(c.get("t")), name + ": then and now draws today over %s past tops" % (c.get("lines", 1) - 1))
                shot("then")
                press("#jhkt-then .khi-x")
                menu("#jhk-menu [data-ktool='levels']")
                c = safe_eval(page, BOX, "#jhkt-then") or {}
                notes.append([name, "levels", c])
                check(fits(c) and c.get("rows", 0) >= 12, name + ": your levels lists %s" % c.get("rows"))
                shot("levels")
                press("#jhkt-then [data-lines]")
                page.wait_for_timeout(500)
                press("#jhkt-then [data-lv='vixa30'] [data-open]")
                n = None
                for _ in range(20):
                    page.wait_for_timeout(1000)
                    n = safe_eval(page, "() => [window.jhGetView().symbol, window.JHKhalidTools.state().lines]")
                    if isinstance(n, list) and n[1] == 4:
                        break
                check(isinstance(n, list) and n[1] == 4 and "VIX" in n[0], "%s: his four VIX levels are drawn on the VIX (%s)" % (name, n))
                shot("vix")
                safe_eval(page, "() => { localStorage.removeItem('jh-khalid-levels'); return 1; }")
                wait(page, BASE + "/chart.html?s=NVDA")
                menu("#jhk-menu [data-khi='europe']")
                for _ in range(20):
                    c = safe_eval(page, BOX, "#khi-card") or {}
                    if c.get("done"):
                        break
                    page.wait_for_timeout(700)
                notes.append([name, "here", c])
                check(fits(c) and c.get("done") and "NVDA" in str(c.get("t")), name + ": an indicator's card tests it on the chart's own symbol (%s)" % c.get("done"))
                page.evaluate("() => { const b = document.querySelector('#khi-card [data-shade]'); if (b) b.scrollIntoView({block: 'start'}); }")
                shot("here")
                press("#khi-card [data-shade]")
                page.wait_for_timeout(2500)
                press("#khi-card .khi-x")
                page.keyboard.press("Escape")
                page.wait_for_timeout(1500)
                st = safe_eval(page, "() => window.JHKhalidTools.state()") or {}
                check(st.get("drawn") and st.get("days", 0) > 20, "%s: the chart is shaded where it stood high (%s days)" % (name, st.get("days")))
                shot("shade")
                wait(page, BASE + "/chart.html?s=NVDA")
                page.wait_for_timeout(2500)
                st = safe_eval(page, "() => window.JHKhalidTools.state()") or {}
                check(st.get("on") == "europe" and st.get("drawn"), name + ": the shading is there after opening the page again")
                press("#jhkt-chip [data-x]")
                page.wait_for_timeout(900)
                st = safe_eval(page, "() => window.JHKhalidTools.state()") or {}
                check(st.get("on") == "" and not st.get("drawn"), name + ": one press takes the shading off")
            except Exception as e:  # noqa: BLE001
                check(False, "%s: a real press failed (%s)" % (name, str(e)[:200]))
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
    r.ok("the chart tools from his notes are live: then and now, levels, shading, desktop and phone")
