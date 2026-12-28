"""ops 19201 - live proof of the marker color tags on the Khalid indicators (jh-chart-khalid-tags.js, the door's /_door/tags; Khalid 2026-12-28
18:23 UTC "Add market yellow, green, orange, red color tags all in marker super bright to khalid indicators so i can color tag them. The ones i
color tag move to the top"): desktop 1440, then a phone that must show the tags the desktop set. All of it in the proofs' own slot at the door,
which empties itself after an hour; his tags are never read or changed. Pictures are sealed for the session that asked."""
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
URL = "https://justhodl.ai/chart.html?s=%5EGSPC"
READY = "() => !!((window.lastBars||[]).length > 100 && window.jhToggleIndicator && window.JHKhalidTags && window.JHKhalidInd && window.JHKhalidInd.rowHtml && window.JHKhalidInd.items().length)"
TOP = """() => { const m = document.getElementById('jhk-menu'), t = m && m.querySelector('.jhkt-top'), b = m.getBoundingClientRect(); return {labs: [...m.querySelectorAll('.lab')].map(x => x.textContent),
  top: t ? [...t.querySelectorAll('.row')].map(x => x.dataset.row + ' ' + getComputedStyle(x.querySelector('.jhkt-m')).backgroundColor) : [], n: m.querySelectorAll('.khi-r').length, btn: m.querySelectorAll('.khi-r .jhkt').length,
  over: m.scrollWidth - m.clientWidth, l: b.left, r: b.right, vw: innerWidth, on: m.classList.contains('on')}; }"""
YELLOW, GREEN, ORANGE, RED = "rgb(255, 242, 0)", "rgb(43, 255, 43)", "rgb(255, 149, 0)", "rgb(255, 45, 45)"
WANT = ["kh-three " + YELLOW, "kh-squeeze " + GREEN, "kh-jobs " + ORANGE, "kh-braindanger " + RED]


def wait(page):
    page.goto(URL, wait_until="domcontentloaded", timeout=90000)
    for _ in range(60):
        if safe_eval(page, READY) is True:
            page.wait_for_timeout(2500)
            return True
        page.wait_for_timeout(1000)
    return False


with report("ops_19201_khalid_tags_live") as r:
    fails, shots, notes = [], {}, []

    def check(ok, what):
        r.log(("PASS " if ok else "FAIL ") + what)
        if not ok:
            fails.append(what)
        return ok
    sync_playwright = p8040.ensure_playwright(r.log)
    with sync_playwright() as pw:
        br = p8040.launch(pw, r.log)
        for name, kw in (("desktop", {"viewport": {"width": 1440, "height": 1000}}), ("phone", {"viewport": {"width": 360, "height": 780}, "is_mobile": True, "has_touch": True, "device_scale_factor": 2})):
            ctx = br.new_context(**kw)
            ctx.add_cookies([DOOR.cookie()])
            ctx.route("**/*", DOOR.as_the_app())
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:160]))
            press = (lambda q: page.tap(q, timeout=8000)) if name == "phone" else (lambda q: page.click(q, timeout=8000))
            if not check(wait(page), name + ": the chart, the indicators and the tags load"):
                shots[name + "-failed"] = page.screenshot(type="jpeg", quality=60)
                continue

            def menu():
                if safe_eval(page, "() => { const m = document.getElementById('jhk-menu'); return !!(m && m.classList.contains('on')); }") is True:
                    return
                if name == "desktop":
                    page.mouse.move(720, 60)
                    page.wait_for_timeout(300)
                    page.mouse.move(720, 2)
                    page.wait_for_timeout(900)
                press("#btn-khalid")
                page.wait_for_timeout(700)

            def tag(i, col):
                press("#jhk-menu [data-ktag='%s']" % i)
                page.wait_for_timeout(200)
                press("#jhk-menu [data-kid='%s'][data-kcol='%s']" % (i, col))
                page.wait_for_timeout(250)
            try:
                if name == "desktop":
                    safe_eval(page, "() => { window.JHKhalidTags.list().forEach(x => window.JHKhalidTags.set(x.id, '')); return 1; }")
                    menu()
                    m = safe_eval(page, TOP) or {}
                    notes.append([name, "before", m])
                    check(m.get("btn") == m.get("n") and m.get("n", 0) >= 18 and not m.get("top"), "desktop: each of %s indicators has its tag button" % m.get("n"))
                    for i, col in (("kh-jobs", "orange"), ("kh-braindanger", "red"), ("kh-squeeze", "green")):
                        tag(i, col)
                    press("#jhk-menu [data-ktag='kh-three']")
                    page.wait_for_timeout(300)
                    shots["desktop-pick"] = page.screenshot(type="jpeg", quality=75)
                    press("#jhk-menu [data-kid='kh-three'][data-kcol='yellow']")
                    page.wait_for_timeout(400)
                    m = safe_eval(page, TOP) or {}
                    notes.append([name, "tagged", m])
                    check(m.get("top") == WANT and (m.get("labs") or [""])[0] == "Your color tags" and m.get("on"), "desktop: tagged ones stand on top in their colors: %s" % m.get("top"))
                    safe_eval(page, "() => { document.getElementById('jhk-menu').scrollTop = 0; return 1; }")
                    page.mouse.move(1200, 800)
                    shots["desktop-tagged"] = page.screenshot(type="jpeg", quality=75)
                    tag("kh-carry", "yellow")
                    m = safe_eval(page, TOP) or {}
                    check((m.get("top") or [""])[0] == "kh-carry " + YELLOW, "desktop: the newest tag stands first inside its color")
                    tag("kh-carry", "red")
                    m = safe_eval(page, TOP) or {}
                    check((m.get("top") or [""])[0].startswith("kh-three") and "kh-carry " + RED in (m.get("top") or []), "desktop: a color can be changed")
                    tag("kh-carry", "")
                    m = safe_eval(page, TOP) or {}
                    check(m.get("top") == WANT, "desktop: a tag can be taken off and the indicator goes back to its place")
                    press("#jhk-menu [data-id='kh-three']")
                    page.wait_for_timeout(1200)
                    check(safe_eval(page, "() => window.jhIndicatorOn('kh-three')") is True, "desktop: a tagged one still switches on")
                    page.wait_for_timeout(1500)
                    check(wait(page), "desktop: opened again")
                    menu()
                    m = safe_eval(page, TOP) or {}
                    check(m.get("top") == WANT, "desktop: the tags are still there after opening the page again")
                else:
                    m = {}
                    for _ in range(18):
                        safe_eval(page, "() => { window.JHKhalidTags.pull(true); return 1; }")
                        page.wait_for_timeout(5000)
                        if len(safe_eval(page, "() => window.JHKhalidTags.list().map(x => x.id)") or []) == 4:
                            break
                    menu()
                    m = safe_eval(page, TOP) or {}
                    notes.append([name, "tagged", m])
                    check(m.get("top") == WANT, "phone: the tags set on the desktop are here too: %s" % m.get("top"))
                    check(m.get("l", -1) >= 0 and m.get("r", 9999) <= m.get("vw", 0) + 1 and m.get("over", 9) <= 1, "phone: the menu fits a 360 px screen")
                    shots["phone-tagged"] = page.screenshot(type="jpeg", quality=75)
                    press("#jhk-menu [data-ktag='kh-heart']")
                    page.wait_for_timeout(300)
                    shots["phone-pick"] = page.screenshot(type="jpeg", quality=75)
                    press("#jhk-menu [data-kid='kh-heart'][data-kcol='green']")
                    page.wait_for_timeout(400)
                    m = safe_eval(page, TOP) or {}
                    check("kh-heart " + GREEN in (m.get("top") or []), "phone: a tag can be set by touch")
            except Exception as e:  # noqa: BLE001
                shots[name + "-failed"] = page.screenshot(type="jpeg", quality=60)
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
    r.ok("color tags are live: set, changed, taken off, kept, and the same on the phone")
