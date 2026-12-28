"""ops 19207 - live proof of the tweaked indicators from Khalid's brain notes (Khalid 2026-12-28 20:40 UTC "Also if the indicators from my notes new a little bit
of tweaking to make them.better do so"): both scores on the card, the first version one press away and back, his color tag stays. Real presses on desktop and a
phone. Pictures are sealed. Changes nothing of his: the tag used is the proofs' own slot."""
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


with report("ops_19207_khalid_tweaks_live") as r:
    fails, shots, notes = [], {}, []

    def check(ok, what):
        r.log(("PASS " if ok else "FAIL ") + what)
        if not ok:
            fails.append(what)
        return ok
    CARD = "() => { const c = document.getElementById('khi-card'); if (!c) return null; const b = c.getBoundingClientRect(); return {t: c.innerText, l: b.left, r: b.right, vw: innerWidth, over: c.scrollWidth - c.clientWidth, sw: (c.querySelector('.khi-sw') || {}).textContent}; }"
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
            if not check(wait(page, BASE + "/chart.html?s=%5EGSPC"), name + ": the chart and the indicators load"):
                shot("failed")
                continue
            ids = safe_eval(page, "() => window.JHKhalidInd.items().filter(i => i.tweak).map(i => i.id)") or []
            n = safe_eval(page, "() => window.JHKhalidInd.items().length") or 0
            check(1 <= len(ids) < 57 and n >= 57, "%s: %s of %s are tweaked (%s)" % (name, len(ids), n, ", ".join(ids)))
            for i in ids:
                got = safe_eval(page, "async (i) => { const o = []; for (const n of [i, i + '-first', i + '~first']) { const r = await fetch('/data/khalid-indicators/' + n + '.json', {cache: 'no-store'}); o.push(r.status); } return o; }", i)
                r.log("%s: %s its files answer %s" % (name, i, got))
                try:
                    safe_eval(page, "(i) => { window.JHKhalidTags.set('kh-' + i, 'yellow'); window.jhToggleIndicator('kh-' + i, true); return 1; }", i)
                    menu()
                    press("#jhk-menu [data-khi='%s']" % i)
                    page.wait_for_timeout(900)
                    c = safe_eval(page, CARD) or {}
                    notes.append([name, i, c])
                    check(c.get("sw") == "Show the first version" and c.get("r", 9999) <= c.get("vw", 0) + 1 and c.get("over", 9) <= 1 and not any(w in str(c.get("t")) for w in ("undefined", "NaN")), "%s: %s shows both scores" % (name, i))
                    shot(i)
                    head = lambda: str((safe_eval(page, PANE, "kh-" + i) or {}).get("read"))  # noqa: E731
                    for _ in range(20):
                        a = head()
                        if a[:1].isdigit():
                            break
                        page.wait_for_timeout(500)
                    press("#khi-card .khi-sw")
                    page.wait_for_timeout(2500)
                    c, b = safe_eval(page, CARD) or {}, head()
                    f = safe_eval(page, "async (i) => [(await window.JHKhalidInd.file(i)).v.filter(x => x != null).slice(-1)[0], window.JHKhalidInd.item(i).today.v]", i)
                    check(c.get("sw") == "Show the tweaked version" and b[:1].isdigit() and isinstance(f, list) and abs(f[0] - f[1]) < .11, "%s: %s goes back to its first version (%s, then %s)" % (name, i, a[:12], b[:12]))
                    menu()
                    t = safe_eval(page, "() => [...document.querySelectorAll('#jhk-menu .jhkt-top [data-row]')].map(x => x.getAttribute('data-row'))") or []
                    check("kh-" + i in t, "%s: %s keeps its color tag" % (name, i))
                    page.keyboard.press("Escape")
                    wait(page, BASE + "/chart.html?s=%5EGSPC")
                    check(safe_eval(page, "(i) => window.JHKhalidInd.item(i).isFirst === true", i) is True, "%s: %s stays on the first version after opening the page again" % (name, i))
                    menu()
                    press("#jhk-menu [data-khi='%s']" % i)
                    page.wait_for_timeout(700)
                    press("#khi-card .khi-sw")
                    page.wait_for_timeout(1500)
                    c = safe_eval(page, CARD) or {}
                    check(c.get("sw") == "Show the first version", "%s: %s goes back to the tweaked version" % (name, i))
                    press("#khi-card .khi-x")
                    safe_eval(page, "(i) => { window.JHKhalidTags.set('kh-' + i, ''); window.jhToggleIndicator('kh-' + i, false); return 1; }", i)
                except Exception as e:  # noqa: BLE001
                    check(False, "%s: %s, a real press failed (%s)" % (name, i, str(e)[:200]))
                    shot("error-" + i)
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
    r.ok("the tweaks are live, with the first version one press away")
