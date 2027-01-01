"""ops 19215 - live proof of what Khalid's videos teach (his Jan 1 2027 06:04 UTC words): the chart tool "What your videos teach", its marks over the price, and the three
warnings read across all US stocks. Real presses on desktop and a phone, on stocks, a fund and the index. Pictures are sealed. Changes nothing of his."""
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


with report("ops_19215_khalid_video_lessons_live") as r:
    fails, shots, notes = [], {}, []

    def check(ok, what):
        r.log(("PASS " if ok else "FAIL ") + what)
        if not ok:
            fails.append(what)
        return ok
    BOX = "(q) => { const c = document.querySelector(q); if (!c) return null; const b = c.getBoundingClientRect(); return {t: c.innerText, l: b.left, r: b.right, vw: innerWidth, over: c.scrollWidth - c.clientWidth, rows: c.querySelectorAll('[data-kl]').length, first: (c.querySelector('[data-mv]') || {getAttribute() { return ''; }}).getAttribute('data-mv')}; }"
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
                for s, want in (("NVDA", "NVDA"), ("TSLA", "TSLA"), ("GLD", "GLD"), ("%5EGSPC", "GSPC")):
                    if not check(wait(page, BASE + "/chart.html?s=" + s), "%s: %s, the chart and the tools load" % (name, want)):
                        shot("failed-" + want)
                        continue
                    stock = want in ("NVDA", "TSLA")
                    for _ in range(20):
                        if safe_eval(page, "() => !!window.JHKhalidLessons") is True:
                            break
                        page.wait_for_timeout(500)
                    menu()
                    if s == "NVDA":
                        shot("menu")
                    press("#jhk-menu [data-ktool='lessons']")
                    c = {}
                    for _ in range(25):
                        page.wait_for_timeout(800)
                        c = safe_eval(page, BOX, "#jhkt-then.kl") or {}
                        if c.get("rows"):
                            break
                    m = safe_eval(page, "() => { const p = document.querySelector('#jhkt-then.kl'); return p ? [p.getAttribute('data-marks'), (p.querySelector('[data-say]') || {}).innerText || '', p.querySelectorAll('[data-list] tr').length, p.querySelectorAll('[data-card]').length] : []; }") or []
                    notes.append([name, want, c, m])
                    m = (m + ["0", "", 0, 0])[:4]
                    check(fits(c) and c.get("rows") == 9 and "hold up" in str(c.get("t")).lower(), "%s: %s, %s signs, %s marks: %s" % (name, want, c.get("rows"), m[0], m[1]))
                    check((int(m[0] or 0) >= 10) is stock and m[2] >= 2 and m[3] == 3, "%s: %s, marks on a stock only, %s stocks listed, %s market warnings" % (name, want, m[2] - 1, m[3]))
                    shot("lessons-" + want)
                    if want == "NVDA":
                        for k, y in enumerate((700, 1400, 99999)):
                            page.evaluate("(y) => { const b = document.getElementById('jhkt-then'), q = b.querySelector('.jhkt-body'); b.scrollTop = y; if (q) q.scrollTop = y; }", y)
                            page.wait_for_timeout(300)
                            shot("lessons-%d-%s" % (k + 2, want))
                        page.evaluate("() => { const b = document.getElementById('jhkt-then'), q = b.querySelector('.jhkt-body'); b.scrollTop = 0; if (q) q.scrollTop = 0; }")
                    if stock:
                        press("#jhkt-then [data-mark]")
                        d = {}
                        for _ in range(15):
                            page.wait_for_timeout(700)
                            d = safe_eval(page, "() => window.JHKhalidLessons.state()") or {}
                            if d.get("drawn"):
                                break
                        press("#jhkt-then .khi-x")
                        page.wait_for_timeout(700)
                        shot("marked-" + want)
                        safe_eval(page, "() => { const t = window.jhDeskChart.timeScale(), r = t.getVisibleLogicalRange(); t.setVisibleLogicalRange({from: r.to - 1500, to: r.to}); return 1; }")
                        page.wait_for_timeout(1500)
                        shot("marked-wide-" + want)
                        check(d.get("drawn") and d.get("n", 0) >= 10, "%s: %s, the signs are marked over the price (%s)" % (name, want, d.get("n")))
                        safe_eval(page, "() => { window.JHKhalidLessons.mark(false); return 1; }")
                        page.wait_for_timeout(900)
                        check(safe_eval(page, "() => !window.JHKhalidLessons.state().drawn") is True, "%s: %s, and taken off again" % (name, want))
                    else:
                        press("#jhkt-then .khi-x")
                n = safe_eval(page, "() => window.JHKhalidInd.items().map(i => i.id)") or []
                new = [i for i in ("leadersbreak", "outfail", "sellingside") if i in n]
                check(len(n) >= 62 and new, "%s: %s indicators, of the new ones %s" % (name, len(n), new))
                for i in new:
                    safe_eval(page, "(i) => { window.jhToggleIndicator('kh-' + i, true); return 1; }", i)
                    v = {}
                    for _ in range(20):
                        page.wait_for_timeout(700)
                        v = safe_eval(page, PANE, "kh-" + i) or {}
                        if str(v.get("read"))[:1].isdigit():
                            break
                    check(str(v.get("read"))[:1].isdigit() and v.get("canvas", 0) > 0, "%s: %s draws (%s)" % (name, i, str(v.get("read"))[:40]))
                    menu()
                    press("#jhk-menu [data-khi='%s']" % i)
                    page.wait_for_timeout(1500)
                    c = safe_eval(page, BOX, "#khi-card") or {}
                    notes.append([name, i, c])
                    check(fits(c) and any(w in str(c.get("t")).lower() for w in ("promising, not proven", "held up in both")), "%s: %s's card shows its record" % (name, i))
                    shot(i)
                    press("#khi-card .khi-x")
                    safe_eval(page, "(i) => { window.jhToggleIndicator('kh-' + i, false); return 1; }", i)
            except Exception as e:  # noqa: BLE001
                check(False, "%s: a real press failed (%s)" % (name, str(e)[:300]))
                shot("error")
            for tab in ("accum", "bottom", "dist"):
                try:
                    page.goto(BASE + "/wyckoff-desk.html?tab=" + tab, wait_until="domcontentloaded", timeout=90000)
                    w = {}
                    for _ in range(30):
                        page.wait_for_timeout(700)
                        w = safe_eval(page, "() => { const p = document.querySelector('[data-sc-record]'); return p ? {t: p.innerText, over: document.documentElement.scrollWidth - innerWidth} : null; }") or {}
                        if w.get("t"):
                            break
                    check("no edge" in str(w.get("t")) and w.get("over", 9) <= 1, "%s: the Wyckoff desk's %s board states its record" % (name, tab))
                    if tab == "accum":
                        shot("wyckoff")
                except Exception as e:  # noqa: BLE001
                    check(False, "%s: Wyckoff %s (%s)" % (name, tab, str(e)[:200]))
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
    r.ok("what the videos teach is live")
