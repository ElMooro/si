"""ops 19204 - live proof of the indicators written from Khalid's brain notes (jh-chart-khalid-ind.js, engine k khal, data/khalid-indicators.json;
Khalid 2026-12-28 15:38 UTC "ai should try to develop new indicators based solely on my brain notes and put them under khalid on chart"):
desktop 1440 and a phone. A real press opens the Khalid menu, real presses switch indicators on, the card opens, and the switched-on ones come
back after the page is opened again. Pictures and readings are sealed for the session that asked. Changes nothing."""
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
        if safe_eval(page, "() => !!((window.lastBars||[]).length > 100 && window.jhToggleIndicator && window.JHKhalidInd && window.JHKhalidInd.items().length)") is True:
            page.wait_for_timeout(2000)
            return True
        page.wait_for_timeout(1000)
    return False


with report("ops_19204_khalid_ind_live") as r:
    fails, shots, notes = [], {}, []

    def check(ok, what):
        r.log(("PASS " if ok else "FAIL ") + what)
        if not ok:
            fails.append(what)
        return ok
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
            if not check(wait(page, BASE + "/chart.html?s=%5EGSPC"), name + ": the chart and the indicators load"):
                shots[name + "-failed"] = page.screenshot(type="jpeg", quality=60)
                continue
            safe_eval(page, "() => { if (window.JHKhalidTags) window.JHKhalidTags.list().forEach(x => window.JHKhalidTags.set(x.id, '')); return 1; }")      # the proofs' own slot, not his
            n = safe_eval(page, "() => window.JHKhalidInd.items().length") or 0
            def bar():
                """on a wide screen the chart's top bar slides in when the mouse touches the top edge"""
                if name == "desktop":
                    page.mouse.move(720, 60)
                    page.wait_for_timeout(300)
                    page.mouse.move(720, 2)
                    page.wait_for_timeout(900)
            try:
                bar()
                press("#btn-khalid")
                page.wait_for_timeout(700)
                m = safe_eval(page, "() => { const m = document.getElementById('jhk-menu'), b = m.getBoundingClientRect(); return {rows: m.querySelectorAll('.khi-r').length, sub: [...m.querySelectorAll('.khi-sub')].map(x => x.textContent), foot: (m.querySelector('.khi-foot')||{}).textContent, l: Math.round(b.left), w: Math.round(b.width), over: m.scrollWidth - m.clientWidth, vw: innerWidth, first: (m.querySelector('.lab')||{}).textContent}; }") or {}
                notes.append([name, "menu", m])
                check(m.get("rows") == n and n >= 45 and m.get("first") in ("From your brain notes", "Chart tools from your notes") and "undefined" not in json.dumps(m), "%s: the Khalid menu lists every one (%s of %s)" % (name, m.get("rows"), n))
                check(m.get("l", -1) >= 0 and m.get("l", 0) + m.get("w", 0) <= m.get("vw", 0) and m.get("over", 9) <= 1, name + ": the menu fits the screen")
                shots[name + "-menu"] = page.screenshot(type="jpeg", quality=70)
                press("#jhk-menu [data-khi='braindanger']")
                page.wait_for_timeout(500)
                c = safe_eval(page, "() => { const c = document.getElementById('khi-card'); if (!c) return null; const b = c.getBoundingClientRect(); return {t: c.innerText, l: b.left, r: b.right, vw: innerWidth, over: c.scrollWidth - c.clientWidth}; }") or {}
                check("Its record" in str(c.get("t", "")).replace("ITS RECORD", "Its record") and c.get("r", 9999) <= c.get("vw", 0) + 1 and c.get("over", 9) <= 1 and "undefined" not in str(c.get("t")) and "NaN" not in str(c.get("t")), name + ": the card opens with parts and record")
                shots[name + "-card"] = page.screenshot(type="jpeg", quality=70)
                press("#khi-card .khi-x")
                on = ["kh-europe", "kh-braindanger"]
                for i in on:
                    if safe_eval(page, "() => document.getElementById('jhk-menu').classList.contains('on')") is not True:
                        bar()
                        press("#btn-khalid")
                        page.wait_for_timeout(400)
                    press("#jhk-menu [data-id='%s']" % i)
                    page.wait_for_timeout(900)
                page.keyboard.press("Escape")
            except Exception as e:  # noqa: BLE001
                check(False, "%s: a real press failed (%s)" % (name, str(e)[:200]))
            for again in (0, 1):
                if again and not check(wait(page, BASE + "/chart.html?s=^GSPC"), name + ": opened again"):
                    break
                for i in ("kh-europe", "kh-braindanger"):
                    p = None
                    for _ in range(25):
                        p = safe_eval(page, PANE, i)
                        if isinstance(p, dict) and "of 100" in p.get("read", "") or (name == "phone" and isinstance(p, dict) and "·" in p.get("read", "")):
                            break
                        page.wait_for_timeout(1000)
                    notes.append([name, again, i, p])
                    check(isinstance(p, dict) and p.get("canvas", 0) >= 1 and p.get("h", 0) >= 30 and p.get("i") and "NaN" not in p["read"] and "could not" not in p["read"], "%s: %s draws%s" % (name, i, " after opening the page again" if again else ""))
                page.evaluate("() => { const p = document.querySelector(\".osc[data-oid='kh-europe']\"); if (p) p.scrollIntoView({block:'center'}); }")
                page.wait_for_timeout(800)
                shots["%s-panes%d" % (name, again)] = page.screenshot(type="jpeg", quality=70)
            if name == "desktop":
                bad = []
                ids = safe_eval(page, "() => window.JHKhalidInd.items().map(i => 'kh-' + i.id)") or []
                for i in ids:
                    safe_eval(page, "(i) => { window.jhToggleIndicator(i, true); return 1; }", i)
                    got = None
                    for _ in range(12):
                        got = safe_eval(page, PANE, i)
                        if isinstance(got, dict) and "of 100" in got.get("read", ""):
                            break
                        page.wait_for_timeout(500)
                    notes.append(["each", i, (got or {}).get("read")])
                    if not (isinstance(got, dict) and "of 100" in got.get("read", "") and got.get("canvas")):
                        bad.append(i)
                    safe_eval(page, "(i) => { window.jhToggleIndicator(i, false); return 1; }", i)
                check(not bad, "desktop: every one of %d draws (%s)" % (len(ids), bad))
                safe_eval(page, "() => { window.jhToggleIndicator('kh-three', true); window.jhGoSymbol('NVDA'); return 1; }")
                page.wait_for_timeout(6000)
                p = safe_eval(page, PANE, "kh-three") or {}
                check("of 100" in p.get("read", ""), "desktop: stays on a stock's chart")
                shots["desktop-nvda"] = page.screenshot(type="jpeg", quality=70)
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
    r.ok("the indicators from his notes are live: menu, card, windows, opened again, desktop and phone")
