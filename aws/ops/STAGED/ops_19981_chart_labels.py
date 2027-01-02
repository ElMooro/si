"""ops 19981 - names of lines no longer cover the newest bars (jh-chart-labels.js; Khalid 2027-01-01 17:21 UTC "In a lot of indicators when you
have writings like this it blocks the most current data"). The same screens before and after, then every indicator window and overlay with the
change in, at a small laptop, a desktop and phones. While the site is older the repository's files (or the trial branch's) are served inside
this browser; once live nothing is replaced. Nothing is saved: the browser is thrown away."""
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
MIIEITCCAomgAwIBAgIUcorMC/6YRs3bWqGRGUxZjjK61SowDQYJKoZIhvcNAQEL
BQAwIDEeMBwGA1UEAwwVb3BzLXNlYWxlZC1pbmQtcmV2aWV3MB4XDTI3MDEwMTE3
MjU1N1oXDTI3MDIxMDE3MjU1N1owIDEeMBwGA1UEAwwVb3BzLXNlYWxlZC1pbmQt
cmV2aWV3MIIBojANBgkqhkiG9w0BAQEFAAOCAY8AMIIBigKCAYEAoj8gHqmy1OSr
K62vL8ALdatap+7ReIEvZTY+oveUhLLvRC73+nxjVCKjMi8JjjabiCHAxAjV12CZ
YpHNCiInZDxTa4sz3nvbPg+B4rKErAk0qVVE6wU2qp7Mtq9zeZunM76f1SW1U0XL
8aIMgNfHb9LkvYqEKvorBhy5y9pzQ1lf+it8z+a21S99pwxJw2bO/o0uXTbqqnbK
ObEaXG1SI6d2oGkBrBd0wkQwcUenfAxP7q49axFU59CUd0ltFQim7nDbgHaD2LEN
sEZaSl02WG2T1EQYX/HnkKjFRH0wT/rsyBFOs8TFntrjs9dP2BYkiB1u5rc43D1/
s+XBiqNAPNXa0JSzPAowJH9UuYXlHJhYiT63O3+oGNrwqpJlvsapINAlgx3e2oWq
BPW7WCeEpa1Uk80iwvBTkDQl3A7OIAmqLAU3kxEsWPtpqOVbjfDDTml3odeW6UNA
1JpOa912u0ivaA3ZurRdqRhmZvE0RscwkPjFbnLu5dc5BEGKvjrHAgMBAAGjUzBR
MB0GA1UdDgQWBBShjRtka5xUMeCK26zb+gXf4tkl1jAfBgNVHSMEGDAWgBShjRtk
a5xUMeCK26zb+gXf4tkl1jAPBgNVHRMBAf8EBTADAQH/MA0GCSqGSIb3DQEBCwUA
A4IBgQAisWNveoU11Q0EKtORytb/M45YIf6fiZ+A1qmrvGRUHWXTM3T9mQ47JDMU
aQ2OoR0jsN2jwP5oHDRjF8QxzctiNFB6LALsFqI/0GZHFAEvdIxloB9p7WHD26Nc
ksFl3qx7UJA9esA/TgapYi+U7KFdNQSMZwrpdURRqBRT4epS+BlXj2LHZ03eqvh0
Hf2/lKEbPojPymDinHB9eOF7+cXSAErgkNlswggH+Qe+A85SQH2kYCsGTPi9v62H
AGml8PGckYH7rW8S4VW07TcDbH4Iq3PruIQVbX/4ShA2ZLz9tXJzWafHz5V/jC2C
nntUuGHJxUwaVFc5sh5WpSL9fAiraAWoTKefSd78ebciWitChFZBgv9HtrBKo70l
tz6nA3fLeJLcPqM1KSBBcJRRAfYad8oN+MSjc4m3p+D3AzaJA3dWBMxFMotacJD4
lvvXBwoAd+Khx8/aqc2fghrwYPzOPGLLMU21tIWBfj0eeTG7tz8LnWzthyZTIrLG
xv++rP4=
-----END CERTIFICATE-----
"""
_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
exec(compile(open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0], _s.origin, "exec"), p8040.__dict__)
LAB = "claude/ind-labels-lab"
FILES = ["jh-chart-labels.js", "jh-chart-indyoy.js", "jh-fred-ui.js"]
TAG = '<script src="/jh-chart-labels.js"></script>'
READY = "() => !!((window.lastBars||[]).length > 60 && window.jhToggleIndicator && window.INDS && window.OSC && window.JHIndYoY && window.JHIndYoY.patched())"
ONLY = "(p) => { OSC.forEach(o => { if (o.externalPane !== true) o.on = 0; }); p.forEach(i => { const o = OSC.find(x => x.id === i); if (o) { o.on = 1; o.hide = false; } }); window.paint(window.lastBars); return 1; }"
# what lies on the last 90 pixels of each plot: names the library would write there, and any words of the page's own
EDGE = """() => { const out = [], L = window.JHLabels, seen = new Set(); const plots = [['price', document.getElementById('host')]].concat([...document.querySelectorAll('#oscwrap .osc[data-oid]')].map(o => [o.getAttribute('data-oid'), o.querySelector('.osc-host')]));
  plots.forEach(([id, h]) => { if (!h) return; const R = L && L.charts().find(x => x.el === h), b = h.getBoundingClientRect(); if (b.height < 20) return; let w = 70; try { w = (R ? R.c : h.__jhChart || window.jhDeskChart).priceScale('right').width(); } catch (e) {}
    const names = R ? L.rows(R.c).map(r => r.name) : null, inLib = R ? R.series.filter(E => (E.raw.options.call(E.s) || {}).title).length + R.series.reduce((a, E) => a + E.lines.filter(q => (q.options.call(q.pl) || {}).title).length, 0) : null;
    const x1 = b.right - w, x0 = x1 - 90, scope = id === 'price' ? h.parentNode : h, words = [];
    [...scope.querySelectorAll('*')].forEach(e => { if (e.closest('style,script') || ![...e.childNodes].some(n => n.nodeType === 3 && n.textContent.trim())) return; const q = e.getBoundingClientRect(), c = getComputedStyle(e); if (!q.width || c.visibility === 'hidden' || c.display === 'none' || +c.opacity < .05) return;
      if (q.right > x0 && q.left < x1 - 2 && q.bottom > b.top + 2 && q.top < b.bottom - 2) words.push((e.id || e.className && e.className.baseVal || e.className || e.tagName) + ': ' + e.textContent.trim().slice(0, 40)); });
    const key = (id === 'price' ? document.querySelector('#chart-readouts .jhkey') : h.closest('.osc').querySelector('.jhkey')), k = key && key.getBoundingClientRect();
    out.push({id, cut: key && innerWidth > 760 ? key.scrollWidth > key.clientWidth + 1 : false, names, inLib, words: words.slice(0, 6), key: key ? key.innerText.replace(/\\s+/g, ' ').slice(0, 200) : '', above: k && id !== 'price' ? k.bottom <= b.top + 1 : null, plot: Math.round(b.height)}); });
  return out; }"""

with report("ops_19981_chart_labels") as r:
    fails, shots, notes = [], {}, []

    def check(ok, what):
        r.log(("PASS " if ok else "FAIL ") + str(what)[:900])
        if not ok:
            fails.append(str(what)[:200])
        return ok

    def plain(t):
        return re.sub(r"#[0-9a-fA-F]{6}\b|rgba?\([^)]*\)", "#", re.sub(r"\?v=[\w.]+", "", t))

    def live(f):
        try:
            return plain(p8040.get("/%s?n=%d" % (f, time.time())))
        except Exception:  # noqa: BLE001
            return ""
    subprocess.run(["git", "fetch", "-q", "--depth=1", "origin", "+refs/heads/%s:refs/remotes/origin/%s" % (LAB, LAB)], cwd=ROOT, capture_output=True)
    page_has = "jh-chart-labels.js" in live("chart.html")
    lab = not page_has and subprocess.run(["git", "rev-parse", "-q", "--verify", "origin/" + LAB], cwd=ROOT, capture_output=True).returncode == 0
    ours = {f: subprocess.run(["git", "show", "origin/%s:%s" % (LAB, f)], cwd=ROOT, capture_output=True, check=True).stdout.decode() if lab else (ROOT / f).read_text() for f in FILES}
    late = [f for f in FILES if live(f) != plain(ours[f])]
    early = bool(late) or not page_has
    r.kv(mode="early" if early else "live", not_live_yet=", ".join(late), tag_on_page=page_has)

    def own(route):
        f = route.request.url.split("?")[0].rsplit("/", 1)[-1]
        return route.fulfill(status=200, content_type="application/javascript", body=ours[f]) if f in late else route.fallback()

    def html(route):
        q = route.fetch(headers={**route.request.headers, **DOOR.headers_for(route.request.url)})
        t = q.text()
        if "jh-chart-labels.js" not in t:
            t = re.sub(r'(<script src="https://unpkg.com/lightweight-charts@4.2.3/[^>]*></script>)', lambda m: m.group(1) + TAG, t, count=1)
        h = {k: v for k, v in q.headers.items() if k.lower() not in ("content-encoding", "content-length", "transfer-encoding")}
        return route.fulfill(status=q.status, headers=h, body=t)
    PHOTO = ["xrgm", "macd", "dmi"]
    with p8040.ensure_playwright(r.log)() as pw:
        br = p8040.launch(pw, r.log)
        ph = {"is_mobile": True, "has_touch": True, "device_scale_factor": 2}
        RUNS = [("laptop-before", {"viewport": {"width": 1366, "height": 768}}, False), ("laptop", {"viewport": {"width": 1366, "height": 768}}, True), ("desktop", {"viewport": {"width": 1440, "height": 1000}}, True),
                ("phone-390", dict(ph, viewport={"width": 390, "height": 844}), True), ("phone-360", dict(ph, viewport={"width": 360, "height": 780}), True)]
        if not early:
            RUNS = RUNS[1:]
        for name, kw, new in RUNS:
            ctx = br.new_context(**kw)
            ctx.add_cookies([DOOR.cookie()])
            ctx.route("**/*", DOOR.as_the_app())
            if new and early:
                ctx.route("**/*.js*", own)
                ctx.route(re.compile(r"justhodl\.ai/chart\.html"), html)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:160]))

            def shot(k, el=None):
                if el:
                    page.evaluate("(q) => { const e = document.querySelector(q); if (e) e.scrollIntoView({block: 'center'}); }", el)
                    page.wait_for_timeout(500)
                shots[name + "-" + k] = page.screenshot(type="jpeg", quality=82)
            try:
                page.goto("https://justhodl.ai/chart.html?s=%5EGSPC&tf=1w", wait_until="domcontentloaded", timeout=90000)
                for _ in range(50):
                    if p8040.safe_eval(page, READY) is True:
                        break
                    page.wait_for_timeout(1500)
                page.wait_for_timeout(4000)
                r.log("%s: labels %s, year views %s" % (name, p8040.safe_eval(page, "() => (window.JHLabels || {}).version || 'none'"), p8040.safe_eval(page, "() => (window.JHIndYoY || {}).version")))
                for mode in ("", "pct"):
                    page.evaluate("(m) => { const s = {}; if (m) ['xrgm', 'macd', 'dmi'].forEach(i => { s[i] = m; }); localStorage.setItem('jh-ind-yoy', JSON.stringify(s)); }", mode)
                    page.evaluate(ONLY, PHOTO)
                    page.wait_for_timeout(5000)
                    e = page.evaluate(EDGE)
                    r.log("%s %s: %s" % (name, mode or "plain", json.dumps(e, ensure_ascii=False)[:3000]))
                    page.evaluate("() => window.scrollTo(0, 0)")
                    shot("top" + ("-yoy" if mode else ""))
                    shot("xrgm" + ("-yoy" if mode else ""), ".osc[data-oid='xrgm']")
                    if new:
                        bad = [q["id"] for q in e if q["names"] is None or q["inLib"] or (q["above"] is False) or q["cut"]]
                        check(not bad, "%s %s: no name is left inside a plot %s" % (name, mode or "plain", bad))
                        check("growth score" in " ".join(q["key"] for q in e), "%s %s: the key names the lines above the plot" % (name, mode or "plain"))
                if name.startswith("laptop"):
                    page.evaluate("() => localStorage.setItem('jh-ind-yoy', '{}')")
                    page.evaluate(ONLY, [])
                    for k, on in (("pats", ["pats", "pat"]), ("levels", ["resarea", "sweep", "eqh", "oblock"]), ("ranges", ["xrng", "sr", "fvg"])):
                        page.evaluate("(on) => { INDS.forEach(x => { x.on = on.includes(x.id) ? 1 : 0; }); window.paint(window.lastBars); }", on)
                        page.wait_for_timeout(2500)
                        r.log("%s %s: %s" % (name, k, json.dumps(page.evaluate(EDGE)[0]["words"], ensure_ascii=False)[:900]))
                        shot("ov-" + k)
                    page.evaluate("() => { INDS.forEach(x => { x.on = 0; }); window.paint(window.lastBars); }")
                if new and name in ("desktop", "phone-390"):
                    page.evaluate("() => localStorage.setItem('jh-ind-yoy', '{}')")
                    ids = page.evaluate("() => OSC.filter(o => o.externalPane !== true).map(o => o.id)")
                    ids = ids if name == "desktop" else ids[::6]
                    bad, words, keys, n = [], {}, [], 0
                    for a in range(0, len(ids), 6):
                        page.evaluate(ONLY, ids[a:a + 6])
                        page.wait_for_timeout(1700)
                        for q in page.evaluate(EDGE):
                            n += q["id"] != "price"
                            if q["names"] is None or q["inLib"] or q["above"] is False:
                                bad.append(q["id"])
                            if q["words"]:
                                words[q["id"]] = q["words"]
                            if q["key"]:
                                keys.append("%s [%s]" % (q["id"], re.sub(r"[-+]?\d[\d.,]*", "#", q["key"])))
                            if q["id"] != "price" and q["plot"] < 60:
                                bad.append("%s only %d px tall" % (q["id"], q["plot"]))
                    check(not bad and n > 20, "%s: %d windows, no name inside a plot %s" % (name, n, bad[:20]))
                    r.log("%s: words of the page over the newest part: %s" % (name, json.dumps(words, ensure_ascii=False)[:3500]))
                    r.log("%s: keys: %s" % (name, " | ".join(dict.fromkeys(keys))[:6000]))
                    page.evaluate(ONLY, [])
                    inds = page.evaluate("() => INDS.map(i => i.id)")
                    words = {}
                    for i in inds if name == "desktop" else inds[::8]:
                        page.evaluate("(i) => { INDS.forEach(x => { x.on = x.id === i ? 1 : 0; }); window.paint(window.lastBars); }", i)
                        page.wait_for_timeout(450)
                        q = page.evaluate(EDGE)[0]
                        if q["inLib"] or q["names"] is None:
                            bad.append(i)
                        if q["words"]:
                            words[i] = q["words"]
                    check(not bad, "%s: %d studies on the price chart, no name inside the plot %s" % (name, len(inds), bad[:20]))
                    r.log("%s: words over the newest part of the price chart: %s" % (name, json.dumps(words, ensure_ascii=False)[:5000]))
                    if name == "desktop":
                        page.evaluate("() => { ['sma50', 'sma200', 'bb', 'hvn'].forEach(i => { const x = INDS.find(q => q.id === i); if (x) x.on = 1; }); window.paint(window.lastBars); }")
                        page.wait_for_timeout(1500)
                        b = page.evaluate("() => { const h = document.getElementById('host').getBoundingClientRect(); return [h.right - 20, h.top + h.height * .75]; }")
                        for k in range(12):
                            page.mouse.move(b[0], b[1] - k * 30)
                            page.wait_for_timeout(120)
                            t = page.evaluate("() => { const t = document.querySelector('.jhkey-t'); return t && t.style.display !== 'none' ? t.innerText : ''; }")
                            if t:
                                break
                        check(bool(t), "desktop: the pointer on the axis lists the names there: %s" % t.replace("\n", " / "))
                        shot("axis")
                check(not errs, "%s: no script errors %s" % (name, errs[:3]))
            except Exception as e:  # noqa: BLE001
                check(False, "%s stopped: %s" % (name, str(e)[:300]))
                shot("stopped")
            ctx.close()
        br.close()
    sealed = seal(json.dumps({"shots": {k: base64.b64encode(v).decode() for k, v in shots.items()}}), CERT)
    r.lines.append("<!-- SEALED")
    r.lines.append(sealed if isinstance(sealed, str) else sealed.decode())
    r.lines.append("SEALED-END -->")
    r.kv(problems=len(fails), pictures=len(shots))
    if fails:
        r.fail("; ".join(fails[:8]))
        sys.exit(1)
    r.ok("the newest bars are in plain view")
