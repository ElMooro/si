"""ops 19505 - Hottest themes in a real browser: a press on several tiles (small ones too) opens the theme's winners and losers over the map, with
the money columns, and the Hottest stocks section works both ways (Khalid, 2026-12-30 16:38, 16:47 and 16:57 UTC). Desktop 1440x720, a phone of
390 and one of 360. Before the page is live it runs as a preview: this commit's page and scripts, inside this browser only. Writes nothing.
Pictures are sealed."""
from pathlib import Path
import base64
import importlib.util
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402
import door_browser as DOOR  # noqa: E402
from sealed_report import seal  # noqa: E402

CERT = """-----BEGIN CERTIFICATE-----
MIIEIzCCAougAwIBAgIUe1R6ATm81G5yGAHBV+VSvw+MH2MwDQYJKoZIhvcNAQEL
BQAwITEfMB0GA1UEAwwWb3BzLXNlYWxlZC10aGVtZS1tb3ZlczAeFw0yNjEyMzAx
NjQyMDZaFw0yNzAyMDgxNjQyMDZaMCExHzAdBgNVBAMMFm9wcy1zZWFsZWQtdGhl
bWUtbW92ZXMwggGiMA0GCSqGSIb3DQEBAQUAA4IBjwAwggGKAoIBgQDM3MUc5czs
u2pewOncb/iepVnBM37n8hJPG0aXSsZ1OE4rQGacvOanmH+EPUMkUFEizkHWTPd7
N11FDToTGapvR+APatrc0pd7FGSjAngDvMrsSZyfMwl7402O85s6JmN0kdZ97UBw
WUpdO1XHAUu4/ydmB2cdMCrvrPUWobbEVgVUM43Sg+v47XGHXS+0zYAcTMukbxTC
hzZOu80WbpO1f12KAXekeJDQ5+EGEGmStCgmkJMkYDo/2Ggj8OFCRj8U/TP8M0j1
T90UAex7Y+DENH8V3fts/bbdq6ThNPBEkWnmqBsKVdHlL5TqFXf8iNGGrTjDelsC
RnV6VaMRfDBonPF6pDlM/6sN2ZMWd14g+I9DTdhvJBep4zkrSTy7v2nATFk0CqCq
BvEI5wPWPEQHGagTKuUwRGF9RpiFFWC4VtkfSq7yeg8mmXYBDeZaYQRx5A6yRfSq
VDRJIKXXaDLZ+54hXnvshJkLMEH2XayQsz3dXtImTLGmyo08iflg9rkCAwEAAaNT
MFEwHQYDVR0OBBYEFEMWuWy35x3Mk0dxxTFH03UPKbheMB8GA1UdIwQYMBaAFEMW
uWy35x3Mk0dxxTFH03UPKbheMA8GA1UdEwEB/wQFMAMBAf8wDQYJKoZIhvcNAQEL
BQADggGBAFR0U5RgGgg6FNc4jVMCU+lQ+eoCxr3LRjA6tc8hr//bqZ0a6Ipk6kqA
8sSOyt56bNkWmuwz3yWz5sK1Hj6vhWteuGz2JPzHK6y/PfPdrpqTzgkPhNjEPabt
mEoh4PC6K0yLaLmDgyf8t21CkTDyEorUbHeVLLAPdVCCuBBtrKxBcIBBe2pY/K0Y
oPNiR68oYZtpY9VOVI86lBqrx0jV6Oo5os48741Rm9Jfh/4cbXNx+H6VhlLp1mcL
9cxgMWMfr0wBdLoPYIP5zGP7wZdfR1FRVXa/1J+iwYY/jcbYnJrzEbx/BYA+iZVN
3U5vVjUNhwwcA7pCKIAPaWEB7ig96G8SF8hOnvLdW/Wjw3Fg5rBPdsEFgkZ5ndhU
M9duF20SeI33865U/qzaKWWlQZ+RUGPXrbL/a1weYLPDiHS8K1nh+/O8FeRwr4t9
NN6MYfN74iTHykEQ5g+RUmiB7jBnrj2HGraNCODq+1gdSUQDiafekxwhlWtoVo6L
TRzYRaqEng==
-----END CERTIFICATE-----
"""
_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
exec(compile(open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0], _s.origin, "exec"), p8040.__dict__)
safe_eval = p8040.safe_eval
MAP = """() => { const cells = [...document.querySelectorAll('#th-map .th-cell')], lg = document.querySelector('.th-legend span');
  return {y: scrollY, n: cells.length, cut: cells.filter(c => { const b = c.querySelector('b'); return b && (b.scrollWidth > b.clientWidth + 1 || b.scrollHeight > b.clientHeight + 2 || b.getBoundingClientRect().bottom > c.getBoundingClientRect().bottom + 1); }).map(c => c.textContent),
    bare: cells.filter(c => !c.querySelector('b')).length, key: getComputedStyle(lg).backgroundImage, small: cells.map(c => { const b = c.getBoundingClientRect(); return [c.dataset.key, Math.round(b.width * b.height)]; }).sort((a, b) => a[1] - b[1]).slice(0, 3).map(x => x[0])}; }"""
POP = """() => { const p = document.querySelector('.thm-pop'); if (!p) return null; const b = p.getBoundingClientRect(), T = [...p.querySelectorAll('table')];
  const top = document.elementFromPoint(b.left + b.width / 2, b.top + 20);
  return {title: p.querySelector('.thm-title').textContent, l: Math.round(b.left), r: Math.round(b.right), t: Math.round(b.top), b: Math.round(b.bottom), vw: innerWidth, vh: innerHeight, y: scrollY, front: !!(top && p.contains(top)),
    over: document.documentElement.scrollWidth - innerWidth, asof: (p.querySelector('.thm-asof') || {}).textContent, heads: [...p.querySelectorAll('.thm-h')].map(x => x.textContent), first: T.map(t => t.querySelector('tbody tr td').textContent),
    tables: T.map(t => [...t.querySelectorAll('tbody tr')].slice(0, 12).map(r => [...r.children].map(c => c.innerText.replace(/\\s+/g, ' ')))), wide: T.map(t => t.scrollWidth - t.parentNode.clientWidth), bad: /NaN|undefined|null|Infinity/.test(p.innerText)}; }"""
HOT = """() => { const h = document.getElementById('th-hot'), T = [...h.querySelectorAll('table')]; return {heads: [...h.querySelectorAll('.thm-h')].map(x => x.textContent), first: T.map(t => t.querySelector('tbody tr').innerText.replace(/\\s+/g, ' ').slice(0, 90)),
    rows: T.map(t => t.querySelectorAll('tbody tr').length), test: (h.querySelector('.thm-v') || {}).innerText, bad: /NaN|undefined|null|Infinity/.test(h.innerText), tags: h.querySelectorAll('.thm-tag').length, lone: (h.innerText.match(/no theme here/g) || []).length,
    over: document.documentElement.scrollWidth - innerWidth, num: (document.querySelector('#s-hot .jh-secbadge') || {}).textContent, text: T.map(t => [...t.querySelectorAll('tbody tr')].slice(0, 14).map(r => r.innerText.replace(/\\s+/g, ' ')))}; }"""

with report("ops_19505_theme_moves_page") as r:
    fails, shots, notes = [], {}, []

    def check(ok, what):
        r.log(("PASS " if ok else "FAIL ") + str(what)[:500])
        if not ok:
            fails.append(str(what)[:200])
        return ok
    live = "jh-thm" in (p8040.get("/jh-theme-moves.js?n=%d" % time.time()) or "")
    r.kv(mode="live" if live else "preview")
    FILES = {"theme-heat.html": "text/html; charset=utf-8", "jh-theme-heat.js": "application/javascript", "jh-theme-moves.js": "application/javascript"}

    def own(route):
        n = route.request.url.split("?")[0].rsplit("/", 1)[1]
        return route.fulfill(status=200, content_type=FILES[n], body=(ROOT / n).read_text())
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, w, h in (("desktop", 1440, 720), ("phone-390", 390, 844), ("phone-360", 360, 740)):
            phone = w < 640
            kw = {"viewport": {"width": w, "height": h}}
            if phone:
                kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
            ctx = br.new_context(**kw)
            ctx.add_cookies([DOOR.cookie()])
            ctx.route("**/*", DOOR.as_the_app())
            if not live:
                ctx.route(re.compile(r"justhodl\.ai/(theme-heat\.html|jh-theme-heat\.js|jh-theme-moves\.js)"), own)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:200]))
            press = (lambda q: page.tap(q, timeout=8000)) if phone else (lambda q: page.click(q, timeout=8000))

            def shot(n, q=72):
                shots[name + "-" + n] = page.screenshot(type="jpeg", quality=q)
            try:
                page.goto("https://justhodl.ai/theme-heat.html?n=%d" % time.time(), wait_until="domcontentloaded", timeout=90000)
                for _ in range(60):
                    if safe_eval(page, "() => document.body.getAttribute('data-th-ready') && document.body.getAttribute('data-thm-ready')"):
                        break
                    page.wait_for_timeout(1000)
                page.wait_for_timeout(2500)
                safe_eval(page, "() => { document.getElementById('s-map').scrollIntoView({block: 'start'}); return 1; }")
                page.wait_for_timeout(1200)
                m = safe_eval(page, MAP)
                notes.append([name, "map", m])
                check(m["n"] >= 40 and not m["cut"] and not m["bare"], "%s: all %d tiles carry their whole name (cut: %s, without: %s)" % (name, m["n"], m["cut"], m["bare"]))
                check("rgb(22, 163, 74)" in m["key"] and "rgb(185, 28, 28)" in m["key"], "%s: the colour key has the tiles' colours %s" % (name, m["key"][:90]))
                shot("map")
                for k in ["retail", "semis"] + m["small"]:
                    y0 = safe_eval(page, "() => scrollY")
                    cell = "#th-map .th-cell[data-key='%s']" % k
                    page.locator(cell).scroll_into_view_if_needed()
                    y0 = safe_eval(page, "() => scrollY")
                    press(cell)
                    page.wait_for_timeout(1500)          # long enough for the site's own table helpers to have had their turn
                    p = safe_eval(page, POP)
                    notes.append([name, k, p])
                    if not check(bool(p) and p["front"] and p["l"] >= 0 and p["r"] <= p["vw"] + 1 and p["t"] >= 0 and p["b"] <= p["vh"] + 1 and p["y"] == y0 and not p["bad"], "%s: a press on %s opens it where he looks: %s" % (name, k, p and [p["title"], p["heads"], p["asof"]])):
                        shot("failed-" + k)
                        continue
                    check(all(x == "S&P 500" for x in p["first"]) and p["over"] <= 1, "%s %s: S&P 500 on top of each of %d lists" % (name, k, len(p["first"])))
                    if not phone:
                        check(all(x <= 1 for x in p["wide"]), "%s %s: the tables fit %s" % (name, k, p["wide"]))
                    val = lambda x: float(x.replace("\u2212", "-").replace("%", "").replace(",", "").replace("+", ""))  # noqa: E731
                    win = [val(x[3]) for t, hd in zip(p["tables"], p["heads"]) if "winners" in hd for x in t[1:]]
                    lose = [val(x[3]) for t, hd in zip(p["tables"], p["heads"]) if "losers" in hd and len(p["tables"]) == len(p["heads"]) for x in t[1:]]          # no losers: no list
                    check(win == sorted(win, reverse=True) and lose == sorted(lose) and not safe_eval(page, "() => /Leaders first/.test(document.querySelector('.thm-pop').innerText)"), "%s %s: biggest first and nothing reorders it: winners %s losers %s" % (name, k, win[:3], lose[:3]))
                    shot("press-" + k)
                    if k == "retail":
                        for ww in ("d", "w", "q", "y"):
                            press(".thm-pop .thm-chips [data-thm-win='%s']" % ww)
                            page.wait_for_timeout(250)
                            q = safe_eval(page, POP)
                            notes.append([name, k + " " + ww, q])
                            i = "dwmqy".index(ww) + 1
                            page.wait_for_timeout(600)
                            q = safe_eval(page, POP)

                            def f(x):
                                x = x.replace("\u2212", "-").replace("%", "").replace(",", "").replace("+", "")
                                return float(x) if re.match(r"^-?[0-9.]+$", x) else None
                            up = [f(x[i]) for x in q["tables"][0][1:]]
                            down = [f(x[i]) for x in q["tables"][1][1:]]
                            check(up == sorted(up, reverse=True) and min(up) > 0 and down == sorted(down) and max(down) < 0, "%s %s %s: winners %s losers %s" % (name, k, ww, up[:3], down[:3]))
                        press(".thm-pop [data-thm-basis='money']")
                        page.wait_for_timeout(300)
                        press(".thm-pop .thm-chips [data-thm-win='m']")
                        page.wait_for_timeout(300)
                        q = safe_eval(page, POP)
                        notes.append([name, k + " money", q])
                        check("Most money coming in" in q["heads"][0], "%s: ranked by money %s" % (name, q["tables"][0][1] if q["tables"] else None))
                        shot("money-" + k)
                        press(".thm-pop [data-thm-basis='price']")
                        press(".thm-pop [data-thm-all='1']")
                        page.wait_for_timeout(300)
                        safe_eval(page, "() => { const b = document.querySelector('.thm-body'); b.scrollTop = b.scrollHeight; return 1; }")
                        page.wait_for_timeout(300)
                        q = safe_eval(page, POP)
                        check(len(q["tables"]) == 4, "%s: all its stocks on request" % name)
                        shot("all-" + k)
                    if k == "semis":
                        page.keyboard.press("Escape")
                    else:
                        press(".thm-pop [data-thm-close]")
                    page.wait_for_timeout(250)
                    check(safe_eval(page, POP) is None, "%s %s: it closes" % (name, k))
                # still there: section 4 filled by the press, and the way to it
                press("#th-map .th-cell[data-key='semis']")
                page.wait_for_timeout(400)
                press(".thm-pop [data-thm-story]")
                page.wait_for_timeout(2500)
                s4 = safe_eval(page, "() => { const t = document.getElementById('th-d-title'); return {t: t.textContent, top: Math.round(t.getBoundingClientRect().top), funds: document.querySelectorAll('#th-d-etfs tbody tr').length, stocks: document.querySelectorAll('#th-d-stocks tbody tr').length, moves: document.querySelectorAll('#th-d-moves table').length, chart: document.querySelectorAll('#th-d-chart canvas').length}; }")
                check("Semi" in s4["t"] and -80 < s4["top"] < 400 and s4["funds"] > 1 and s4["stocks"] > 3 and s4["moves"] == 3 and s4["chart"] == 1, "%s: what a press opened before is one press away %s" % (name, s4))
                shot("section4")
                safe_eval(page, "() => { document.getElementById('s-hot').scrollIntoView({block: 'start'}); return 1; }")
                page.wait_for_timeout(1500)
                hh = safe_eval(page, HOT)
                notes.append([name, "hot", hh])
                check(len(hh["heads"]) == 3 and not hh["bad"] and all("S&P 500" in x for x in hh["first"]) and hh["over"] <= 1 and hh["tags"] > 5, "%s: hottest stocks both ways %s, badge %s, page over by %s" % (name, hh["rows"], hh["num"], hh["over"]))
                check("Hot is not a reason to buy" in (hh["test"] or ""), "%s: what the test found: %s" % (name, (hh["test"] or "")[:400]))
                shot("hot-1")
                for n, i in (("hot-2", 1), ("hot-3", 2)):
                    safe_eval(page, "(i) => { document.querySelectorAll('#th-hot .thm-h')[i].scrollIntoView({block: 'start'}); return 1; }", i)
                    page.wait_for_timeout(900)
                    shot(n)
                safe_eval(page, "() => { document.querySelector('#th-hot .thm-tag').scrollIntoView({block: 'center'}); return 1; }")
                page.wait_for_timeout(500)
                press("#th-hot .thm-tag")
                page.wait_for_timeout(600)
                p = safe_eval(page, POP)
                check(bool(p) and p["front"], "%s: a theme beside a hot stock opens its winners and losers (%s)" % (name, p and p["title"]))
                press(".thm-pop tbody tr[data-sym]")
                page.wait_for_timeout(2500)
                check("/chart" in page.url and re.search(r"(symbol|s)=[A-Z.]+", page.url), "%s: a row opens its chart %s" % (name, page.url[-40:]))
                check(not errs, "%s: no script errors %s" % (name, errs[:3]))
            except Exception as e:  # noqa: BLE001
                check(False, "%s: stopped: %s" % (name, str(e)[:300]))
                try:
                    shot("stopped")
                except Exception:  # noqa: BLE001
                    pass
            ctx.close()
        br.close()
    r.lines.append("<!-- SEALED")
    r.lines.append(seal(json.dumps({"notes": notes, "shots": {k: base64.b64encode(v).decode() for k, v in shots.items()}}), CERT))
    r.lines.append("SEALED-END -->")
    if fails:
        r.fail("%d checks failed" % len(fails))
    else:
        r.ok("every check passed")
