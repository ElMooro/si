#!/usr/bin/env python3
"""ops 20301 - The crisis alarm proven live (Khalid, Jan 2 02:17 UTC: "flash red crisis and to suggest to go all inncash immediately"): the page at 1440 and
390 pixels through the sign-in door, every chip pressed, the red day of 2008 replayed, and the strip on the home page and the pages that suggest buys."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import gzip
import importlib.util
import json
import os
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
NAME, BASE = "ops_20301_crisis_alarm_live", "https://justhodl.ai"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
PAGES = ["/", "/best-trades.html", "/asset-picker.html", "/buy-check.html", "/opportunity-finder.html", "/khalid.html", "/leaders.html", "/whats-hot.html", "/fallen-giants.html", "/portfolio-builder.html", "/theme-heat.html", "/fortress.html",
         "/wyckoff-desk.html", "/decisions.html", "/launcher.html", "/signals.html", "/regime.html", "/combined-score.html", "/risk-reward.html", "/today.html", "/sell.html", "/symbol.html?s=AAPL", "/valuations.html"]
STRIP = """() => { const e = document.getElementById('jh-crisis-alarm') || document.getElementById('ca-main'); if (!e) return null; e.scrollIntoView({block: 'center'}); const b = e.getBoundingClientRect(), over = [];
  for (const fx of [.1, .5, .9]) for (const fy of [.25, .75]) { const t = document.elementFromPoint(b.left + b.width * fx, b.top + b.height * fy); if (t && t !== e && !e.contains(t)) over.push(String(t.id || t.className || t.tagName).slice(0, 40)); }
  const r = {level: e.dataset.level, text: e.textContent.slice(0, 330), chips: e.querySelectorAll('.ca-chip').length, anim: getComputedStyle(e).animationName, pos: getComputedStyle(e).position, w: Math.round(b.width), h: Math.round(b.height), over,
    y: Math.round(b.top + scrollY), side: document.documentElement.scrollWidth - document.documentElement.clientWidth}; scrollTo(0, 0); return r; }"""
STATE = """() => { const n = s => document.querySelectorAll(s).length; return {ready: document.documentElement.getAttribute('data-ca-ready'), day: document.documentElement.getAttribute('data-ca-day'), charts: n('svg.ch path'), crises: n('#ca-crises tbody tr'),
  levels: n('#ca-levels tbody tr'), first: ((document.querySelector('#ca-levels tbody th') || {}).textContent || '').slice(0, 7), others: n('#ca-others tbody tr'), bad: (document.querySelector('main').innerText.match(/undefined|NaN|\\bnull\\b|\\[object/g) || []).length,
  clip: [...document.querySelectorAll('svg.ch')].map(s => { const b = s.getBoundingClientRect(); return [...s.querySelectorAll('text')].filter(x => { const c = x.getBoundingClientRect(); return c.right > b.right + 1 || c.left < b.left - 1; }).length; })}; }"""


def main():
    from ops_report import report
    import door_browser as D
    import boto3
    fails, pics = [], Path(os.environ.get("JH_PICS") or "/tmp/ca-pics")
    pics.mkdir(parents=True, exist_ok=True)
    with report(NAME) as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:1200])
            if not ok:
                fails.append(t)
            return ok
        import jh_pass  # noqa: F401

        def text(name):
            with urllib.request.urlopen(urllib.request.Request("%s/%s?n=%d" % (BASE, name, time.time()), headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=60) as z:
                return z.read().decode("utf-8", "replace")
        want, live = {n: (ROOT / n).read_text(encoding="utf-8").split("*/", 1)[1].strip() for n in ("jh-crisis-alarm.js", "jh-crisis-alarm-page.js")}, False
        for _ in range(40):
            try:
                live = all(w in text(n) for n, w in want.items())
            except Exception:  # noqa: BLE001
                live = False
            if live:
                break
            time.sleep(12)
        check(live, "justhodl.ai serves this version of the strip and the page's script")
        go, cats = text("jh-chart-bbgo.js"), text("jh-tool-cats.js")
        check(all('id: "%s"' % k in go for k in ("ALARM", "ALARMT", "ALARMR")) and '"t-alarm"' in cats, "the GO commands and the icon's file are live")
        raw = boto3.client("s3", region_name="us-east-1").get_object(Bucket="justhodl-dashboard-live", Key="data/crisis-alarm.json")["Body"].read()
        doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        check(doc["level"] in (0, 1, 2, 3), "the document: level %s since %s, made %s" % (doc["level"], doc["since"], doc["generated_at"]))
        spec = importlib.util.spec_from_file_location("a", next((ROOT / "aws/ops/STAGED").glob("ops_6846_*.py")))
        A = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(A)
        with A.ensure_playwright(r.log)() as p:
            A.launch(p, r.log).close()

        def look(job):
            label, vp, paths = job
            out = []
            with A.ensure_playwright(lambda *a: None)() as p:
                browser = A.launch(p, lambda *a: None)
                for path in paths:
                    ctx = browser.new_context(viewport=vp, user_agent=UA)
                    ctx.add_cookies([D.cookie()])
                    ctx.route("**/*", D.as_the_app())
                    page, errs = ctx.new_page(), []
                    page.on("pageerror", lambda e: errs.append(str(e)[:160]))
                    url = path + ("&" if "?" in path else "?") + "n=%d" % time.time()
                    if "#" in path:
                        url = path.split("#")[0] + "?n=%d#%s" % (time.time(), path.split("#")[1])
                    try:
                        page.goto(BASE + url, wait_until="domcontentloaded", timeout=60000)
                        mine = path.startswith("/crisis-alarm")
                        for _ in range(30):
                            page.wait_for_timeout(1000)
                            if page.evaluate("() => !!document.documentElement.getAttribute('data-ca-ready')" if mine else "() => !!document.getElementById('jh-crisis-alarm')"):
                                break
                        page.wait_for_timeout(1500 if mine else 3500)
                        x = {"path": path, "label": label, "strip": page.evaluate(STRIP), "errs": errs}
                        if "alarm=" not in path:
                            page.evaluate("() => document.documentElement.getAttribute('data-ca-day') === 'today' || 1")
                        if mine:
                            x["page"] = page.evaluate(STATE)
                            page.screenshot(path=str(pics / ("page-%s-%s.jpg" % (label, "2008" if "2008" in path else "today"))), type="jpeg", quality=80, full_page=True)
                            if "2008" not in path:
                                x["pressed"] = page.evaluate("""async () => { let n = 0; const nap = q => new Promise(z => setTimeout(z, q));
                                  for (const id of ['ca-days', 'ca-span', 'ca-view', 'ca-lvpick']) for (let i = 0; i < document.querySelectorAll('#' + id + ' button').length; i++) { document.querySelectorAll('#' + id + ' button')[i].click(); n++; await nap(id === 'ca-days' ? 900 : 120);
                                    if (document.querySelectorAll('svg.ch path').length < 4) return -n; }
                                  document.querySelector('#ca-days button').click(); await nap(900); return n; }""")
                                x["after"] = page.evaluate(STATE)
                        page.screenshot(path=str(pics / ("%s-%s.jpg" % (path.strip("/").split(".")[0] or "home", label) if "alarm=" not in path else "replay-%s-%s.jpg" % (path.strip("/").split(".")[0].split("?")[0] or "home", label))), type="jpeg", quality=82)
                    except Exception as e:  # noqa: BLE001
                        x = {"path": path, "label": label, "err": repr(e)[:200]}
                    out.append(x)
                    ctx.close()
                browser.close()
            return out
        d, ph = {"width": 1440, "height": 900}, {"width": 390, "height": 844}
        own = ["/crisis-alarm.html", "/crisis-alarm.html#r2008", "/?alarm=2008-09-15", "/best-trades.html?alarm=2008-09-15"]
        jobs = [("desktop", d, own), ("phone", ph, own)] + [(n, v, PAGES[i::2]) for n, v in (("desktop", d), ("phone", ph)) for i in (0, 1)]
        with ThreadPoolExecutor(3) as ex:
            rows = [x for g in ex.map(look, jobs) for x in g]
        for x in rows:
            s, red = x.get("strip"), "2008" in x["path"]
            r.log(json.dumps(x, ensure_ascii=False)[:900])
            lv = "3" if red else str(doc["level"])
            check(bool(s) and s["level"] == lv and s["chips"] >= 3 and not s["over"] and s["pos"] == "static" and s["side"] <= 1 and (s["anim"] == "jhCaRed") == (lv == "3") and (not red or ("This is not today" in s["text"] and "Go all in cash now" in s["text"])),
                  "%s %s: level %s, %s readings, nothing over it, %s" % (x["label"], x["path"], s and s["level"], s and s["chips"], "flashing red, marked as a replay" if red else "still"))
            if "page" in x:
                z = x["page"]
                check(z["ready"] == "1" and not z["bad"] and not x["errs"] and not any(z["clip"]) and z["charts"] >= 4 and z["crises"] == 10 and z["levels"] == 5 and z["first"] == "S&P 500" and z["others"] >= 5, "%s %s: the page is whole" % (x["label"], x["path"]))
            if "pressed" in x:
                check(x["pressed"] >= 17 and not x["after"]["bad"] and x["after"]["day"] == "today", "%s: %s chips pressed, all still whole" % (x["label"], x["pressed"]))
        r.kv(problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
