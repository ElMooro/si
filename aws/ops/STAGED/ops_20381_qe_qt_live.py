#!/usr/bin/env python3
"""ops 20381 - QE and QT proven live (Khalid, Jan 2 02:56 UTC: "I want you to build an engine and page that tracks only QE and QT"): the page at 1440 and 390
pixels through the sign-in door, every chip pressed, the line on the liquidity pages, the GO codes and the icon's file."""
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
NAME, BASE = "ops_20381_qe_qt_live", "https://justhodl.ai"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
STATE = """() => { const w = document.querySelector('.wrap'), n = s => document.querySelectorAll(s).length, clip = [];
  document.querySelectorAll('svg.qq-svg').forEach(s => { const b = s.getBoundingClientRect(); s.querySelectorAll('text').forEach(x => { const c = x.getBoundingClientRect(); if (c.right > b.right + 1 || c.left < b.left - 1) clip.push(s.id + ':' + x.textContent); }); });
  const over = []; for (const i of ['qq-own', 'qq-step', 'qq-y', 'qq-w']) { const s = document.getElementById(i); s.scrollIntoView({block: 'end'}); const b = s.getBoundingClientRect();
    for (const fx of [.9, .96, .985]) for (const fy of [.35, .6, .85]) { const t = document.elementFromPoint(b.left + b.width * fx, b.top + b.height * fy); if (t && !s.contains(t) && t.textContent.trim() !== 'WL') over.push(i + ':' + String(t.id || t.className || t.tagName).slice(0, 30)); } } scrollTo(0, 0);
  return {ready: document.documentElement.getAttribute('data-qq-ready'), head: document.getElementById('qq-head').textContent, side: document.documentElement.scrollWidth - document.documentElement.clientWidth, clip: clip.slice(0, 5), over: over.slice(0, 5),
    bad: w.innerText.match(/undefined|NaN|\\bnull\\b|\\[object|Infinity/g), lines: ['qq-own', 'qq-y', 'qq-w'].map(i => n('#' + i + ' path')), bars: n('#qq-step rect'), lit: n('#qq-y rect'), prog: n('#qq-prog tbody tr'), signs: n('#qq-signs tbody tr'),
    dumps: n('#qq-dumps tbody tr'), crises: n('#qq-crises tbody tr'), world: n('#qq-world tbody tr'), step: (document.querySelector('.qq-step.on b') || {}).textContent, first: (document.querySelector('#qq-signs tbody th') || {}).textContent}; }"""


def main():
    from ops_report import report
    import door_browser as D
    import boto3
    fails, pics = [], Path(os.environ.get("JH_PICS") or "/tmp/qq-pics")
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
        want, live = {n: (ROOT / n).read_text(encoding="utf-8").split("*/", 1)[1].strip() for n in ("jh-qe-qt.js", "jh-qe-note.js")}, False
        for _ in range(40):
            try:
                live = all(w in text(n) for n, w in want.items())
            except Exception:  # noqa: BLE001
                live = False
            if live:
                break
            time.sleep(12)
        check(live, "justhodl.ai serves this version of the page and of the line on the liquidity pages")
        go, cats = text("jh-chart-bbgo.js"), text("jh-tool-cats.js")
        check(all('id: "%s"' % k in go for k in ("QEQT", "QENEXT", "QEPROG", "QTNEXT")) and '"t-qe"' in cats, "the GO commands and the icon's file are live")
        raw = boto3.client("s3", region_name="us-east-1").get_object(Bucket="justhodl-dashboard-live", Key="data/qe-qt.json")["Body"].read()
        doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        spec = importlib.util.spec_from_file_location("a", next((ROOT / "aws/ops/STAGED").glob("ops_6846_*.py")))
        A = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(A)
        with A.ensure_playwright(r.log)() as p:
            A.launch(p, r.log).close()

        def look(job):
            label, vp, paths, out = (*job, [])
            with A.ensure_playwright(lambda *a: None)() as p:
                browser = A.launch(p, lambda *a: None)
                for path in paths:
                    ctx = browser.new_context(viewport=vp, user_agent=UA, is_mobile=vp["width"] < 500, has_touch=vp["width"] < 500, device_scale_factor=2 if vp["width"] < 500 else 1)
                    ctx.add_cookies([D.cookie()])
                    ctx.route("**/*", D.as_the_app())
                    page, errs, mine = ctx.new_page(), [], path == "qe-qt.html"
                    page.on("pageerror", lambda e: errs.append(str(e)[:160]))
                    x = {"path": path, "label": label, "errs": errs}
                    try:
                        page.goto("%s/%s?n=%d" % (BASE, path, time.time()), wait_until="domcontentloaded", timeout=60000)
                        for _ in range(40):
                            page.wait_for_timeout(1000)
                            if page.evaluate("() => !!document.documentElement.getAttribute('data-qq-ready')" if mine else "() => !!document.querySelector('[data-qe-note] a[href^=\"/qe-qt\"]')"):
                                break
                        page.wait_for_timeout(1500)
                        if mine:
                            x["page"] = page.evaluate(STATE)
                            page.screenshot(path=str(pics / ("page-%s.jpg" % label.replace(" ", "-"))), type="jpeg", quality=82, full_page=True)
                            for s in ("s-now", "s-hist", "s-next"):
                                page.evaluate("i => document.getElementById(i).scrollIntoView()", s)
                                page.wait_for_timeout(250)
                                page.screenshot(path=str(pics / ("%s-%s.png" % (s, label.replace(" ", "-")))))
                            x["pressed"] = page.evaluate("""async () => { let n = 0; const nap = q => new Promise(z => setTimeout(z, q));
                              for (const id of ['qq-kind', 'qq-view', 'qq-span', 'qq-span2', 'qq-groups', 'qq-w-view']) for (let i = 0; i < document.querySelectorAll('#' + id + ' button').length; i++) { document.querySelectorAll('#' + id + ' button')[i].click(); n++; await nap(60);
                                if (document.querySelectorAll('#qq-own path, #qq-y path, #qq-w path').length !== 3) return -n; } return n; }""")
                            x["after"] = page.evaluate(STATE)
                        else:
                            x["note"] = page.evaluate("() => { const e = document.querySelector('[data-qe-note] a[href^=\"/qe-qt\"]'); if (!e) return null; e.scrollIntoView({block: 'center'}); const b = e.getBoundingClientRect(), t = document.elementFromPoint(b.left + b.width / 2, b.top + b.height / 2); return {text: e.textContent, seen: !!t && e.contains(t), side: document.documentElement.scrollWidth - document.documentElement.clientWidth, w: Math.round(b.width)}; }")
                            page.screenshot(path=str(pics / ("%s-%s.jpg" % (path.split(".")[0], label))), type="jpeg", quality=80)
                    except Exception as e:  # noqa: BLE001
                        x["err"] = repr(e)[:200]
                    out.append(x)
                    ctx.close()
                browser.close()
            return out
        d, ph = {"width": 1440, "height": 900}, {"width": 390, "height": 844}
        with ThreadPoolExecutor(4) as ex:
            rows = [x for g in ex.map(look, [("desktop", d, ["qe-qt.html"]), ("phone", ph, ["qe-qt.html"]), ("phone app", {"width": 384, "height": 720}, ["qe-qt.html"]), ("desktop", d, ["liquidity.html", "fed-buying.html"]), ("phone", ph, ["liquidity.html", "fed-buying.html"])]) for x in g]
        for x in rows:
            r.log(json.dumps(x, ensure_ascii=False)[:1100])
            z, a, n = x.get("page"), x.get("after"), x.get("note")
            if x["path"] == "qe-qt.html":
                check(bool(z) and z["ready"] == "1" and doc["now"]["line"] in z["head"] and not z["bad"] and not z["clip"] and not z["over"] and z["side"] <= 1 and not x["errs"] and z["lines"] == [1, 1, 1] and z["bars"] > 40 and z["lit"] > 200 and z["prog"] >= 10 and z["signs"] == 24
                      and z["dumps"] >= 11 and z["crises"] >= 20 and z["world"] == 12 and (z["step"] or "").startswith(doc["next"]["name"]) and (z["first"] or "").startswith("30-year yield dumping hard"), "%s: the page is whole and says what the engine says" % x["label"])
                check((x.get("pressed") or 0) >= 26 and bool(a) and not a["bad"] and not a["clip"] and a["side"] <= 1 and not x["errs"], "%s: %s chips pressed, all still whole" % (x["label"], x.get("pressed")))
            else:
                check(bool(n) and doc["now"]["line"] in n["text"] and n["seen"] and n["side"] <= 1, "%s %s: the QE and QT line stands in sight" % (x["label"], x["path"]))
        r.kv(problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
