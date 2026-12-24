"""fold_proof.py - the pages folded into stronger pages, proven on the live site (Khalid 2026-12-24 01:36 UTC: "fold all the
weak pages with little data and we should consolidate the system"). For every folded address: it lands on its new page with its
part open, the part draws its picture and its tables, nothing is wider than the screen and no script stops. Reads only, prints
no keys. run(name, shard=(i, n), homes=None, shots=(...))"""
from pathlib import Path
import base64
import importlib.util
import json
import signal
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
BASE = "https://justhodl.ai"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
READY = "id => { const f = window.__jhFold; return !!f && f.placed && (!id || f.ready === id); }"
STATE = """id => { const f = window.__jhFold || {}, b = document.getElementById('jh-parts'), x = id && document.getElementById('part-' + id), t = x ? x.innerText : '', r = b && b.getBoundingClientRect();
  return {open: f.open || '', state: (f.state || {})[id] || '', buttons: b ? b.querySelectorAll('.jhf-bar button').length : 0, want: (f.parts || []).length, svgs: x ? x.querySelectorAll('svg').length : 0, docs: x ? x.querySelectorAll('.jed-doc').length : 0,
    long: x ? x.querySelectorAll('.jhf-long details').length : 0, say: x ? ((x.querySelector('.jev-read, .jev-h, .jev p') || {}).innerText || '').slice(0, 170) : '', msg: x ? ((x.querySelector('.jhf-msg') || {}).textContent || '') : '', len: t.length,
    bad: (t.match(/undefined|NaN|\\[object|Infinity/g) || []).length, wide: x ? Math.max(0, x.scrollWidth - x.clientWidth) : 0, page: document.documentElement.scrollWidth - document.documentElement.clientWidth, top: r ? Math.round(r.top + window.scrollY) : -1, barw: r ? Math.round(r.width) : 0}; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def run(name, shard=(0, 1), homes=None, shots=(), minutes=20, phone_every=4):
    from ops_report import report
    import door_browser as D
    t0, fails, pics = time.time(), [], {}
    pages = json.loads((ROOT / "config" / "folded-pages.json").read_text(encoding="utf-8"))["pages"]
    rows = [(o, t) for o, t in pages.items() if not t.startswith("/institutional-money.html")]
    where = [h for h in dict.fromkeys(t.split("?")[0].lstrip("/") for _, t in rows) if not homes or h[:-5] in homes]
    where = where[shard[0]::shard[1]]
    rows = [r for r in rows if r[1].split("?")[0].lstrip("/") in where]
    with report(name) as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:900])
            if not ok:
                fails.append(t)
            return ok

        def late(_s, _f):
            raise TimeoutError("time is over")
        A = load("ops_6846")
        signal.signal(signal.SIGALRM, late)
        signal.alarm(minutes * 60)
        try:
            with A.ensure_playwright(r.log)() as p:
                browser = A.launch(p, r.log)

                def context(vp, scale=1):
                    ctx = browser.new_context(viewport=vp, user_agent=UA, device_scale_factor=scale)
                    ctx.add_cookies([D.cookie()])
                    ctx.route("**/*", D.as_the_app())
                    return ctx

                def settle(page, arg, secs=25):
                    end = time.time() + secs
                    while time.time() < end:
                        try:
                            page.wait_for_timeout(300)
                            if page.evaluate(READY, arg):
                                return True
                        except Exception:  # noqa: BLE001
                            pass
                    return False
                for label, vp in (("desktop", {"width": 1440, "height": 900}), ("phone", {"width": 390, "height": 844})):
                    ctx = context(vp, 2 if label == "phone" else 1)
                    page, errs = ctx.new_page(), []
                    page.on("pageerror", lambda e: errs.append(str(e)[:160]))
                    for n, (old, to) in enumerate(rows):
                        if label == "phone" and n % phone_every and old not in shots:
                            continue
                        part = to.partition("?part=")[2]
                        del errs[:]
                        try:
                            page.goto("%s/%s" % (BASE, old), wait_until="domcontentloaded", timeout=60000)
                            for _ in range(30):
                                page.wait_for_timeout(150)
                                if old not in page.url:
                                    break
                            landed = page.url.startswith(BASE + to.split("?")[0])
                            has = bool(part) or page.evaluate("() => !!document.getElementById('jh-folds')")
                            ok = settle(page, part) if has else True
                            page.wait_for_timeout(500)
                            x = page.evaluate(STATE, part)
                        except TimeoutError:
                            raise
                        except Exception as ex:  # noqa: BLE001
                            check(False, "%s %s -> %s stopped: %s" % (label, old, to, repr(ex)[:200]))
                            continue
                        good = landed and ok and not x["bad"] and x["page"] <= 0 and not errs and (not has or x["buttons"] == x["want"])
                        if part:
                            good = good and x["open"] == part and (x["state"] == "drawn" or (part == "more" and x["docs"] > 0) or (x["state"] == "empty" and x["docs"] > 0))
                        check(good, "%s %s -> %s %s%s" % (label, old, to, json.dumps(x, ensure_ascii=False), "" if not errs else " ERR %s" % errs[:2]))
                        if old in shots:
                            page.evaluate("() => { const b = document.getElementById('jh-parts'); if (b) b.scrollIntoView(); window.scrollBy(0, -70); }")
                            page.wait_for_timeout(400)
                            for i in range(2 if label == "desktop" else 3):
                                pics["%s-%s-%d" % (label, old.replace("/", "_")[:-5], i)] = page.screenshot(type="jpeg", quality=50 if label == "desktop" else 38)
                                page.evaluate("h => window.scrollBy(0, h)", vp["height"] - 80)
                                page.wait_for_timeout(250)
                            page.goto("%s%s" % (BASE, to.split("?")[0]), wait_until="domcontentloaded", timeout=60000)
                            settle(page, "")
                            page.wait_for_timeout(2500)
                            pics["%s-%s-top" % (label, old.replace("/", "_")[:-5])] = page.screenshot(type="jpeg", quality=50 if label == "desktop" else 38)
                    ctx.close()
                browser.close()
        except Exception as ex:  # noqa: BLE001
            check(False, "stopped at %d s: %s" % (time.time() - t0, repr(ex)[:300]))
        signal.alarm(0)
        for k, img in pics.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            r.lines += [b64[i:i + 3000] for i in range(0, len(b64), 3000)]
            r.lines.append("SHOT-END -->")
        r.kv(pages=len(rows), problems=len(fails), screenshots=len(pics), seconds=int(time.time() - t0))
    return len(fails)
