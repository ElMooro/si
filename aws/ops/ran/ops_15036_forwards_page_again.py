""" - forward rates and currency forwards (forwards.html, jh-forwards.js; GO FWCV, FXFA) in a real browser, desktop and phone,
through the site door as the app. Changes nothing."""
from pathlib import Path
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
from ops_report import report  # noqa: E402
import door_browser as DOOR  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
safe_eval = p8040.safe_eval
BASE = "https://justhodl.ai"
JS = ("() => { if (document.body.getAttribute('data-fw-ready') !== '1') return document.body.getAttribute('data-fw-ready') === 'error' ? JSON.stringify({error: document.getElementById('fw-read').textContent}) : null;"
      " const r = [...document.querySelectorAll('#fw-rates tr[data-fw-cc]')]; const us = r[0] ? [...r[0].querySelectorAll('td')].map(t => t.textContent) : [];"
      " return JSON.stringify({rows: r.length, first: r[0] && r[0].getAttribute('data-fw-cc'), us: us, read: document.getElementById('fw-read').textContent.slice(0, 260),"
      " lines: document.querySelectorAll('#fw-chart path[data-fw-line]').length, fx: document.querySelectorAll('#fw-fx tr[data-fw-fx]').length,"
      " fx0: (document.querySelector('#fw-fx tr[data-fw-fx]') || {textContent: ''}).textContent.slice(0, 200), nan: /NaN|undefined/.test(document.body.innerText),"
      " wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}); }")

with report("ops_15036_forwards_page_again") as r:
    fails = []
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, kw in (("desktop", {"viewport": {"width": 1440, "height": 1000}}), ("phone", {"viewport": {"width": 390, "height": 844}, "is_mobile": True, "has_touch": True, "device_scale_factor": 2})):
            ctx = br.new_context(**kw)
            ctx.add_cookies([DOOR.cookie()])
            ctx.route("**/*", DOOR.as_the_app())
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:160]))
            got = None
            for attempt in range(30):          # the site build may still be on its way
                page.goto("%s/forwards.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                for _ in range(60):
                    got = safe_eval(page, JS)
                    if got:
                        break
                    page.wait_for_timeout(500)
                if got:
                    break
                r.log("%s: not there yet (%s)" % (name, page.title()[:80]))
                time.sleep(20)
            r.log("%s %s" % (name, got))
            v = json.loads(got) if got else {}
            ok = v.get("first") == "US" and v.get("rows", 0) >= 20 and v.get("lines", 0) >= 3 and v.get("fx", 0) >= 5 and not v.get("nan")
            (r.ok if ok else r.fail)("%s: US first, %s countries, %s curve lines, %s currency pairs" % (name, v.get("rows"), v.get("lines"), v.get("fx")))
            if not ok:
                fails.append(name)
            if name == "desktop" and ok:
                page.click("#fw-rates tr[data-fw-cc='JP']")
                page.wait_for_timeout(600)
                h = safe_eval(page, "() => document.getElementById('fw-chart-h').textContent")
                (r.ok if h == "Japan" else r.fail)("desktop: a click on Japan draws its curves (%s)" % h)
                if h != "Japan":
                    fails.append("click")
            if (v.get("wide") or 0) > 4:
                r.warn("%s: page is %s px wider than the screen" % (name, v.get("wide")))
            if errs:
                fails.append("%s: page errors %s" % (name, errs[:3]))
            ctx.close()
        br.close()
    if fails:
        r.fail("; ".join(fails))
        sys.exit(1)
    r.ok("forwards desk live")
