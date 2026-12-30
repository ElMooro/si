"""World electricity and electric cars: power-world.html on desktop and phone through the site door as the app, a country pressed and a
car row pressed. Read only."""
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

BASE = "https://justhodl.ai"
JS = ("() => { const b = document.body.getAttribute('data-pw-ready'); if (b === 'error') return JSON.stringify({error: document.getElementById('pw-status').textContent});"
      " if (b !== '1') return null; if (!document.querySelector('#pw-ct-svg path[data-pw-line]')) return null;"
      " return JSON.stringify({co: document.querySelectorAll('#pw-co tr[data-pw-a]').length, ev: document.querySelectorAll('#pw-ev tr[data-pw-e]').length,"
      " mix: document.querySelectorAll('#pw-mix rect[data-pw-y]').length, wyears: document.querySelectorAll('#pw-wyears tbody tr').length, sel: document.body.getAttribute('data-pw-sel'),"
      " lines: document.querySelectorAll('#pw-ct-svg path[data-pw-line]').length, ctyears: document.querySelectorAll('#pw-ct-years tbody tr').length,"
      " evlines: document.querySelectorAll('#pw-ev-svg path[data-pw-line]').length, first: (document.querySelector('#pw-co tr[data-pw-a]') || {textContent: ''}).textContent.slice(0, 80),"
      " tiles: document.getElementById('pw-tiles').textContent.slice(0, 400), read: document.getElementById('pw-read').textContent,"
      " nan: /NaN|undefined/.test(document.body.innerText), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}); }")

with report("ops_15087_power_world_proof") as r:
    fails = []
    _s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
    p8040 = importlib.util.module_from_spec(_s)
    _src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
    exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
    safe_eval = p8040.safe_eval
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
            for attempt in range(30):
                page.goto("%s/power-world.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                for _ in range(60):
                    got = safe_eval(page, JS)
                    if got:
                        break
                    page.wait_for_timeout(500)
                if got and '"error"' not in got:
                    break
                r.log("%s: not there yet (%s, %s)" % (name, page.title()[:80], (got or "")[:120]))
                time.sleep(20)
            r.log("%s %s" % (name, got))
            v = json.loads(got) if got else {}
            good = v.get("co", 0) >= 60 and v.get("ev", 0) >= 40 and v.get("mix", 0) >= 100 and v.get("sel") == "United States" and v.get("lines", 0) >= 4 and v.get("evlines", 0) >= 2 and not v.get("nan")
            (r.ok if good else r.fail)("%s: %s countries, %s car rows, %s fuel bars, US history %s lines, %s years" % (name, v.get("co"), v.get("ev"), v.get("mix"), v.get("lines"), v.get("ctyears")))
            if not good:
                fails.append(name)
            else:
                page.click("#pw-co tr[data-pw-a='India']")
                for _ in range(20):
                    k = safe_eval(page, "() => document.body.getAttribute('data-pw-sel')")
                    if k == "India":
                        break
                    page.wait_for_timeout(500)
                k2 = safe_eval(page, "() => document.getElementById('pw-ct-h').textContent + ' | ' + document.querySelectorAll('#pw-ct-years tbody tr').length")
                (r.ok if k2 and k2.startswith("India") else r.fail)("%s: pressing India opens its history (%s)" % (name, (k2 or "")[:120]))
                page.click("#pw-ev tr[data-pw-e='China']")
                for _ in range(20):
                    k = safe_eval(page, "() => document.body.getAttribute('data-pw-evsel')")
                    if k == "China":
                        break
                    page.wait_for_timeout(500)
                (r.ok if k == "China" else r.fail)("%s: pressing China in the car table draws its months (%s)" % (name, k))
                if k != "China" or not (k2 and k2.startswith("India")):
                    fails.append(name + " presses")
            if (v.get("wide") or 0) > 4:
                r.warn("%s: page is %s px wider than the screen" % (name, v.get("wide")))
            if errs:
                fails.append("%s: page errors %s" % (name, errs[:3]))
            ctx.close()
        br.close()
    if fails:
        r.fail("; ".join(fails))
        sys.exit(1)
    r.ok("world electricity and electric cars live")
