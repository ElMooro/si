"""Jobs breakdown 1.0.0 (justhodl-jobs-breakdown): first run (BLS payrolls by industry since 1990, totals since 1939, pay, hours, household
survey), read back data/jobs-breakdown.json, then jobs.html on desktop and phone through the site door as the app, hospitals pressed and the
whole span drawn."""
from pathlib import Path
import base64
import gzip
import importlib.util
import json
import sys
import time
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
from ops_report import report  # noqa: E402
import door_browser as DOOR  # noqa: E402

FN = "justhodl-jobs-breakdown"
SINCE = datetime(2026, 12, 31, 4, 28, tzinfo=timezone.utc)
BASE = "https://justhodl.ai"
JS = ("() => { const b = document.body.getAttribute('data-jb-ready'); if (b === 'error') return JSON.stringify({error: document.getElementById('jb-status').textContent});"
      " if (b !== '1') return null; const f = document.querySelector('#jb-items tr[data-jb-c]');"
      " return JSON.stringify({rows: document.querySelectorAll('#jb-items tr[data-jb-c]').length, first: f ? f.getAttribute('data-jb-c') : '', line: document.querySelectorAll('#jb-one path[data-jb-line]').length,"
      " breadth: document.querySelectorAll('#jb-breadth path[data-jb-line]').length, pay: document.querySelectorAll('#jb-pay tr[data-jb-o]').length, years: document.querySelectorAll('#jb-years rect[data-jb-y]').length, test: document.querySelectorAll('#jb-test tr[data-jb-t]').length,"
      " tiles: document.getElementById('jb-tiles').textContent.slice(0, 300), read: document.getElementById('jb-read').textContent, status: document.getElementById('jb-status').textContent,"
      " nan: /NaN|undefined/.test(document.body.innerText), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}); }")

with report("ops_15141_world_books_phone_width") as r:
    fails = []
    _s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
    p8040 = importlib.util.module_from_spec(_s)
    _src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
    exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
    safe_eval = p8040.safe_eval
    sp = p8040.ensure_playwright(r.log)
    PAGES = (("bankruptcy.html", "bk"), ("jobs.html", "jb"), ("world-growth.html", "wg"), ("world-inflation.html", "wc"))
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, kw in (("phone", {"viewport": {"width": 390, "height": 844}, "is_mobile": True, "has_touch": True, "device_scale_factor": 2}), ("desktop", {"viewport": {"width": 1440, "height": 1000}})):
            ctx = br.new_context(**kw)
            ctx.add_cookies([DOOR.cookie()])
            ctx.route("**/*", DOOR.as_the_app())
            page = ctx.new_page()
            for url, p in PAGES:
                got = None
                for attempt in range(20):
                    page.goto("%s/%s?nocache=%d" % (BASE, url, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                    js = "() => { const b = document.body.getAttribute('data-%s-ready'); if (b !== '1') return null; const wide = document.documentElement.scrollWidth - document.documentElement.clientWidth; const wrapped = !!document.querySelector('#%s-test .%s-scroll'); let worst = ''; let w = 0; document.querySelectorAll('body *').forEach(e => { const rr = e.getBoundingClientRect(); if (rr.right > w && !e.closest('.%s-scroll')) { w = rr.right; worst = e.tagName + '#' + (e.id || '') + '.' + (e.className && e.className.baseVal === undefined ? e.className : ''); } }); return JSON.stringify({wide, wrapped, worst, right: Math.round(w)}); }" % (p, p, p, p)
                    for _ in range(40):
                        got = safe_eval(page, js)
                        if got:
                            break
                        page.wait_for_timeout(500)
                    if got and json.loads(got)["wrapped"]:
                        break
                    r.log("%s %s: old page still served (%s)" % (name, url, got))
                    time.sleep(30)
                v = json.loads(got) if got else {}
                good = bool(v) and v.get("wrapped") and (v.get("wide") or 0) <= 4
                (r.ok if good else r.fail)("%s %s: %s" % (name, url, got))
                if not good:
                    fails.append(name + " " + url)
            ctx.close()
        br.close()
    if fails:
        r.fail("; ".join(fails))
        sys.exit(1)
    r.ok("world books fit the screen")
