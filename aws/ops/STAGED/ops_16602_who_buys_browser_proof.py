"""ops 16602 (Nasdaq data task, Khalid Dec 24 00:10 UTC): browser proof of who-buys.html on desktop and phone. Screenshots."""
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time


ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
safe_eval = p8040.safe_eval

NAME = "ops_16602_who_buys_browser_proof"
BASE = "https://justhodl.ai"
BUCKET = "justhodl-dashboard-live"




with report(NAME) as r:
    fails, shots = [], {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, vw, vh, phone in (("desktop", 1440, 900, False), ("phone-390", 390, 844, True)):
            kw = dict(viewport={"width": vw, "height": vh})
            if phone:
                kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
            ctx = br.new_context(**kw)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:160]))
            page.goto("%s/who-buys.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            got = None
            js = "() => { if (!document.body.getAttribute('data-wb-ready')) return null; const n = q => document.querySelectorAll(q).length; const r = document.querySelector('#wb-board tr[data-t]'); return JSON.stringify({rows: n('#wb-board tr[data-t]'), first: r && r.getAttribute('data-t'), ins: n('#wb-ins svg polyline.now'), funds: n('#wb-funds svg polyline.now'), one: n('#wb-one svg'), etfs: n('#wb-etfs tr[data-t]'), rec: n('#wb-rec tr[data-k]'), time: n('#wb-time tbody tr'), over: document.documentElement.scrollWidth - window.innerWidth}); }"
            for _ in range(120):
                got = safe_eval(page, js)
                if got and json.loads(got).get("one") and json.loads(got).get("ins"):
                    break
                page.wait_for_timeout(500)
            r.log("%s %s url %s" % (name, got, page.url[:120]))
            v = json.loads(got) if got else {}
            check(v.get("first") == "S&P 500" and v.get("rows", 0) >= 2 and v.get("ins") == 2 and v.get("funds") == 1 and v.get("one") and v.get("etfs", 0) >= 40
                  and v.get("rec", 0) >= 4 and v.get("time") == 6 and v.get("over", 99) <= 2, "%s: S&P 500 first, insiders, funds, one company, ETFs, record and timing draw" % name)
            safe_eval(page, "() => { document.querySelector('[data-iy=\"1\"]').click(); document.querySelector('[data-f=all]').click(); return 1; }")
            page.wait_for_timeout(400)
            n = safe_eval(page, "() => document.querySelectorAll('#wb-board tr[data-r]').length")
            check(n and n >= 100, "%s: the All list shows %s companies" % (name, n))
            safe_eval(page, "() => { document.querySelector('[data-iy=\"0\"]').click(); return 1; }")
            shots["%s-top" % name] = page.screenshot(type="jpeg", quality=60)
            for sec in ("s-ins", "s-funds", "s-board", "s-one", "s-etfs", "s-record"):
                safe_eval(page, "() => { const e = document.getElementById('%s'); if (e) e.scrollIntoView({block:'start'}); return 1; }" % sec)
                page.wait_for_timeout(500)
                shots["%s-%s" % (name, sec)] = page.screenshot(type="jpeg", quality=60)
            if errs:
                fails.append("%s: page errors %s" % (name, errs[:3]))
            ctx.close()
        br.close()
    for nm, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (nm, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.kv(problems=len(fails), fails=fails[:12], screenshots=len(shots))
    if fails:
        r.fail("who buys: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("who-buys page live")
