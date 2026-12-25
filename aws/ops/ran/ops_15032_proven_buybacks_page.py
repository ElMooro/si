""" - the proven share count block on the buyback desk (jh-proven-buybacks.js), in a real browser, desktop and phone."""
from pathlib import Path
import importlib.util
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
safe_eval = p8040.safe_eval
BASE = "https://justhodl.ai"

with report("ops_15032_proven_buybacks_page") as r:
    fails = []
    for _ in range(40):            # wait for the site build that carries the block
        try:
            html = urllib.request.urlopen(urllib.request.Request("%s/buybacks.html?nocache=%d" % (BASE, time.time() * 1000),
                                                                 headers={"Cache-Control": "no-cache", "User-Agent": "Mozilla/5.0"}), timeout=30).read().decode("utf-8", "replace")
        except Exception as e:  # noqa: BLE001
            html = ""
            r.log("page read: %s" % str(e)[:100])
        if "jh-proven-buybacks.js" in html:
            break
        time.sleep(15)
    if "jh-proven-buybacks.js" not in html:
        r.fail("the site does not carry the block yet")
        sys.exit(1)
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
            page.goto("%s/buybacks.html?nocache=%d#pb" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            js = ("() => { if (!document.body.getAttribute('data-pb-ready')) return null; const r = [...document.querySelectorAll('#pb-list tr[data-pb-t]')];"
                  " return JSON.stringify({ready: document.body.getAttribute('data-pb-ready'), rows: r.length, first: r[0] && r[0].getAttribute('data-pb-t'),"
                  " read: document.getElementById('pb-read').textContent.slice(0, 200), rec: document.getElementById('pb-record').textContent.slice(0, 300),"
                  " wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}); }")
            got = None
            for _ in range(120):
                got = safe_eval(page, js)
                if got:
                    break
                page.wait_for_timeout(500)
            r.log("%s %s" % (name, got))
            v = json.loads(got) if got else {}
            ok = v.get("ready") == "1" and v.get("first") == "SP500" and v.get("rows", 0) >= 21 and "Holds after costs" in (v.get("rec") or "")
            (r.ok if ok else r.fail)("%s: S&P 500 row first, %s rows, record shown" % (name, v.get("rows")))
            if not ok:
                fails.append(name)
            if (v.get("wide") or 0) > 4:
                r.warn("%s: page is %s px wider than the screen" % (name, v.get("wide")))
            if errs:
                fails.append("%s: page errors %s" % (name, errs[:3]))
            ctx.close()
        br.close()
    if fails:
        r.fail("; ".join(fails))
        sys.exit(1)
    r.ok("proven buybacks block live")
