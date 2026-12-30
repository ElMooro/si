"""Market hours (market-hours.html, data/market-hours.json from the GitHub workflow market-hours.yml) in a real browser on desktop
and phone through the site door as the app; reads back the data file. Changes nothing."""
from pathlib import Path
import gzip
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
JS = ("() => { const b = document.body.getAttribute('data-mh-ready'); if (b === 'error') return JSON.stringify({error: document.getElementById('mh-status').textContent});"
      " if (b !== '1') return null; const r = [...document.querySelectorAll('#mh-clock tr[data-mh-ex]')];"
      " return JSON.stringify({rows: r.length, first: r[0] && r[0].getAttribute('data-mh-ex'), ny: r[0] && r[0].textContent.slice(0, 200), states: r.map(x => x.getAttribute('data-mh-ex') + ':' + x.getAttribute('data-mh-state')).join(' '),"
      " read: document.getElementById('mh-read').textContent.slice(0, 300), bars: document.querySelectorAll('#mh-strip rect[data-mh-bar]').length,"
      " coming: document.querySelectorAll('#mh-coming tbody tr').length, year: document.querySelectorAll('#mh-year tbody tr').length,"
      " nan: /NaN|undefined/.test(document.body.innerText), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}); }")

with report("ops_15042_market_hours_page") as r:
    import boto3
    raw = boto3.client("s3", region_name="us-east-1").get_object(Bucket="justhodl-dashboard-live", Key="data/market-hours.json")["Body"].read()
    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    r.log("data: built %s, %d exchanges, first %s" % (doc.get("generated_at"), len(doc.get("exchanges") or []), (doc.get("exchanges") or [{}])[0].get("code")))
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
                page.goto("%s/market-hours.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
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
            good = v.get("first") == "XNYS" and v.get("rows", 0) >= 24 and v.get("bars", 0) >= 10 and v.get("year", 0) >= 5 and not v.get("nan")
            (r.ok if good else r.fail)("%s: New York first, %s exchanges, %s session bars, %s holidays coming, %s in the year list" % (name, v.get("rows"), v.get("bars"), v.get("coming"), v.get("year")))
            if not good:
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
    r.ok("market hours live")
