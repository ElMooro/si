"""Weather book (justhodl-weather-book 1.0.0): first run (reads NOAA CPC's years since 1984 into the private bank), read back
data/weather-book.json, then weather.html in a real browser on desktop and phone through the site door as the app. Writes only
the engine's own documents and bank."""
from pathlib import Path
import base64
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

FN = "justhodl-weather-book"
BASE = "https://justhodl.ai"
JS = ("() => { const b = document.body.getAttribute('data-wx-ready'); if (b === 'error') return JSON.stringify({error: document.getElementById('wx-status').textContent});"
      " if (b !== '1') return null; const r = [...document.querySelectorAll('#wx-board tr[data-wx-r]')];"
      " return JSON.stringify({rows: r.length, first: r[0] && r[0].getAttribute('data-wx-r'), us: r[0] && r[0].textContent.slice(0, 200), status: document.getElementById('wx-status').textContent,"
      " read: document.getElementById('wx-read').textContent.slice(0, 500), days: document.querySelectorAll('#wx-daily rect[data-wx-day]').length,"
      " winters: document.querySelectorAll('#wx-winters rect[data-wx-winter]').length, months: document.querySelectorAll('#wx-months tbody tr').length,"
      " nan: /NaN|undefined/.test(document.body.innerText), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}); }")

with report("ops_15045_weather_book_first_run") as r:
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=700, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    for k in range(60):
        try:
            c = lam.get_function(FunctionName=FN)["Configuration"]
            if c.get("State") == "Active" and c.get("LastUpdateStatus") == "Successful":
                break
        except Exception as e:  # noqa: BLE001
            r.log("not deployed yet (%s)" % type(e).__name__)
        time.sleep(20)
    else:
        r.fail("engine not deployed")
        sys.exit(1)
    t0 = time.time()
    out = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}", LogType="Tail")
    tail = base64.b64decode(out.get("LogResult") or b"").decode("utf-8", "replace")
    for line in tail.splitlines()[-14:]:
        if line.strip() and not line.startswith(("START", "END", "XRAY")):
            r.log("log: " + line[:300])
    body = json.loads(out["Payload"].read() or b"{}")
    r.log("run in %.0f s: %s" % (time.time() - t0, json.dumps(body)[:300]))
    if out.get("FunctionError"):
        r.fail(str(body)[:400])
        sys.exit(1)
    raw = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/weather-book.json")["Body"].read()
    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    us = (doc.get("regions") or [{}])[0]
    for kind in ("gas", "hdd", "cdd"):
        k = us.get(kind) or {}
        r.log("%s last %s week %s season %s next %s months %d winters %d" % (kind, k.get("last"), k.get("week"), k.get("season"), k.get("next"), len(k.get("months") or []), len(k.get("winters") or [])))
    r.log("gas link %s forecast %s" % (doc.get("gas_price_link"), doc.get("forecast_read")))
    ok = us.get("r") == "CONUS" and (us.get("gas") or {}).get("week") and len((us.get("gas") or {}).get("winters") or []) >= 25
    (r.ok if ok else r.fail)("book read back")
    fails = [] if ok else ["book"]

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
                page.goto("%s/weather.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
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
            good = v.get("first") == "CONUS" and v.get("rows", 0) >= 10 and v.get("days", 0) >= 100 and v.get("winters", 0) >= 25 and not v.get("nan")
            (r.ok if good else r.fail)("%s: lower 48 first, %s regions, %s days, %s winters, %s months" % (name, v.get("rows"), v.get("days"), v.get("winters"), v.get("months")))
            if not good:
                fails.append(name)
            if name == "desktop" and good:
                page.click("[data-wx-pick='cdd']")
                page.wait_for_timeout(800)
                k2 = safe_eval(page, "() => document.body.getAttribute('data-wx-kind') + ' ' + document.querySelectorAll('#wx-daily rect[data-wx-day]').length")
                (r.ok if k2 and k2.startswith("cdd") else r.fail)("desktop: cooling days switch (%s)" % k2)
            if (v.get("wide") or 0) > 4:
                r.warn("%s: page is %s px wider than the screen" % (name, v.get("wide")))
            if errs:
                fails.append("%s: page errors %s" % (name, errs[:3]))
            ctx.close()
        br.close()
    if fails:
        r.fail("; ".join(fails))
        sys.exit(1)
    r.ok("weather book live")
