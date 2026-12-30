"""Emissions book (justhodl-emissions-book 1.0.1, suppliers left out of totals, ExxonMobil matched): rerun (bank EPA greenhouse gas reporting years since 2010), read back
data/emissions-book.json, then emissions.html on desktop and phone through the site door as the app. Writes only the engine's
own documents and bank."""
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

FN = "justhodl-emissions-book"
BASE = "https://justhodl.ai"
JS = ("() => { const b = document.body.getAttribute('data-es-ready'); if (b === 'error') return JSON.stringify({error: document.getElementById('es-status').textContent});"
      " if (b !== '1') return null;"
      " return JSON.stringify({years: document.querySelectorAll('#es-years tbody tr').length, co: document.querySelectorAll('#es-co tr[data-es-t]').length,"
      " bars: document.querySelectorAll('#es-sectors rect[data-es-y]').length, first: (document.querySelector('#es-co tr[data-es-t]') || {textContent: ''}).textContent.slice(0, 100),"
      " tiles: document.getElementById('es-tiles').textContent.slice(0, 300), status: document.getElementById('es-status').textContent, read: document.getElementById('es-read').textContent,"
      " nan: /NaN|undefined/.test(document.body.innerText), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}); }")

with report("ops_15057_emissions_book_rerun") as r:
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=920, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    for k in range(60):
        try:
            c = lam.get_function(FunctionName=FN)["Configuration"]
            if c.get("State") == "Active" and c.get("LastUpdateStatus") == "Successful" and c.get("LastModified", "") >= "2026-12-30T07:59":
                break
        except Exception as e:  # noqa: BLE001
            r.log("not deployed yet (%s)" % type(e).__name__)
        time.sleep(20)
    else:
        r.fail("engine not deployed")
        sys.exit(1)
    for n_run in (1, 2, 3, 4):
        t0 = time.time()
        out = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}", LogType="Tail")
        tail = base64.b64decode(out.get("LogResult") or b"").decode("utf-8", "replace")
        for line in tail.splitlines()[-10:]:
            if line.strip() and not line.startswith(("START", "END", "XRAY")):
                r.log("log: " + line[:300])
        body = json.loads(out["Payload"].read() or b"{}")
        r.log("run %d in %.0f s: %s" % (n_run, time.time() - t0, json.dumps(body)[:400]))
        if out.get("FunctionError"):
            r.fail(str(body)[:400])
            sys.exit(1)
        if not body.get("left"):
            break
    raw = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/emissions-book.json")["Body"].read()
    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    r.log("latest %s read: %s" % (doc.get("latest_year"), doc.get("read")))
    r.log("history %s" % doc.get("history"))
    r.log("sectors %s" % (doc.get("sectors") or {}).get("names"))
    r.log("coverage %s" % doc.get("coverage"))
    r.log("left out %s" % doc.get("left_out_sectors"))
    r.log("sites %s" % (doc.get("sites") or [])[:10])
    for c in (doc.get("companies") or [])[:25]:
        r.log("company %s" % c)
    r.log("owners %s" % (doc.get("owners") or [])[:15])
    ok = len(doc.get("history") or []) >= 10 and len(doc.get("companies") or []) >= 30
    (r.ok if ok else r.fail)("book read back: %d years, %d S&P companies" % (len(doc.get("history") or []), len(doc.get("companies") or [])))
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
                page.goto("%s/emissions.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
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
            good = v.get("years", 0) >= 10 and v.get("co", 0) >= 30 and v.get("bars", 0) >= 30 and not v.get("nan")
            (r.ok if good else r.fail)("%s: %s years, %s companies (first %s), %s bars" % (name, v.get("years"), v.get("co"), (v.get("first") or "")[:40], v.get("bars")))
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
    r.ok("emissions book live")
