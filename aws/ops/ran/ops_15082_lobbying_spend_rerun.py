"""Lobbying spend 1.0.0 (justhodl-lobbying, from the lobbying bank): first run, read back data/lobbying.json, then lobbying-spend.html
on desktop and phone through the site door as the app, with a company pressed. Writes only the engine's own document."""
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

FN = "justhodl-lobbying"
BASE = "https://justhodl.ai"
JS = ("() => { const b = document.body.getAttribute('data-lb-ready'); if (b === 'error') return JSON.stringify({error: document.getElementById('lb-status').textContent});"
      " if (b !== '1') return null;"
      " return JSON.stringify({rows: document.querySelectorAll('#lb-top tr[data-lb-t]').length, years: document.querySelectorAll('#lb-years tbody tr').length,"
      " q: document.querySelectorAll('#lb-co-svg rect[data-lb-q]').length, sel: document.body.getAttribute('data-lb-sel'), firms: document.querySelectorAll('#lb-co-firms tbody tr').length,"
      " first: (document.querySelector('#lb-top tr[data-lb-t]') || {textContent: ''}).textContent.slice(0, 90), tiles: document.getElementById('lb-tiles').textContent.slice(0, 300),"
      " risers: document.querySelectorAll('#lb-risers tbody tr').length, read: document.getElementById('lb-read').textContent, status: document.getElementById('lb-status').textContent,"
      " nan: /NaN|undefined/.test(document.body.innerText), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}); }")

with report("ops_15082_lobbying_spend_rerun") as r:
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=320, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    for k in range(60):
        try:
            c = lam.get_function(FunctionName=FN)["Configuration"]
            if c.get("State") == "Active" and c.get("LastUpdateStatus") == "Successful" and c.get("LastModified", "") >= "2026-12-30T11:5":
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
        if line.strip() and not line.startswith(("START", "END", "XRAY", "REPORT")):
            r.log("log: " + line[:300])
    body = json.loads(out["Payload"].read() or b"{}")
    r.log("run in %.0f s: %s" % (time.time() - t0, json.dumps(body)[:500]))
    if out.get("FunctionError"):
        r.fail(str(body)[:400])
        sys.exit(1)
    raw = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/lobbying.json")["Body"].read()
    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    r.log("read: %s" % doc.get("read"))
    r.log("window %s before %s" % (doc.get("window"), doc.get("window_before")))
    r.log("totals %s" % doc.get("totals"))
    r.log("coverage %s" % doc.get("coverage"))
    r.log("top %s" % [(x["t"], x["spend"], x["prev"], x["chg_pct"], x["in_house"], x["outside_paid"]) for x in (doc.get("top") or [])[:25]])
    r.log("risers %s" % [(x["t"], x["chg_pct"]) for x in doc.get("risers") or []][:10])
    r.log("fallers %s" % [(x["t"], x["chg_pct"]) for x in doc.get("fallers") or []][:10])
    r.log("sectors %s" % (doc.get("sectors") or [])[:12])
    xom = [x for x in doc.get("companies") or [] if x["t"] in ("XOM", "AAPL", "GOOGL", "T", "META", "NVDA")]
    for x in xom:
        r.log("%s quarters %s firms %s issues %s" % (x["t"], x["quarters"], x["firms"][:5], x["issues"][:5]))
    ok = len(doc.get("companies") or []) >= 250
    (r.ok if ok else r.fail)("lobbying read back: %d companies with spend" % len(doc.get("companies") or []))
    fails = [] if ok else ["doc"]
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
                page.goto("%s/lobbying-spend.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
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
            good = v.get("rows", 0) >= 100 and v.get("years", 0) >= 1 and v.get("q", 0) >= 4 and v.get("sel") and not v.get("nan")
            (r.ok if good else r.fail)("%s: %s spenders, %s years, %s quarters for %s" % (name, v.get("rows"), v.get("years"), v.get("q"), v.get("sel")))
            if not good:
                fails.append(name)
            if good:
                page.fill("#lb-search", "exxon")
                page.wait_for_timeout(500)
                page.click("#lb-top tr[data-lb-t]")
                page.wait_for_timeout(600)
                k2 = safe_eval(page, "() => document.body.getAttribute('data-lb-sel') + ' ' + document.getElementById('lb-co-h').textContent")
                r.log("%s search: %s" % (name, k2))
                (r.ok if k2 and k2.startswith("XOM") else r.warn)("%s: search and press opens ExxonMobil (%s)" % (name, (k2 or "")[:80]))
            if (v.get("wide") or 0) > 4:
                r.warn("%s: page is %s px wider than the screen" % (name, v.get("wide")))
            if errs:
                fails.append("%s: page errors %s" % (name, errs[:3]))
            ctx.close()
        br.close()
    if fails:
        r.fail("; ".join(fails))
        sys.exit(1)
    r.ok("lobbying spend live")
