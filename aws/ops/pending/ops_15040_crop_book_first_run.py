"""Crop book (justhodl-crop-book 1.0.0): first run (force), reads back data/crop-book.json, then crops.html in a real browser on
desktop and phone through the site door as the app. Writes only the engine's own documents and its private snapshot."""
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

FN = "justhodl-crop-book"
BASE = "https://justhodl.ai"
JS = ("() => { const b = document.body.getAttribute('data-cr-ready'); if (b === 'error') return JSON.stringify({error: document.getElementById('cr-status').textContent});"
      " if (b !== '1') return null; return JSON.stringify({k: document.body.getAttribute('data-cr-k'), status: document.getElementById('cr-status').textContent.slice(0, 160),"
      " read: document.getElementById('cr-read').textContent.slice(0, 420), crops: document.querySelectorAll('#cr-board tr[data-cr-k]').length,"
      " bars: document.querySelectorAll('#cr-stu rect[data-cr-bar]').length, dots: document.querySelectorAll('#cr-curve circle[data-cr-dot]').length,"
      " sheet: document.querySelectorAll('#cr-sheet tbody tr').length, who: document.querySelectorAll('#cr-who tr').length, us: document.querySelectorAll('#cr-us tbody tr').length,"
      " nan: /NaN|undefined/.test(document.body.innerText), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}); }")

with report("ops_15040_crop_book_first_run") as r:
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
    import base64
    t0 = time.time()
    out = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=json.dumps({"force": True}).encode(), LogType="Tail")
    tail = base64.b64decode(out.get("LogResult") or b"").decode("utf-8", "replace")
    for line in tail.splitlines()[-10:]:
        if line.strip() and not line.startswith(("START", "END")):
            r.log("log: " + line[:300])
    body = json.loads(out["Payload"].read() or b"{}")
    r.log("run in %.0f s: %s" % (time.time() - t0, json.dumps(body)[:400]))
    if out.get("FunctionError"):
        r.fail(str(body)[:400])
        sys.exit(1)
    raw = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/crop-book.json")["Body"].read()
    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    for b in doc.get("board") or []:
        r.log("%s %s prod %s use %s stu %s xc %s rank %s %s price %s (%s) yoy %s" % (b["n"], b["years"], b.get("prod"), b.get("use"), b.get("stu"), b.get("stu_xc"),
              b.get("rank_xc"), b.get("tight"), b.get("price"), b.get("price_at"), b.get("price_yoy")))
    raw = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/crop-book/c/corn.json")["Body"].read()
    corn = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    r.log("corn curve %s test %s producers %s" % (corn.get("curve"), corn.get("test"), [p["n"] for p in corn.get("producers") or []][:5]))
    ok = len(doc.get("board") or []) >= 11 and all(b.get("stu") for b in doc["board"][:4])
    (r.ok if ok else r.fail)("book: %d crops, USDA month %s" % (len(doc.get("board") or []), doc.get("usda_month")))
    fails = [] if ok else ["book short"]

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
                page.goto("%s/crops.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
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
            good = v.get("k") == "corn" and v.get("crops", 0) >= 11 and v.get("bars", 0) >= 25 and v.get("dots", 0) >= 20 and v.get("sheet", 0) >= 8 and not v.get("nan")
            (r.ok if good else r.fail)("%s: corn first, %s crops, %s years of stocks, %s price dots" % (name, v.get("crops"), v.get("bars"), v.get("dots")))
            if not good:
                fails.append(name)
            if name == "desktop" and good:
                page.click("#cr-board tr[data-cr-k='wheat']")
                page.wait_for_timeout(2500)
                k2 = safe_eval(page, "() => document.body.getAttribute('data-cr-k')")
                (r.ok if k2 == "wheat" else r.fail)("desktop: a click on wheat opens it (%s)" % k2)
                if k2 != "wheat":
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
    r.ok("crop book live")
