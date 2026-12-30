"""Dividend book (justhodl-dividend-book 1.0.0): first run, read back data/dividend-book.json, then dividend-book.html in a real
browser on desktop and phone through the site door as the app. Writes only the engine's own documents."""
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

FN = "justhodl-dividend-book"
BASE = "https://justhodl.ai"
JS = ("() => { const b = document.body.getAttribute('data-dv-ready'); if (b === 'error') return JSON.stringify({error: document.getElementById('dv-status').textContent});"
      " if (b !== '1') return null; const r = [...document.querySelectorAll('#dv-board tr[data-dv-t]')];"
      " return JSON.stringify({rows: r.length, first: r[0] && r[0].getAttribute('data-dv-t'), second: r[1] && r[1].textContent.slice(0, 200), status: document.getElementById('dv-status').textContent,"
      " read: document.getElementById('dv-read').textContent.slice(0, 400), years: document.querySelectorAll('#dv-years rect[data-dv-year]').length,"
      " breadth: document.querySelectorAll('#dv-breadth rect[data-dv-up]').length, cal: document.querySelectorAll('#dv-cal tr[data-dv-t]').length,"
      " nan: /NaN|undefined/.test(document.body.innerText), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}); }")

with report("ops_15041_dividend_book_first_run") as r:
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
    for line in tail.splitlines()[-10:]:
        if line.strip() and not line.startswith(("START", "END", "XRAY")):
            r.log("log: " + line[:300])
    body = json.loads(out["Payload"].read() or b"{}")
    r.log("run in %.0f s: %s" % (time.time() - t0, json.dumps(body)[:400]))
    if out.get("FunctionError"):
        r.fail(str(body)[:400])
        sys.exit(1)
    raw = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/dividend-book.json")["Body"].read()
    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    r.log("rates %s counts %s" % (doc.get("rates"), doc.get("counts")))
    for row in (doc.get("rows") or [])[:6]:
        r.log("row %s" % json.dumps(row)[:300])
    for b in (doc.get("breadth") or [])[-4:]:
        r.log("breadth %s" % b)
    ok = (doc.get("rows") or [{}])[0].get("t") == "SPY" and (doc.get("counts") or {}).get("payers", 0) >= 300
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
                page.goto("%s/dividend-book.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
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
            good = v.get("first") == "SPY" and v.get("rows", 0) >= 50 and v.get("years", 0) >= 10 and v.get("breadth", 0) >= 20 and not v.get("nan")
            (r.ok if good else r.fail)("%s: SPY first, %s rows, %s years of dividends, %s years of breadth, %s ex-dates" % (name, v.get("rows"), v.get("years"), v.get("breadth"), v.get("cal")))
            if not good:
                fails.append(name)
            if name == "desktop" and good:
                page.click("#dv-board tr[data-dv-t]:nth-child(2)")
                page.wait_for_timeout(2500)
                t2 = safe_eval(page, "() => document.body.getAttribute('data-dv-t') + ' | ' + document.getElementById('dv-co').textContent.slice(0, 300)")
                (r.ok if t2 and not t2.startswith("SPY") else r.fail)("desktop: a click opens the second row (%s)" % t2)
            if (v.get("wide") or 0) > 4:
                r.warn("%s: page is %s px wider than the screen" % (name, v.get("wide")))
            if errs:
                fails.append("%s: page errors %s" % (name, errs[:3]))
            ctx.close()
        br.close()
    if fails:
        r.fail("; ".join(fails))
        sys.exit(1)
    r.ok("dividend book live")
