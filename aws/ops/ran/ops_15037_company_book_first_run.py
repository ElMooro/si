"""Company book (justhodl-company-book 1.0.0): first runs, about 150 S&P 500 members a time until the book holds them all, then
company-book.html in a real browser on desktop and phone through the site door as the app. Writes only the engine's own
documents and its private bank (company-book-bank/v1/)."""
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

FN = "justhodl-company-book"
BASE = "https://justhodl.ai"
JS = ("() => { const b = document.body.getAttribute('data-cb-ready'); if (b === 'error') return JSON.stringify({error: document.getElementById('cb-status').textContent});"
      " if (b !== '1') return null; return JSON.stringify({t: document.body.getAttribute('data-cb-t'), status: document.getElementById('cb-status').textContent.slice(0, 220),"
      " read: document.getElementById('cb-read').textContent.slice(0, 300), lines: document.querySelectorAll('#cb-lines-chart rect[data-cb-seg]').length,"
      " places: document.querySelectorAll('#cb-geo-chart rect[data-cb-seg]').length, sp: document.querySelectorAll('#cb-sp-chart rect[data-cb-seg]').length,"
      " pay: document.querySelectorAll('#cb-pay tbody tr').length, execs: document.querySelectorAll('#cb-execs tbody tr').length,"
      " ceo: document.querySelectorAll('#cb-ceo tr[data-cb-go]').length, ceo0: (document.querySelector('#cb-ceo tr[data-cb-go]') || {textContent: ''}).textContent.slice(0, 140),"
      " ipo: document.querySelectorAll('#cb-ipo-ahead tbody tr').length + document.querySelectorAll('#cb-ipo-past tbody tr').length,"
      " nan: /NaN|undefined/.test(document.body.innerText), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}); }")

with report("ops_15037_company_book_first_run") as r:
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=700, retries={"max_attempts": 0}))
    for k in range(60):
        try:
            st = lam.get_function(FunctionName=FN)["Configuration"]
            if st.get("State") == "Active" and st.get("LastUpdateStatus") == "Successful":
                break
        except Exception as e:  # noqa: BLE001
            r.log("not deployed yet (%s)" % type(e).__name__)
        time.sleep(20)
    else:
        r.fail("engine not deployed")
        sys.exit(1)
    counts = {}
    for rnd in range(5):
        t0 = time.time()
        out = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=json.dumps({"max": 150}).encode())
        body = json.loads(out["Payload"].read() or b"{}")
        if out.get("FunctionError"):
            r.fail("round %d: %s" % (rnd + 1, str(body)[:400]))
            sys.exit(1)
        counts = body.get("counts") or {}
        r.log("round %d in %.0f s: %s" % (rnd + 1, time.time() - t0, json.dumps(counts)))
        if counts.get("in_bank", 0) >= counts.get("members", 999) - 3 or counts.get("refreshed_today", 0) == 0:
            break
    ok = counts.get("in_bank", 0) >= 480 and counts.get("with_lines", 0) >= 250 and counts.get("with_pay", 0) >= 300
    (r.ok if ok else r.fail)("book: %s" % json.dumps(counts))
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
                page.goto("%s/company-book.html?nocache=%d#t=AAPL" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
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
            good = v.get("t") == "AAPL" and v.get("lines", 0) >= 5 and v.get("places", 0) >= 3 and v.get("pay", 0) >= 3 and v.get("ceo", 0) >= 10 and v.get("sp", 0) >= 5 and not v.get("nan")
            (r.ok if good else r.fail)("%s: Apple lines %s, places %s, pay rows %s, CEO board %s, S&P regions %s, listings %s" % (
                name, v.get("lines"), v.get("places"), v.get("pay"), v.get("ceo"), v.get("sp"), v.get("ipo")))
            if not good:
                fails.append(name)
            if name == "desktop" and good:
                page.fill("#cb-pick", "JNJ")
                page.press("#cb-pick", "Enter")
                page.wait_for_timeout(2500)
                t2 = safe_eval(page, "() => document.body.getAttribute('data-cb-t') + ' ' + document.getElementById('cb-co-h').textContent")
                (r.ok if t2 and t2.startswith("JNJ") else r.fail)("desktop: typing JNJ opens it (%s)" % t2)
                if not (t2 and t2.startswith("JNJ")):
                    fails.append("pick")
            if (v.get("wide") or 0) > 4:
                r.warn("%s: page is %s px wider than the screen" % (name, v.get("wide")))
            if errs:
                fails.append("%s: page errors %s" % (name, errs[:3]))
            ctx.close()
        br.close()
    if fails:
        r.fail("; ".join(fails))
        sys.exit(1)
    r.ok("company book live")
