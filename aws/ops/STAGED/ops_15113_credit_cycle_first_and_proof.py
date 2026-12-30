"""Credit cycle 1.0.0 (justhodl-credit-cycle): first run from the BIS bulk files, read back data/credit-cycle.json and the bank refresh, then
credit-cycle.html on desktop and phone through the site door as the app, a country pressed and the year-change view."""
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

FN = "justhodl-credit-cycle"
SINCE = datetime(2026, 12, 30, 19, 35, tzinfo=timezone.utc)
BASE = "https://justhodl.ai"
JS = ("() => { const b = document.body.getAttribute('data-cc-ready'); if (b === 'error') return JSON.stringify({error: document.getElementById('cc-status').textContent});"
      " if (b !== '1') return null; const f = document.querySelector('#cc-rows tr[data-cc-a]');"
      " return JSON.stringify({rows: document.querySelectorAll('#cc-rows tr[data-cc-a]').length, first: f ? f.getAttribute('data-cc-a') : '', lines: document.querySelectorAll('#cc-one path[data-cc-line]').length,"
      " heat: document.querySelectorAll('#cc-heat tr[data-cc-hy]').length, tests: document.querySelectorAll('#cc-test tr[data-cc-t]').length, eps: document.querySelectorAll('#cc-ep tr[data-cc-ep]').length,"
      " tiles: document.getElementById('cc-tiles').textContent.slice(0, 300), read: document.getElementById('cc-read').textContent, status: document.getElementById('cc-status').textContent,"
      " credit: document.getElementById('cc-credit').textContent.length,"
      " nan: /NaN|undefined/.test(document.body.innerText), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}); }")

with report("ops_15113_credit_cycle_first_and_proof") as r:
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=620, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    for k in range(150):
        try:
            c = lam.get_function(FunctionName=FN)["Configuration"]
            lm = datetime.strptime(c["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
            if c.get("State") == "Active" and c.get("LastUpdateStatus") == "Successful" and lm >= SINCE:
                break
        except Exception as e:  # noqa: BLE001
            r.log("not deployed yet (%s)" % type(e).__name__)
        time.sleep(20)
    else:
        r.fail("engine not deployed")
        sys.exit(1)
    t0 = time.time()
    out = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b'{"force": true}', LogType="Tail")
    tail = base64.b64decode(out.get("LogResult") or b"").decode("utf-8", "replace")
    for line in tail.splitlines()[-14:]:
        if line.strip() and not line.startswith(("START", "END", "XRAY")):
            r.log("log: " + line[:300])
    body = json.loads(out["Payload"].read() or b"{}")
    r.log("run in %.0f s: %s" % (time.time() - t0, json.dumps(body)[:500]))
    if out.get("FunctionError"):
        r.fail(str(body)[:600])
        sys.exit(1)
    raw = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/credit-cycle.json")["Body"].read()
    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    r.log("read: %s" % doc.get("read"))
    r.log("newest %s counts %s" % (doc.get("newest"), doc.get("counts")))
    for row in doc["rows"][:12]:
        r.log("row %s" % json.dumps(row)[:300])
    r.log("test %s" % json.dumps(doc.get("test")))
    st = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/credit-cycle/_state.json")["Body"].read())
    r.log("bank refresh %s" % st.get("bank"))
    ok = doc["counts"]["countries"] >= 40 and doc["newest"] >= "2026-Q1" and doc["rows"][0]["a"] == "US"
    (r.ok if ok else r.fail)("credit cycle read back: %d countries, newest %s" % (doc["counts"]["countries"], doc["newest"]))
    if not ok:
        sys.exit(1)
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
            for attempt in range(40):
                page.goto("%s/credit-cycle.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                for _ in range(60):
                    got = safe_eval(page, JS)
                    if got:
                        break
                    page.wait_for_timeout(500)
                if got and '"error"' not in got:
                    break
                r.log("%s: not there yet (%s, %s)" % (name, page.title()[:80], (got or "")[:120]))
                time.sleep(25)
            r.log("%s %s" % (name, got))
            v = json.loads(got) if got else {}
            good = v.get("first") == "US" and v.get("rows", 0) >= 40 and v.get("lines", 0) >= 2 and v.get("heat", 0) >= 30 and v.get("tests") == 4 and v.get("eps", 0) >= 40 and v.get("credit", 0) > 50 and not v.get("nan")
            (r.ok if good else r.fail)("%s: %s rows (first %s), %s lines, %s heat rows, %s episodes" % (name, v.get("rows"), v.get("first"), v.get("lines"), v.get("heat"), v.get("eps")))
            if not good:
                fails.append(name)
            else:
                page.click("#cc-rows tr[data-cc-a='JP']")
                page.wait_for_timeout(800)
                page.click("[data-cc-mode-b='chg']")
                k = None
                for _ in range(20):
                    k = safe_eval(page, "() => document.body.getAttribute('data-cc-pick') + ' | ' + document.body.getAttribute('data-cc-mode') + ' | ' + document.getElementById('cc-one-h').textContent + ' | ' + document.querySelectorAll('#cc-one path[data-cc-line]').length")
                    if k and k.startswith("JP | chg"):
                        break
                    page.wait_for_timeout(500)
                (r.ok if k and k.startswith("JP | chg") and "Japan" in k else r.fail)("%s: Japan pressed, change on a year drawn (%s)" % (name, k))
                if not (k and k.startswith("JP | chg")):
                    fails.append(name + " press")
            if (v.get("wide") or 0) > 4:
                r.warn("%s: page is %s px wider than the screen" % (name, v.get("wide")))
            if errs:
                fails.append("%s: page errors %s" % (name, errs[:3]))
            ctx.close()
        br.close()
    if fails:
        r.fail("; ".join(fails))
        sys.exit(1)
    r.ok("credit cycle live")
