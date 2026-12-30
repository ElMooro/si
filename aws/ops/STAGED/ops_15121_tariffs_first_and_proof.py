"""US tariff tracker 1.0.0 (justhodl-tariffs): first full run (Census since 2013, Treasury customs since 2005, BEA), read back data/tariffs.json,
then tariffs.html on desktop and phone through the site door as the app, China pressed and the year-change view."""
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

FN = "justhodl-tariffs"
SINCE = datetime(2026, 12, 30, 20, 16, tzinfo=timezone.utc)
BASE = "https://justhodl.ai"
JS = ("() => { const b = document.body.getAttribute('data-tf-ready'); if (b === 'error') return JSON.stringify({error: document.getElementById('tf-status').textContent});"
      " if (b !== '1') return null; const f = document.querySelector('#tf-co tr[data-tf-c]');"
      " return JSON.stringify({rows: document.querySelectorAll('#tf-co tr[data-tf-c]').length, first: f ? f.getAttribute('data-tf-c') : '', line: document.querySelectorAll('#tf-one path[data-tf-line]').length,"
      " prod: document.querySelectorAll('#tf-pr tr[data-tf-p]').length, long: document.querySelectorAll('#tf-long path[data-tf-line]').length, dts: document.querySelectorAll('#tf-dts rect[data-tf-dm]').length,"
      " tiles: document.getElementById('tf-tiles').textContent.slice(0, 300), read: document.getElementById('tf-read').textContent, status: document.getElementById('tf-status').textContent,"
      " nan: /NaN|undefined/.test(document.body.innerText), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}); }")

with report("ops_15121_tariffs_first_and_proof") as r:
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=920, retries={"max_attempts": 0}))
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
    out = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b'{"force": true, "full": true}', LogType="Tail")
    tail = base64.b64decode(out.get("LogResult") or b"").decode("utf-8", "replace")
    for line in tail.splitlines()[-14:]:
        if line.strip() and not line.startswith(("START", "END", "XRAY")):
            r.log("log: " + line[:300])
    body = json.loads(out["Payload"].read() or b"{}")
    r.log("run in %.0f s: %s" % (time.time() - t0, json.dumps(body)[:500]))
    if out.get("FunctionError"):
        r.fail(str(body)[:600])
        sys.exit(1)
    raw = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/tariffs.json")["Body"].read()
    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    r.log("read: %s" % doc.get("read"))
    r.log("newest %s counts %s" % (doc.get("newest"), doc.get("counts")))
    for row in doc["rows"][:8]:
        r.log("row %s" % json.dumps(row)[:300])
    ok = doc["counts"]["countries"] >= 150 and doc["rows"][0]["k"] == "-" and len(doc["long"]) > 200 and doc.get("dts")
    (r.ok if ok else r.fail)("tariffs read back: %d countries, newest %s" % (doc["counts"]["countries"], doc["newest"]))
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
                page.goto("%s/tariffs.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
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
            good = v.get("first") == "-" and v.get("rows", 0) >= 150 and v.get("line", 0) >= 1 and v.get("prod", 0) >= 90 and v.get("long", 0) >= 1 and v.get("dts", 0) >= 60 and not v.get("nan")
            (r.ok if good else r.fail)("%s: %s rows (first %s), %s products, %s customs months" % (name, v.get("rows"), v.get("first"), v.get("prod"), v.get("dts")))
            if not good:
                fails.append(name)
            else:
                page.click("#tf-co tr[data-tf-c='5700']")
                page.wait_for_timeout(800)
                page.click("[data-tf-mode-b='chg']")
                k = None
                for _ in range(20):
                    k = safe_eval(page, "() => document.body.getAttribute('data-tf-pick') + ' | ' + document.body.getAttribute('data-tf-mode') + ' | ' + document.getElementById('tf-one-h').textContent + ' | ' + document.querySelectorAll('#tf-one path[data-tf-line]').length")
                    if k and k.startswith("c:5700 | chg"):
                        break
                    page.wait_for_timeout(500)
                (r.ok if k and k.startswith("c:5700 | chg") and "China" in k else r.fail)("%s: China pressed, change on a year drawn (%s)" % (name, k))
                if not (k and k.startswith("c:5700 | chg")):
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
    r.ok("tariff tracker live")
