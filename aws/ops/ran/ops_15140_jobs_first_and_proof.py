"""Jobs breakdown 1.0.0 (justhodl-jobs-breakdown): first run (BLS payrolls by industry since 1990, totals since 1939, pay, hours, household
survey), read back data/jobs-breakdown.json, then jobs.html on desktop and phone through the site door as the app, hospitals pressed and the
whole span drawn."""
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

FN = "justhodl-jobs-breakdown"
SINCE = datetime(2026, 12, 31, 4, 28, tzinfo=timezone.utc)
BASE = "https://justhodl.ai"
JS = ("() => { const b = document.body.getAttribute('data-jb-ready'); if (b === 'error') return JSON.stringify({error: document.getElementById('jb-status').textContent});"
      " if (b !== '1') return null; const f = document.querySelector('#jb-items tr[data-jb-c]');"
      " return JSON.stringify({rows: document.querySelectorAll('#jb-items tr[data-jb-c]').length, first: f ? f.getAttribute('data-jb-c') : '', line: document.querySelectorAll('#jb-one path[data-jb-line]').length,"
      " breadth: document.querySelectorAll('#jb-breadth path[data-jb-line]').length, pay: document.querySelectorAll('#jb-pay tr[data-jb-o]').length, years: document.querySelectorAll('#jb-years rect[data-jb-y]').length, test: document.querySelectorAll('#jb-test tr[data-jb-t]').length,"
      " tiles: document.getElementById('jb-tiles').textContent.slice(0, 300), read: document.getElementById('jb-read').textContent, status: document.getElementById('jb-status').textContent,"
      " nan: /NaN|undefined/.test(document.body.innerText), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}); }")

with report("ops_15140_jobs_first_and_proof") as r:
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=320, retries={"max_attempts": 0}))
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
    raw = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/jobs-breakdown.json")["Body"].read()
    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    r.log("read: %s" % doc.get("read"))
    r.log("newest %s counts %s" % (doc.get("newest"), doc.get("counts")))
    for row in doc["rows"][:5]:
        r.log("row %s" % json.dumps({k: row.get(k) for k in ("c", "n", "m", "v", "m1", "m3", "y1", "y1p")}))
    r.log("other %s" % json.dumps(doc["other"])[:900])
    r.log("breadth %s years %s revisions %s" % (doc["breadth"][-3:], doc["years"][-3:], doc.get("revisions")))
    r.log("test %s" % json.dumps(doc.get("test")))
    ok = len(doc["rows"]) >= 75 and doc["rows"][0]["c"] == "CES0000000001" and len(doc["years"]) >= 80 and len(doc["other"]) >= 7 and len(doc["breadth"]) >= 400 and "cannot vouch" in doc.get("credit", "")
    (r.ok if ok else r.fail)("jobs breakdown read back: %d industries, %d breadth months, newest %s" % (len(doc["rows"]), len(doc["breadth"]), doc["newest"]))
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
                page.goto("%s/jobs.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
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
            good = v.get("rows", 0) >= 75 and v.get("first") == "CES0000000001" and v.get("line", 0) >= 1 and v.get("breadth", 0) >= 1 and v.get("pay", 0) >= 7 and v.get("years", 0) >= 80 and v.get("test") == 2 and not v.get("nan")
            (r.ok if good else r.fail)("%s: %s industries, %s pay rows, %s years" % (name, v.get("rows"), v.get("pay"), v.get("years")))
            if not good:
                fails.append(name)
            else:
                page.click("#jb-items tr[data-jb-c='CES6562200001']")
                page.wait_for_timeout(800)
                page.click("[data-jb-since='']")
                k = None
                for _ in range(20):
                    k = safe_eval(page, "() => document.body.getAttribute('data-jb-pick') + ' | ' + document.getElementById('jb-one-h').textContent + ' | ' + document.querySelectorAll('#jb-one path[data-jb-line]').length")
                    if k and k.startswith("CES6562200001") and k.endswith("1"):
                        break
                    page.wait_for_timeout(500)
                ok2 = bool(k) and k.startswith("CES6562200001") and "Hospitals" in k and k.endswith("1")
                (r.ok if ok2 else r.fail)("%s: hospitals pressed, whole span drawn (%s)" % (name, k))
                if not ok2:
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
    r.ok("jobs breakdown live")
