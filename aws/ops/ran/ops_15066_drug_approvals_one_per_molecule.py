"""Drug approvals (justhodl-drug-approvals 1.0.0): first run (openFDA Drugs@FDA), read back data/drug-approvals.json, enable nothing else,
then drug-approvals.html on desktop and phone through the site door as the app. Writes only the engine's own document."""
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

FN = "justhodl-drug-approvals"
BASE = "https://justhodl.ai"
JS = ("() => { const b = document.body.getAttribute('data-da-ready'); if (b === 'error') return JSON.stringify({error: document.getElementById('da-status').textContent});"
      " if (b !== '1') return null;"
      " return JSON.stringify({years: document.querySelectorAll('#da-hist rect[data-da-y]').length, rows: document.querySelectorAll('#da-years tbody tr').length,"
      " co: document.querySelectorAll('#da-companies tr[data-da-t]').length, recent: document.querySelectorAll('#da-recent tr[data-da-k]').length,"
      " months: document.querySelectorAll('#da-months rect[data-da-m]').length, cls: document.querySelectorAll('#da-classes tbody tr').length,"
      " first: (document.querySelector('#da-companies tr[data-da-t]') || {textContent: ''}).textContent.slice(0, 90),"
      " tiles: document.getElementById('da-tiles').textContent.slice(0, 320), status: document.getElementById('da-status').textContent, read: document.getElementById('da-read').textContent,"
      " nan: /NaN|undefined/.test(document.body.innerText), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}); }")

with report("ops_15066_drug_approvals_one_per_molecule") as r:
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=320, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    for k in range(60):
        try:
            c = lam.get_function(FunctionName=FN)["Configuration"]
            if c.get("State") == "Active" and c.get("LastUpdateStatus") == "Successful" and c.get("LastModified", "") >= "2026-12-30T09:43":
                break
        except Exception as e:  # noqa: BLE001
            r.log("not deployed yet (%s)" % type(e).__name__)
        time.sleep(20)
    else:
        r.fail("engine not deployed")
        sys.exit(1)
    for n_run in (1, 2):
        t0 = time.time()
        out = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}", LogType="Tail")
        tail = base64.b64decode(out.get("LogResult") or b"").decode("utf-8", "replace")
        for line in tail.splitlines()[-10:]:
            if line.strip() and not line.startswith(("START", "END", "XRAY")):
                r.log("log: " + line[:300])
        body = json.loads(out["Payload"].read() or b"{}")
        r.log("run %d in %.0f s: %s" % (n_run, time.time() - t0, json.dumps(body)[:400]))
        if not out.get("FunctionError"):
            break
        time.sleep(20)
    else:
        r.fail(str(body)[:400])
        sys.exit(1)
    raw = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/drug-approvals.json")["Body"].read()
    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    r.log("read: %s" % doc.get("read"))
    r.log("ytd %s, uses %s, export %s" % (doc.get("ytd"), doc.get("ytd_uses"), doc.get("export_date")))
    r.log("years %s" % [y[:3] + [y[4], y[5], y[7]] for y in doc.get("years") or []])
    r.log("companies %s" % [(c["t"], c["novel_1y"], c["uses_1y"], c["novel_5y"], c["novel_2000"], c["last_brand"]) for c in doc.get("companies") or []])
    r.log("recent %d: %s" % (len(doc.get("recent") or []), (doc.get("recent") or [])[:12]))
    r.log("classes %s" % (doc.get("classes") or [])[:12])
    r.log("novel in recent: %s" % [(x[0], x[2], x[3], x[4]) for x in doc.get("recent") or [] if x[1] == "novel"][:30])
    r.log("months %s" % (doc.get("months") or [])[-6:])
    ys = doc.get("years") or []
    ok = len(ys) >= 40 and len(doc.get("companies") or []) >= 8 and len(doc.get("recent") or []) >= 5 and 20 <= (doc.get("ytd") or [0])[0] <= 120
    (r.ok if ok else r.fail)("drug approvals read back")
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
                page.goto("%s/drug-approvals.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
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
            good = v.get("years", 0) >= 40 and v.get("co", 0) >= 8 and v.get("recent", 0) >= 5 and v.get("months", 0) >= 30 and not v.get("nan")
            (r.ok if good else r.fail)("%s: %s years, %s companies (first %s), %s recent, %s months, %s classes" % (name, v.get("years"), v.get("co"), (v.get("first") or "")[:40], v.get("recent"), v.get("months"), v.get("cls")))
            if not good:
                fails.append(name)
            if name == "desktop" and good:
                page.click("button[data-da-kind='sp']")
                page.wait_for_timeout(600)
                k2 = safe_eval(page, "() => document.body.getAttribute('data-da-view') + ' ' + document.querySelectorAll('#da-recent tr[data-da-k]').length")
                (r.ok if k2 and k2.startswith("sp") else r.fail)("desktop: S&P 500 filter (%s)" % k2)
            if (v.get("wide") or 0) > 4:
                r.warn("%s: page is %s px wider than the screen" % (name, v.get("wide")))
            if errs:
                fails.append("%s: page errors %s" % (name, errs[:3]))
            ctx.close()
        br.close()
    if fails:
        r.fail("; ".join(fails))
        sys.exit(1)
    r.ok("drug approvals live")
