"""Central bank tone 1.0.0 (justhodl-cb-tone): first run over every year of BIS speeches, read back data/cb-tone.json, then cb-tone.html on
desktop and phone through the site door as the app, a bank pressed and the year-change view. Writes only the engine's own documents and its private bank."""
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

FN = "justhodl-cb-tone"
SINCE = datetime(2026, 12, 30, 19, 52, tzinfo=timezone.utc)
BASE = "https://justhodl.ai"
JS = ("() => { const b = document.body.getAttribute('data-ct-ready'); if (b === 'error') return JSON.stringify({error: document.getElementById('ct-status').textContent});"
      " if (b !== '1') return null; const f = document.querySelector('#ct-rows tr[data-ct-b]');"
      " return JSON.stringify({rows: document.querySelectorAll('#ct-rows tr[data-ct-b]').length, first: f ? f.getAttribute('data-ct-b') : '', tone: document.querySelectorAll('#ct-one path[data-ct-line=tone]').length,"
      " years: document.querySelectorAll('#ct-years tr[data-ct-y]').length, tests: document.querySelectorAll('#ct-test tr[data-ct-t]').length, recent: document.querySelectorAll('#ct-recent tr[data-ct-s]').length,"
      " tiles: document.getElementById('ct-tiles').textContent.slice(0, 300), read: document.getElementById('ct-read').textContent, status: document.getElementById('ct-status').textContent,"
      " credit: document.getElementById('ct-credit').textContent.length,"
      " nan: /NaN|undefined/.test(document.body.innerText), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}); }")

with report("ops_15117_cb_tone_first_and_proof") as r:
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=920, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    for k in range(330):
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
    out = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b'{"force": true, "years": "all"}', LogType="Tail")
    tail = base64.b64decode(out.get("LogResult") or b"").decode("utf-8", "replace")
    for line in tail.splitlines()[-14:]:
        if line.strip() and not line.startswith(("START", "END", "XRAY")):
            r.log("log: " + line[:300])
    body = json.loads(out["Payload"].read() or b"{}")
    r.log("run in %.0f s: %s" % (time.time() - t0, json.dumps(body)[:500]))
    if out.get("FunctionError"):
        r.fail(str(body)[:600])
        sys.exit(1)
    raw = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/cb-tone.json")["Body"].read()
    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    r.log("read: %s" % doc.get("read"))
    r.log("newest %s counts %s" % (doc.get("newest"), doc.get("counts")))
    for row in doc["rows"][:12]:
        r.log("row %s" % json.dumps(row)[:300])
    r.log("test %s" % json.dumps(doc.get("test")))
    ok = doc["counts"]["speeches"] >= 15000 and doc["rows"][0]["b"] == "FED" and len(doc["rows"]) >= 30
    (r.ok if ok else r.fail)("central bank tone read back: %d speeches, %d banks" % (doc["counts"]["speeches"], len(doc["rows"])))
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
                page.goto("%s/cb-tone.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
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
            good = v.get("first") == "FED" and v.get("rows", 0) >= 30 and v.get("tone", 0) >= 1 and v.get("years", 0) >= 20 and v.get("tests") == 2 and v.get("recent", 0) >= 40 and v.get("credit", 0) > 50 and not v.get("nan")
            (r.ok if good else r.fail)("%s: %s rows (first %s), %s year rows, %s recent" % (name, v.get("rows"), v.get("first"), v.get("years"), v.get("recent")))
            if not good:
                fails.append(name)
            else:
                page.click("#ct-rows tr[data-ct-b='ECB']")
                page.wait_for_timeout(800)
                page.click("[data-ct-mode-b='chg']")
                k = None
                for _ in range(20):
                    k = safe_eval(page, "() => document.body.getAttribute('data-ct-pick') + ' | ' + document.body.getAttribute('data-ct-mode') + ' | ' + document.getElementById('ct-one-h').textContent + ' | ' + document.querySelectorAll('#ct-one path[data-ct-line]').length")
                    if k and k.startswith("ECB | chg"):
                        break
                    page.wait_for_timeout(500)
                (r.ok if k and k.startswith("ECB | chg") and "European" in k else r.fail)("%s: ECB pressed, change on a year drawn (%s)" % (name, k))
                if not (k and k.startswith("ECB | chg")):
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
    r.ok("central bank tone live")
