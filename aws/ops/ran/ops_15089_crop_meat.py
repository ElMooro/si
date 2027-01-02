"""Crop book 1.1.0 (livestock, meat and dairy from the same USDA file): rebuild, read back the meat board, then crops.html on desktop and
phone through the site door as the app, a meat line pressed. Writes only the crop book's own documents."""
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

BASE = "https://justhodl.ai"
JS = ("() => { const b = document.body.getAttribute('data-cr-ready'); if (b === 'error') return JSON.stringify({error: document.getElementById('cr-status').textContent});"
      " if (b !== '1' || !document.querySelector('#cr-meat-svg rect[data-cr-mbar]')) return null;"
      " return JSON.stringify({crops: document.querySelectorAll('#cr-board tr[data-cr-k]').length, meat: document.querySelectorAll('#cr-meat tr[data-cr-m]').length,"
      " m: document.body.getAttribute('data-cr-m'), mbars: document.querySelectorAll('#cr-meat-svg rect[data-cr-mbar]').length, sheet: document.querySelectorAll('#cr-meat-sheet tbody tr').length,"
      " who: document.querySelectorAll('#cr-meat-who tr').length, board: document.getElementById('cr-meat').textContent.slice(0, 300),"
      " nan: /NaN|undefined/.test(document.body.innerText), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}); }")

with report("ops_15089_crop_meat") as r:
    import boto3
    from botocore.config import Config
    from datetime import datetime, timezone
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=620, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    since = datetime(2026, 12, 30, 15, 25, tzinfo=timezone.utc)
    for k in range(60):
        c = lam.get_function(FunctionName="justhodl-crop-book")["Configuration"]
        lm = datetime.strptime(c["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
        if c.get("State") == "Active" and c.get("LastUpdateStatus") == "Successful" and lm >= since:
            break
        time.sleep(20)
    else:
        r.fail("crop book 1.1.0 not deployed")
        sys.exit(1)
    out = lam.invoke(FunctionName="justhodl-crop-book", InvocationType="RequestResponse", Payload=b'{"force": true}', LogType="Tail")
    tail = base64.b64decode(out.get("LogResult") or b"").decode("utf-8", "replace")
    for line in tail.splitlines()[-8:]:
        if line.strip() and not line.startswith(("START", "END", "XRAY")):
            r.log("log: " + line[:300])
    body = json.loads(out["Payload"].read() or b"{}")
    r.log("run: %s" % json.dumps(body)[:400])
    if out.get("FunctionError"):
        r.fail(str(body)[:500])
        sys.exit(1)
    raw = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/crop-book.json")["Body"].read()
    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    for m in doc.get("meat_board") or []:
        r.log("meat %s" % m)
    raw = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/crop-book/c/cattle.json")["Body"].read()
    cat = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    r.log("cattle rows %d from %s; herds %s; us %s" % (len(cat["rows"]), cat["rows"][0]["y"], [(x["n"], x["v"]) for x in cat["herds"][:5]], cat["us"][-2:]))
    if len(doc.get("meat_board") or []) < 6:
        r.fail("too few meat lines")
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
            good = v.get("crops", 0) >= 10 and v.get("meat", 0) >= 6 and v.get("mbars", 0) >= 25 and v.get("sheet", 0) >= 4 and not v.get("nan")
            (r.ok if good else r.fail)("%s: %s crops, %s meat lines, %s years for %s" % (name, v.get("crops"), v.get("meat"), v.get("mbars"), v.get("m")))
            if not good:
                fails.append(name)
            else:
                page.click("#cr-meat tr[data-cr-m='cattle']")
                k = None
                for _ in range(20):
                    k = safe_eval(page, "() => document.body.getAttribute('data-cr-m') + ' ' + document.querySelectorAll('#cr-meat-who tr').length")
                    if k and k.startswith("cattle"):
                        break
                    page.wait_for_timeout(500)
                (r.ok if k and k.startswith("cattle") else r.fail)("%s: pressing the cattle herd opens it (%s)" % (name, k))
                if not (k and k.startswith("cattle")):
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
    r.ok("livestock, meat and dairy live in the crop book")
