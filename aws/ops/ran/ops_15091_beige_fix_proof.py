"""Beige Book 1.0.1: one run (reads the reports laid out without paragraphs, S&P 500 history in pieces back to 1970), read back the test,
then beige-book.html on desktop and phone through the site door as the app, a topic pressed. Writes only the engine's own bank and document."""
from pathlib import Path
import base64
import gzip
import importlib.util
from datetime import datetime, timezone
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
from ops_report import report  # noqa: E402
import door_browser as DOOR  # noqa: E402

BASE = "https://justhodl.ai"
JS = ("() => { const b = document.body.getAttribute('data-bb-ready'); if (b === 'error') return JSON.stringify({error: document.getElementById('bb-status').textContent});"
      " if (b !== '1') return null;"
      " return JSON.stringify({pts: document.querySelectorAll('#bb-line circle[data-bb-pt]').length, rec: document.querySelectorAll('#bb-line rect[data-bb-rec]').length,"
      " bars: document.querySelectorAll('#bb-yoy rect[data-bb-bar]').length, dist: document.querySelectorAll('#bb-dist tr[data-bb-d]').length, topic: document.body.getAttribute('data-bb-topic'),"
      " test: document.getElementById('bb-test').textContent.slice(0, 400), tiles: document.getElementById('bb-tiles').textContent.slice(0, 300), status: document.getElementById('bb-status').textContent,"
      " nan: /NaN|undefined/.test(document.body.innerText), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}); }")

with report("ops_15091_beige_fix_proof") as r:
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=920, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    since = datetime(2026, 12, 30, 16, 48, tzinfo=timezone.utc)
    for k in range(60):
        c = lam.get_function(FunctionName="justhodl-beige-book")["Configuration"]
        lm = datetime.strptime(c["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
        if c.get("State") == "Active" and c.get("LastUpdateStatus") == "Successful" and lm >= since:
            break
        time.sleep(20)
    else:
        r.fail("beige book 1.0.1 not deployed")
        sys.exit(1)
    out = lam.invoke(FunctionName="justhodl-beige-book", InvocationType="RequestResponse", Payload=b"{}", LogType="Tail")
    tail = base64.b64decode(out.get("LogResult") or b"").decode("utf-8", "replace")
    for line in tail.splitlines()[-14:]:
        if line.strip() and not line.startswith(("START", "END", "XRAY")):
            r.log("log: " + line[:400])
    body = json.loads(out["Payload"].read() or b"{}")
    r.log("run: %s" % json.dumps(body)[:400])
    if out.get("FunctionError"):
        r.fail(str(body)[:500])
        sys.exit(1)
    raw = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/beige-book.json")["Body"].read()
    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    r.log("read: %s" % doc.get("read"))
    r.log("coverage %s" % doc.get("coverage"))
    r.log("test %s" % json.dumps(doc.get("test")))
    s = doc.get("series") or []
    r.log("scored 1996: %s" % sorted(x[0] for x in s if x[0].startswith("1996")))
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
                page.goto("%s/beige-book.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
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
            good = v.get("pts", 0) >= 400 and v.get("rec", 0) >= 6 and v.get("dist") == 12 and v.get("bars", 0) >= 300 and v.get("topic") and not v.get("nan")
            (r.ok if good else r.fail)("%s: %s reports, %s recession bands, %s districts, %s yearly bars" % (name, v.get("pts"), v.get("rec"), v.get("dist"), v.get("bars")))
            if not good:
                fails.append(name)
            else:
                page.click("#bb-chips button[data-bb-t='prices']")
                k = None
                for _ in range(10):
                    k = safe_eval(page, "() => document.body.getAttribute('data-bb-topic') + ' ' + document.querySelectorAll('#bb-topic circle[data-bb-pt]').length")
                    if k and k.startswith("prices"):
                        break
                    page.wait_for_timeout(400)
                (r.ok if k and k.startswith("prices") else r.fail)("%s: the prices topic draws (%s)" % (name, k))
                if not (k and k.startswith("prices")):
                    fails.append(name + " topic")
            if (v.get("wide") or 0) > 4:
                r.warn("%s: page is %s px wider than the screen" % (name, v.get("wide")))
            if errs:
                fails.append("%s: page errors %s" % (name, errs[:3]))
            ctx.close()
        br.close()
    if fails:
        r.fail("; ".join(fails))
        sys.exit(1)
    r.ok("beige book live")
