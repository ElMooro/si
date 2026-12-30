"""GDP breakdown 1.0.0 (justhodl-gdp-breakdown): first run (BEA contributions since 1947, GDPNow, through FRED), read back data/gdp-breakdown.json,
then gdp.html on desktop and phone through the site door as the app, net exports pressed and the whole span drawn."""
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

FN = "justhodl-gdp-breakdown"
SINCE = datetime(2026, 12, 30, 21, 0, tzinfo=timezone.utc)
BASE = "https://justhodl.ai"
JS = ("() => { const b = document.body.getAttribute('data-gd-ready'); if (b === 'error') return JSON.stringify({error: document.getElementById('gd-status').textContent});"
      " if (b !== '1') return null;"
      " return JSON.stringify({rows: document.querySelectorAll('#gd-parts tr[data-gd-c]').length, bars: document.querySelectorAll('#gd-stack rect[data-gd-q]').length, line: document.querySelectorAll('#gd-one path[data-gd-line]').length,"
      " growth: document.querySelectorAll('#gd-growth tr[data-gd-g]').length, years: document.querySelectorAll('#gd-years rect[data-gd-y]').length, test: document.querySelectorAll('#gd-test tr[data-gd-t]').length,"
      " tiles: document.getElementById('gd-tiles').textContent.slice(0, 300), read: document.getElementById('gd-read').textContent, status: document.getElementById('gd-status').textContent,"
      " nan: /NaN|undefined/.test(document.body.innerText), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}); }")

with report("ops_15128_gdp_first_and_proof") as r:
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
    raw = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/gdp-breakdown.json")["Body"].read()
    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    r.log("read: %s" % doc.get("read"))
    r.log("newest %s gdp %s" % (doc.get("newest"), doc.get("gdp")))
    for row in doc["rows"][:6]:
        r.log("row %s" % json.dumps({k: row.get(k) for k in ("c", "n", "q", "v", "avg4", "long")}))
    r.log("test %s" % json.dumps(doc.get("test")))
    ok = len(doc["rows"]) >= 20 and len(doc["stack"]) == 5 and len(doc["years"]) >= 90 and len(doc["growth"]) >= 5
    (r.ok if ok else r.fail)("GDP breakdown read back: %d parts, newest %s" % (len(doc["rows"]), doc["newest"]))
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
                page.goto("%s/gdp.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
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
            good = v.get("rows", 0) >= 20 and v.get("bars") == 40 and v.get("line", 0) >= 1 and v.get("growth", 0) >= 5 and v.get("years", 0) >= 90 and v.get("test") == 2 and not v.get("nan")
            (r.ok if good else r.fail)("%s: %s parts, %s quarters stacked, %s years" % (name, v.get("rows"), v.get("bars"), v.get("years")))
            if not good:
                fails.append(name)
            else:
                page.click("#gd-parts tr[data-gd-c='A019RY2Q224SBEA']")
                page.wait_for_timeout(800)
                page.click("[data-gd-span='all']")
                k = None
                for _ in range(20):
                    k = safe_eval(page, "() => document.body.getAttribute('data-gd-pick') + ' | ' + document.getElementById('gd-one-h').textContent + ' | ' + document.querySelectorAll('#gd-stack rect[data-gd-q]').length")
                    if k and k.startswith("A019RY2Q224SBEA") and int(k.split(" | ")[-1]) > 300:
                        break
                    page.wait_for_timeout(500)
                ok2 = bool(k) and k.startswith("A019RY2Q224SBEA") and "Net exports" in k and int(k.split(" | ")[-1]) > 300
                (r.ok if ok2 else r.fail)("%s: net exports pressed, whole span drawn (%s)" % (name, k))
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
    r.ok("GDP breakdown live")
