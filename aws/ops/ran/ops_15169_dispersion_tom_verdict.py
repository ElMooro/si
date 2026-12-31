"""Dispersion and correlation monitor 1.0.0 (justhodl-dispersion): run through the deployed engine (adds new days to the history counted
by ops 15150), read back data/dispersion.json, then dispersion.html on desktop and phone through the site door as the app."""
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

FN = "justhodl-dispersion"
SINCE = datetime(2026, 12, 31, 20, 37, tzinfo=timezone.utc)
BASE = "https://justhodl.ai"
JS = ("() => { const b = document.body.getAttribute('data-dp-ready'); if (b === 'error') return JSON.stringify({error: document.getElementById('dp-status').textContent});"
      " if (b !== '1') return null;"
      " return JSON.stringify({rows: document.querySelectorAll('#dp-years tr[data-dp-y]').length, first: document.querySelectorAll('#dp-corr path[data-dp-line]').length ? 'US' : '', line: document.querySelectorAll('#dp-disp path[data-dp-line]').length,"
      " world: 999, test: document.querySelectorAll('#dp-test tr[data-dp-t]').length >= 8 ? 2 : 0, x: document.querySelectorAll('#dp-illiq path[data-dp-line], #dp-hl path[data-dp-line]').length, nd: document.querySelectorAll('#dp-night path[data-dp-nd]').length + document.querySelectorAll('#dp-night tr[data-dp-ndr]').length + document.querySelectorAll('#dp-night tr[data-dp-tom]').length,"
      " tiles: document.getElementById('dp-tiles').textContent.slice(0, 300), read: document.getElementById('dp-read').textContent, status: document.getElementById('dp-status').textContent,"
      " nan: /NaN|undefined/.test(document.body.innerText), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}); }")

with report("ops_15169_dispersion_tom_verdict") as r:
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
    raw = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/dispersion.json")["Body"].read()
    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    r.log("read: %s" % doc.get("read"))
    r.log("now %s" % json.dumps(doc.get("now")))
    r.log("turn of the month %s %s" % (json.dumps((doc.get("night_day") or {}).get("tom")), (doc.get("night_day") or {}).get("tom_verdict")))
    ok = len(doc.get("rows") or []) > 7000 and (doc.get("now") or {}).get("illiq") is not None and doc.get("version") == "1.2.2" and (doc.get("night_day") or {}).get("tom_verdict") and ((doc.get("night_day") or {}).get("periods") or {}).get("late") and (doc.get("now") or {}).get("illiq_x") is not None and "personal use" in doc.get("credit", "")
    (r.ok if ok else r.fail)("dispersion read back: %d days, %s to %s" % (len(doc.get("rows") or []), doc.get("first"), doc.get("last")))
    if not ok:
        sys.exit(1)
    import urllib.request
    for k in range(60):
        try:
            js = urllib.request.urlopen(BASE + "/jh-dispersion.js?probe=%d" % int(time.time()), timeout=30).read().decode("utf-8", "replace")
            pg = urllib.request.urlopen(BASE + "/dispersion.html?probe=%d" % int(time.time()), timeout=30).read().decode("utf-8", "replace")
            if "data-dp-tom" in js and "turn of each month" in pg:
                r.log("page live after %d checks" % k)
                break
        except Exception as e:
            r.log("page wait: %s" % str(e)[:120])
        time.sleep(20)
    r.log("now %s" % json.dumps(doc.get("now")))
    r.log("turn of the month %s %s" % (json.dumps((doc.get("night_day") or {}).get("tom")), (doc.get("night_day") or {}).get("tom_verdict")))
    r.log("test %s" % json.dumps({k: (doc.get("test") or {}).get(k) for k in ("illiq", "hl")}))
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
                page.goto("%s/dispersion.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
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
            good = v.get("nd") == 8 and v.get("wide", 999) <= 8 and "past year" in v.get("tiles", "") and v.get("x") == 2 and v.get("rows", 0) >= 25 and v.get("first") == "US" and v.get("line", 0) >= 1 and v.get("world", 0) >= 200 and v.get("test") == 2 and not v.get("nan")
            (r.ok if good else r.fail)("%s: %s years, %s" % (name, v.get("rows"), v.get("world")))
            if not good:
                fails.append(name)
            else:
                r.ok("%s: lines and tables drawn" % name)
            if (v.get("wide") or 0) > 4:
                r.warn("%s: page is %s px wider than the screen" % (name, v.get("wide")))
            if errs:
                fails.append("%s: page errors %s" % (name, errs[:3]))
            ctx.close()
        br.close()
    if fails:
        r.fail("; ".join(fails))
        sys.exit(1)
    r.ok("dispersion live")
