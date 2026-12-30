"""Drought book 1.0.0 (justhodl-drought-book): first run over the whole history since 2000, read back data/drought-book.json, then
drought.html on desktop and phone through the site door as the app, a state pressed. Writes only the engine's own documents."""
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

FN = "justhodl-drought-book"
SINCE = datetime(2026, 12, 30, 17, 45, tzinfo=timezone.utc)
BASE = "https://justhodl.ai"
JS = ("() => { const b = document.body.getAttribute('data-dr-ready'); if (b === 'error') return JSON.stringify({error: document.getElementById('dr-status').textContent});"
      " if (b !== '1') return null;"
      " return JSON.stringify({tiles: document.querySelectorAll('#dr-map g[data-dr-s]').length, states: document.querySelectorAll('#dr-states tr[data-dr-s]').length,"
      " first: (document.querySelector('#dr-states tr[data-dr-s]') || {getAttribute: () => ''}).getAttribute('data-dr-s'), belts: document.querySelectorAll('#dr-belts tr[data-dr-b]').length,"
      " lines: document.querySelectorAll('#dr-hist path').length, bl: document.querySelectorAll('#dr-belt-lines path').length, years: document.querySelectorAll('#dr-years tbody tr').length,"
      " tests: document.querySelectorAll('#dr-test tr[data-dr-t]').length, read: document.getElementById('dr-read').textContent, status: document.getElementById('dr-status').textContent,"
      " nan: /NaN|undefined/.test(document.body.innerText), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}); }")

with report("ops_15100_drought_first_and_proof") as r:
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
    out = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b'{"fresh": true}', LogType="Tail")
    tail = base64.b64decode(out.get("LogResult") or b"").decode("utf-8", "replace")
    for line in tail.splitlines()[-14:]:
        if line.strip() and not line.startswith(("START", "END", "XRAY")):
            r.log("log: " + line[:300])
    body = json.loads(out["Payload"].read() or b"{}")
    r.log("run in %.0f s: %s" % (time.time() - t0, json.dumps(body)[:500]))
    if out.get("FunctionError"):
        r.fail(str(body)[:600])
        sys.exit(1)
    raw = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/drought-book.json")["Body"].read()
    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    r.log("read: %s" % doc.get("read"))
    r.log("national %s" % doc.get("national"))
    for row in doc["states"][:10]:
        r.log("state %s" % row)
    for row in doc["belts"]:
        r.log("belt %s" % row)
    for b, t in doc["tests"].items():
        r.log("test %s: %s" % (b, json.dumps(t)))
    for y in doc["years"]:
        r.log("year %s" % y)
    r.log("weeks %d from %s; official DSCI %s" % (len(doc["series"]["d1"]["w"]), doc.get("first_week"), list(doc.get("dsci_official", {}).items())[-2:]))
    ok = len(doc["states"]) == 48 and len(doc["belts"]) == 4 and len(doc["series"]["d1"]["w"]) >= 1300
    (r.ok if ok else r.fail)("drought book read back: %d states, %d belts, %d weeks" % (len(doc["states"]), len(doc["belts"]), len(doc["series"]["d1"]["w"])))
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
                page.goto("%s/drought.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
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
            good = v.get("tiles") == 48 and v.get("states") == 49 and v.get("first") == "US" and v.get("belts") == 4 and v.get("lines", 0) >= 2 and v.get("bl", 0) >= 4 and v.get("tests", 0) >= 6 and not v.get("nan")
            (r.ok if good else r.fail)("%s: %s tiles, %s table rows (first %s), %s belts, %s years" % (name, v.get("tiles"), v.get("states"), v.get("first"), v.get("belts"), v.get("years")))
            if not good:
                fails.append(name)
            else:
                page.click("#dr-states tr[data-dr-s='TX']")
                k = None
                for _ in range(20):
                    k = safe_eval(page, "() => document.body.getAttribute('data-dr-state') + ' | ' + ((document.getElementById('dr-one-h') || {}).textContent || '') + ' | ' + document.querySelectorAll('#dr-one path').length")
                    if k and k.startswith("TX"):
                        break
                    page.wait_for_timeout(500)
                (r.ok if k and k.startswith("TX") and "Texas" in k else r.fail)("%s: pressing Texas draws its weeks (%s)" % (name, k))
                page.click("[data-dr-mode-b='yoy']")
                page.wait_for_timeout(600)
                m = safe_eval(page, "() => document.body.getAttribute('data-dr-mode')")
                (r.ok if m == "yoy" else r.fail)("%s: change on a year view (%s)" % (name, m))
                if not (k and k.startswith("TX")) or m != "yoy":
                    fails.append(name + " presses")
            if (v.get("wide") or 0) > 4:
                r.warn("%s: page is %s px wider than the screen" % (name, v.get("wide")))
            if errs:
                fails.append("%s: page errors %s" % (name, errs[:3]))
            ctx.close()
        br.close()
    if fails:
        r.fail("; ".join(fails))
        sys.exit(1)
    r.ok("drought book live")
