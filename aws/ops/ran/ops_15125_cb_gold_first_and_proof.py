"""Central bank gold 1.1.0 (justhodl-cb-gold, with reserves by country): first run from the IMF bank already in the system, read back data/cb-gold.json, then
cb-gold.html on desktop and phone through the site door as the app, a country pressed. Writes only the engine's own documents."""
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

FN = "justhodl-cb-gold"
SINCE = datetime(2026, 12, 30, 20, 21, tzinfo=timezone.utc)
BASE = "https://justhodl.ai"
JS = ("() => { const b = document.body.getAttribute('data-cg-ready'); if (b === 'error') return JSON.stringify({error: document.getElementById('cg-status').textContent});"
      " if (b !== '1') return null; const f = document.querySelector('#cg-co tr[data-cg-c]');"
      " return JSON.stringify({rows: document.querySelectorAll('#cg-co tr[data-cg-c]').length, first: f ? f.getAttribute('data-cg-c') : '', years: document.querySelectorAll('#cg-years rect[data-cg-y]').length,"
      " buy: document.querySelectorAll('#cg-buy [data-cg-c]').length, line: document.querySelectorAll('#cg-one path[data-cg-line]').length, tests: document.querySelectorAll('#cg-test tr[data-cg-t]').length, res: document.querySelectorAll('#cg-res tr[data-cg-r]').length,"
      " tiles: document.getElementById('cg-tiles').textContent.slice(0, 300), read: document.getElementById('cg-read').textContent, status: document.getElementById('cg-status').textContent,"
      " nan: /NaN|undefined/.test(document.body.innerText), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}); }")

with report("ops_15125_cb_gold_first_and_proof") as r:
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
    raw = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/cb-gold.json")["Body"].read()
    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    r.log("read: %s" % doc.get("read"))
    r.log("world %s" % doc.get("world"))
    for row in doc["countries"][:15]:
        r.log("country %s" % row)
    r.log("buyers %s" % [(x["n"], x["c12"], x["month"]) for x in doc["buyers"][:10]])
    r.log("sellers %s" % [(x["n"], x["c12"], x["month"]) for x in doc["sellers"][:10]])
    r.log("groups %s" % [(x["n"], x["t"], x["month"]) for x in doc["groups"]])
    r.log("price first %s last %s (%d months)" % (doc["price"][:2], doc["price"][-3:], len(doc["price"])))
    r.log("years last %s" % doc["world_years"][-12:])
    r.log("test %s" % json.dumps(doc.get("test")))
    rs = doc.get("reserves") or {}
    r.log("version %s; reserves newest %s, %d countries, %d groups; falling %s" % (doc.get("version"), rs.get("newest"), len(rs.get("countries") or []), len(rs.get("groups") or []),
          [(x["n"], x["p6"], x["bn"]) for x in (rs.get("falling") or [])]))
    for row in (rs.get("countries") or [])[:12]:
        r.log("reserves %s" % row)
    ok = len(doc["countries"]) >= 60 and doc["world"] and len(doc["world_years"]) >= 60 and doc.get("version") == "1.1.0" and len(rs.get("countries") or []) >= 60
    (r.ok if ok else r.fail)("central bank gold read back: %d countries, %d years" % (len(doc["countries"]), len(doc["world_years"])))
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
                page.goto("%s/cb-gold.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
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
            good = v.get("first") == "G001" and v.get("rows", 0) >= 60 and v.get("years", 0) >= 60 and v.get("line", 0) >= 1 and v.get("tests", 0) == 2 and v.get("res", 0) >= 60 and not v.get("nan")
            (r.ok if good else r.fail)("%s: %s rows (first %s), %s years, %s buyers" % (name, v.get("rows"), v.get("first"), v.get("years"), v.get("buy")))
            if not good:
                fails.append(name)
            else:
                page.click("#cg-co tr[data-cg-c='CHN']")
                k = None
                for _ in range(20):
                    k = safe_eval(page, "() => document.body.getAttribute('data-cg-pick') + ' | ' + document.getElementById('cg-one-h').textContent + ' | ' + document.querySelectorAll('#cg-one path[data-cg-line]').length")
                    if k and k.startswith("CHN"):
                        break
                    page.wait_for_timeout(500)
                (r.ok if k and k.startswith("CHN") and "China" in k else r.fail)("%s: pressing China draws its holdings (%s)" % (name, k))
                if not (k and k.startswith("CHN")):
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
    r.ok("central bank gold live")
