"""New issues (justhodl-new-issues 1.0.1): rerun after the daily-index fill and the make-whole spread fix (banked quarters
and term sheets are read again once), a second run, read back data/new-issues.json, then new-issues.html on desktop and phone
through the site door as the app. Writes only the engine's own documents and bank."""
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

FN = "justhodl-new-issues"
BASE = "https://justhodl.ai"
JS = ("() => { const b = document.body.getAttribute('data-ni-ready'); if (b === 'error') return JSON.stringify({error: document.getElementById('ni-status').textContent});"
      " if (b !== '1') return null; const r = [...document.querySelectorAll('#ni-deals tr[data-ni-t]')];"
      " return JSON.stringify({deals: r.length, first: r[0] && r[0].textContent.slice(0, 220), status: document.getElementById('ni-status').textContent,"
      " read: document.getElementById('ni-read').textContent.slice(0, 500), months: document.querySelectorAll('#ni-months rect[data-ni-month]').length,"
      " years: document.querySelectorAll('#ni-years tbody tr').length, sectors: document.querySelectorAll('#ni-heat tbody tr').length,"
      " issuers: document.querySelectorAll('#ni-issuers tbody tr').length, xl: document.querySelectorAll('.jhx-bar').length,"
      " nan: /NaN|undefined/.test(document.body.innerText), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}); }")

with report("ops_15049_new_issues_rerun") as r:
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=700, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    for k in range(60):
        try:
            c = lam.get_function(FunctionName=FN)["Configuration"]
            if c.get("State") == "Active" and c.get("LastUpdateStatus") == "Successful" and c.get("LastModified", "") >= "2026-12-30T06:45":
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
        if out.get("FunctionError"):
            r.fail(str(body)[:400])
            sys.exit(1)
    raw = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/new-issues.json")["Body"].read()
    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    r.log("summary %s" % doc.get("summary"))
    r.log("coverage %s" % {k: v for k, v in (doc.get("coverage") or {}).items() if k != "read_now"})
    r.log("version %s" % doc.get("version"))
    yrs = (doc.get("yearly") or {}).get("rows") or []
    r.log("years %s" % yrs)
    for d in (doc.get("deals") or [])[:12]:
        r.log("deal %s %s %s %s %s %s %s" % (d.get("date"), d.get("t"), d.get("amount"), d.get("tranches"), d.get("spread_bp"), d.get("yield"), d.get("ratings")))
    r.log("issuers %s" % ((doc.get("issuers") or {}).get("rows") or [])[:10])
    r.log("sectors %s" % [[x[0], x[2]] for x in (doc.get("sectors") or {}).get("rows") or []])
    deals = doc.get("deals") or []
    parsed = [d for d in deals if d.get("amount") or d.get("tranches")]
    ok = len(yrs) >= 20 and len(deals) >= 3
    (r.ok if ok else r.fail)("book read back: %d years, %d deals, %d with terms" % (len(yrs), len(deals), len(parsed)))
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
                page.goto("%s/new-issues.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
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
            good = v.get("deals", 0) >= 3 and v.get("months", 0) >= 200 and v.get("years", 0) >= 20 and v.get("sectors", 0) >= 5 and not v.get("nan")
            (r.ok if good else r.fail)("%s: %s deals, %s months, %s years, %s sectors, %s issuers, %s spreadsheet bars" % (name, v.get("deals"), v.get("months"), v.get("years"), v.get("sectors"), v.get("issuers"), v.get("xl")))
            if not good:
                fails.append(name)
            if (v.get("wide") or 0) > 4:
                r.warn("%s: page is %s px wider than the screen" % (name, v.get("wide")))
            if errs:
                fails.append("%s: page errors %s" % (name, errs[:3]))
            ctx.close()
        br.close()
    if fails:
        r.fail("; ".join(fails))
        sys.exit(1)
    r.ok("new issues live")
