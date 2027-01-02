"""Filing word trends 1.0.1: one run (asks the 7 months the SEC refused in ops 15176 again), then filing-words.html on desktop and phone.
Was: Filing word trends 1.0.0 (justhodl-filing-words): first fill (22 words and the base line, every month since 2001, two or three runs of
about 13 minutes at most 7.5 requests a second to the SEC), read back, then filing-words.html on desktop and phone as the app."""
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

FN = "justhodl-filing-words"
SINCE = datetime(2027, 1, 1, 19, 27, tzinfo=timezone.utc)
BASE = "https://justhodl.ai"
JS = ("() => { const b = document.body.getAttribute('data-fw-ready'); if (b === 'error') return JSON.stringify({error: document.getElementById('fw-status').textContent});"
      " if (b !== '1') return null; return JSON.stringify({rows: document.querySelectorAll('#fw-table tr[data-fw]').length, lines: document.querySelectorAll('#fw-chart polyline[data-fw-line]').length,"
      " test: document.querySelectorAll('#fw-test tbody tr').length, who: document.querySelectorAll('#fw-who tr[data-fw-t], #fw-who .fw-bar').length, read: document.getElementById('fw-read').textContent.slice(0, 300),"
      " nan: /NaN|undefined/.test(document.querySelector('.wrap').innerText), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}); }")

with report("ops_15178_filing_words_page_proof") as r:
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=940, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    for k in range(90):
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
    body = {}
    for run in range(1):
        t0 = time.time()
        out = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b'{"force": true}', LogType="Tail")
        tail = base64.b64decode(out.get("LogResult") or b"").decode("utf-8", "replace")
        for line in tail.splitlines()[-6:]:
            if line.strip() and not line.startswith(("START", "END", "XRAY")):
                r.log("log: " + line[:300])
        body = json.loads(out["Payload"].read() or b"{}")
        r.log("run %d in %.0f s: %s" % (run + 1, time.time() - t0, json.dumps(body)[:400]))
        if out.get("FunctionError"):
            r.fail(str(body)[:600])
            sys.exit(1)
        if not body.get("left") and not body.get("filling"):
            break
    raw = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/filing-words.json")["Body"].read()
    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    r.log("read: %s" % doc.get("read"))
    r.log("through %s, still to fill %s, base last 3 %s" % (doc.get("through"), doc.get("filling"), doc.get("base", [])[-3:]))
    for row in doc.get("rows") or []:
        t = row.get("test") or {}
        r.log("%-11s now %6s yoy %6s rank %4s | %s | early %s/%s late %s/%s | top %s" % (row["id"], row.get("now"), row.get("yoy"), row.get("rank"), t.get("verdict"),
              (t.get("early") or {}).get("on_fall"), (t.get("early") or {}).get("off_fall"), (t.get("late") or {}).get("on_fall"), (t.get("late") or {}).get("off_fall"),
              [c[1] or c[0][:18] for c in (row.get("companies") or [])[:4]]))
    ok = len(doc.get("rows") or []) == 22 and len(doc.get("months") or []) > 280 and (doc.get("filling") or 0) <= 30 and doc.get("version") == "1.0.1"
    (r.ok if ok else r.fail)("filing words written: %d months" % len(doc.get("months") or []))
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
        for dev, kw in (("desktop", {"viewport": {"width": 1440, "height": 1000}}), ("phone", {"viewport": {"width": 390, "height": 844}, "is_mobile": True, "has_touch": True, "device_scale_factor": 2})):
            ctx = br.new_context(**kw)
            ctx.add_cookies([DOOR.cookie()])
            ctx.route("**/*", DOOR.as_the_app())
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:160]))
            got = None
            for attempt in range(16 if dev == "desktop" else 3):
                page.goto("%s/filing-words.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                for _ in range(50):
                    got = safe_eval(page, JS)
                    if got:
                        break
                    page.wait_for_timeout(400)
                if got and '"error"' not in got:
                    break
                r.log("%s: not there yet (%s, %s)" % (dev, page.title()[:60], (got or "")[:160]))
                time.sleep(30)
            r.log("%s %s" % (dev, got))
            v = json.loads(got) if got else {}
            good = v.get("rows") == 22 and v.get("lines", 0) >= 2 and v.get("test") == 22 and v.get("who", 0) >= 3 and not v.get("nan")
            (r.ok if good else r.fail)("%s: table, chart, who and test drawn" % dev)
            if not good:
                fails.append(dev)
            if (v.get("wide") or 0) > 4:
                r.warn("%s: page is %s px wider than the screen" % (dev, v.get("wide")))
            if errs:
                fails.append("%s: page errors %s" % (dev, errs[:3]))
            ctx.close()
        br.close()
    if fails:
        r.fail("; ".join(fails))
        sys.exit(1)
    r.ok("filing word trends live")
