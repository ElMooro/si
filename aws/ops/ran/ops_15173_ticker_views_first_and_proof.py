"""Ticker views 1.0.0 (justhodl-ticker-views): first run (published engine documents only), read back data/ticker-views/, then the two
sections on dossier.html on desktop and phone through the site door as the app."""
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

FN = "justhodl-ticker-views"
SINCE = datetime(2027, 1, 1, 17, 31, tzinfo=timezone.utc)
BASE = "https://justhodl.ai"
JS = ("() => { const b = document.body.getAttribute('data-tv-ready'); if (b === 'error') return JSON.stringify({error: 'ticker views'});"
      " if (b !== '1') return null; const t = document.body.getAttribute('data-tv-ticker'); if (!t) return null;"
      " return JSON.stringify({rows: document.querySelectorAll('#tv-host tr[data-tv-k]').length, t: t, book: !!document.querySelector('#tv-book p, #tv-book table'), head: (document.querySelector('#tv-host p') || {}).textContent,"
      " nan: /NaN|undefined/.test(document.getElementById('s-views').innerText), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}); }")

with report("ops_15173_ticker_views_first_and_proof") as r:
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
    raw = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/ticker-views/index.json")["Body"].read()
    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    r.log("read: %s" % doc.get("read"))
    r.log("now %s" % json.dumps(doc.get("now")))
    raw2 = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/ticker-views/N.json")["Body"].read()
    n = json.loads(gzip.decompress(raw2) if raw2[:2] == b"\x1f\x8b" else raw2)
    r.log("tools %s" % json.dumps({k: v.get("verdict") for k, v in (doc.get("tools") or {}).items()}))
    r.log("NVDA views %s" % json.dumps({k: (v if k == "_sum" else v.get("lean")) for k, v in ((n.get("t") or {}).get("NVDA") or {}).items()}))
    ok = doc.get("version") == "1.0.0" and doc.get("tickers", 0) > 3000 and "NVDA" in (n.get("t") or {})
    (r.ok if ok else r.fail)("ticker views read back: %d tickers" % doc.get("tickers", 0))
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
                page.goto("%s/dossier.html?t=NVDA&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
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
            good = v.get("rows", 0) >= 6 and v.get("t") == "NVDA" and v.get("book") and not v.get("nan")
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
    r.ok("ticker views live")
