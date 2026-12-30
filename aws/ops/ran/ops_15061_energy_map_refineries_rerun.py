"""Energy map 1.1.0 (refineries, EIA-820 each January since 1994): runs until every refinery year is banked, read back the refinery block of
data/energy-map.json, then energy-map.html on desktop and phone through the site door as the app, with the refinery layer pressed.
Writes only the engine's own documents and bank."""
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

FN = "justhodl-energy-map"
BASE = "https://justhodl.ai"
JS = ("() => { const b = document.body.getAttribute('data-em-ready'); if (b === 'error') return JSON.stringify({error: document.getElementById('em-status').textContent});"
      " if (b !== '1') return null;"
      " return JSON.stringify({states: document.querySelectorAll('#em-map path[data-em-state]').length, plants: document.querySelectorAll('#em-map circle[data-em-p]').length,"
      " years: document.querySelectorAll('#em-years tbody tr').length, flows: document.querySelectorAll('#em-flows tbody tr').length, st: document.querySelectorAll('#em-states tr[data-em-st]').length,"
      " first: (document.querySelector('#em-states tr[data-em-st]') || {textContent: ''}).textContent.slice(0, 80),"
      " tiles: document.getElementById('em-tiles').textContent.slice(0, 300), status: document.getElementById('em-status').textContent, read: document.getElementById('em-read').textContent,"
      " nan: /NaN|undefined/.test(document.body.innerText), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}); }")

with report("ops_15061_energy_map_refineries_rerun") as r:
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=920, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    for k in range(60):
        try:
            c = lam.get_function(FunctionName=FN)["Configuration"]
            if c.get("State") == "Active" and c.get("LastUpdateStatus") == "Successful" and c.get("LastModified", "") >= "2026-12-30T08:47":
                break
        except Exception as e:  # noqa: BLE001
            r.log("not deployed yet (%s)" % type(e).__name__)
        time.sleep(20)
    else:
        r.fail("engine not deployed")
        sys.exit(1)
    for n_run in (1, 2, 3, 4):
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
        if not body.get("left") and (body.get("refinery_years") or 0) >= 30:
            break
    raw = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/energy-map.json")["Body"].read()
    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    r.log("period %s total %s MW, read: %s" % (doc.get("period"), doc.get("total_mw"), doc.get("read")))
    r.log("by fuel %s" % doc.get("by_fuel"))
    r.log("added 12m %s retiring 24m %s planned 24m %s" % (doc.get("added_12m"), doc.get("retiring_24m"), doc.get("planned_24m")))
    r.log("coverage %s" % doc.get("coverage"))
    r.log("history %s" % [h[:2] for h in doc.get("history") or []])
    r.log("states %s" % [s[:3] for s in (doc.get("states") or [])[:12]])
    r.log("top %s" % (doc.get("top") or [])[:10])
    r.log("outline states %d, points %d" % (len((doc.get("outline") or {}).get("paths") or {}), len(doc.get("points") or [])))
    rf = doc.get("refineries") or {}
    r.log("refineries: %s" % rf.get("read"))
    r.log("refinery history %s" % [h[:3] for h in rf.get("history") or []])
    r.log("by padd %s" % rf.get("by_padd"))
    r.log("owners %s" % (rf.get("by_company") or [])[:14])
    r.log("changes %s" % rf.get("changes"))
    r.log("placed %s, not placed %s, years missing %s" % (rf.get("placed"), rf.get("unplaced"), rf.get("years_missing")))
    r.log("largest %s" % (rf.get("list") or [])[:8])
    rok = (rf.get("count") or 0) >= 100 and len(rf.get("history") or []) >= 30 and (rf.get("placed") or 0) >= 0.85 * (rf.get("count") or 1) and 15e6 < (rf.get("total_bpd") or 0) < 21e6
    (r.ok if rok else r.fail)("refineries read back: %s refineries, %s years, %s placed" % (rf.get("count"), len(rf.get("history") or []), rf.get("placed")))
    ok = rok and (doc.get("total_mw") or 0) > 900000 and len((doc.get("outline") or {}).get("paths") or {}) >= 48 and len(doc.get("points") or []) > 3000
    (r.ok if ok else r.fail)("map read back")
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
                page.goto("%s/energy-map.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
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
            good = v.get("states", 0) >= 48 and v.get("plants", 0) >= 3000 and v.get("years", 0) >= 15 and v.get("st", 0) >= 45 and not v.get("nan")
            (r.ok if good else r.fail)("%s: %s state shapes, %s plants, %s years, %s states (first %s)" % (name, v.get("states"), v.get("plants"), v.get("years"), v.get("st"), (v.get("first") or "")[:30]))
            if not good:
                fails.append(name)
            if name == "desktop" and good:
                page.click("[data-em-fuel='nuclear']")
                page.wait_for_timeout(800)
                k2 = safe_eval(page, "() => document.body.getAttribute('data-em-fuel') + ' ' + document.querySelectorAll('#em-map circle[data-em-p]').length")
                (r.ok if k2 and k2.startswith("nuclear") else r.fail)("desktop: nuclear filter (%s)" % k2)
            if good:
                page.click("[data-em-layer='ref']")
                page.wait_for_timeout(800)
                k3 = safe_eval(page, "() => JSON.stringify({layer: document.body.getAttribute('data-em-view'), refs: document.querySelectorAll('#em-map circle[data-em-r]').length, plants: document.querySelectorAll('#em-map circle[data-em-p]').length, years: document.querySelectorAll('#em-ref-years tbody tr').length, owners: document.querySelectorAll('#em-ref-co tbody tr').length, list: document.querySelectorAll('#em-ref-list tbody tr').length, first: (document.querySelector('#em-ref-co tbody tr') || {textContent: ''}).textContent.slice(0, 80), tiles: document.getElementById('em-ref-tiles').textContent.slice(0, 260), ch: document.getElementById('em-ref-ch').textContent.slice(0, 300), shown: !document.getElementById('s-ref').hidden, nan: /NaN|undefined/.test(document.body.innerText)})")
                r.log("%s refineries %s" % (name, k3))
                rv = json.loads(k3) if k3 else {}
                g3 = rv.get("layer") == "ref" and rv.get("refs", 0) >= 90 and rv.get("plants") == 0 and rv.get("years", 0) >= 30 and rv.get("list", 0) >= 100 and rv.get("shown") and not rv.get("nan")
                (r.ok if g3 else r.fail)("%s: refinery layer %s dots, %s years, %s owners, %s refineries" % (name, rv.get("refs"), rv.get("years"), rv.get("owners"), rv.get("list")))
                if not g3:
                    fails.append(name + " refineries")
                page.screenshot(path="/tmp/em-ref-%s.png" % name, full_page=False)
            if (v.get("wide") or 0) > 4:
                r.warn("%s: page is %s px wider than the screen" % (name, v.get("wide")))
            if errs:
                fails.append("%s: page errors %s" % (name, errs[:3]))
            ctx.close()
        br.close()
    if fails:
        r.fail("; ".join(fails))
        sys.exit(1)
    r.ok("energy map refineries live")
