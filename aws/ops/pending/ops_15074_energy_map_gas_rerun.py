"""Energy map 1.2.0 (gas: EIA's LNG export trains, state-to-state pipeline capacity since 1990, LNG exports by month and country): one run,
read back the gas block of data/energy-map.json, then energy-map.html on desktop and phone through the site door as the app, with the gas layer pressed.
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

with report("ops_15074_energy_map_gas_rerun") as r:
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=920, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    for k in range(60):
        try:
            c = lam.get_function(FunctionName=FN)["Configuration"]
            if c.get("State") == "Active" and c.get("LastUpdateStatus") == "Successful" and c.get("LastModified", "") >= "2026-12-30T10:5":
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
        if body.get("lng_plants"):
            break
    raw = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/energy-map.json")["Body"].read()
    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    r.log("period %s total %s MW, read: %s" % (doc.get("period"), doc.get("total_mw"), doc.get("read")))
    r.log("by fuel %s" % doc.get("by_fuel"))
    r.log("added 12m %s retiring 24m %s planned 24m %s" % (doc.get("added_12m"), doc.get("retiring_24m"), doc.get("planned_24m")))
    r.log("coverage %s" % doc.get("coverage"))
    r.log("outline states %d, points %d" % (len((doc.get("outline") or {}).get("paths") or {}), len(doc.get("points") or [])))
    g = doc.get("gas") or {}
    r.log("gas: %s" % g.get("read"))
    r.log("operating %s building %s Bcf/d" % (g.get("operating_bcfd"), g.get("building_bcfd")))
    r.log("plants %s" % [(p["project"], p["state"], p["operating_bcfd"], p["building_bcfd"], p["first"]) for p in (g.get("plants") or [])[:24]])
    r.log("points %d of %d plants: %s" % (len(g.get("points") or []), len(g.get("plants") or []), [p[3] for p in g.get("points") or []]))
    r.log("capacity years %s" % g.get("capacity_years"))
    r.log("exports months %d, first %s last %s" % (len(g.get("exports_months") or []), (g.get("exports_months") or [[None]])[0], (g.get("exports_months") or [[None]])[-1]))
    r.log("countries %s" % (g.get("exports_countries") or [])[:16])
    r.log("statuses %s" % sorted({(p["project"], p["operating_bcfd"], p["building_bcfd"]) for p in g.get("plants") or []}))
    r.log("pipe years %s" % ((g.get("pipe_years") or [])[:3] + (g.get("pipe_years") or [])[-4:]))
    r.log("links %d, top %s" % (len(g.get("pipe_links") or []), [l[4:] for l in (g.get("pipe_links") or [])[:8]]))
    r.log("flows %s" % (g.get("state_flows") or [])[:8])
    gok = len(g.get("plants") or []) >= 8 and 8 < (g.get("operating_bcfd") or 0) < 40 and len(g.get("points") or []) >= 6 and len(g.get("pipe_years") or []) >= 25 and len(g.get("pipe_links") or []) >= 30
    (r.ok if gok else r.fail)("gas read back: %s plants, %s placed, %s Bcf/d, %s pipeline years, %s export months" % (len(g.get("plants") or []), len(g.get("points") or []), g.get("operating_bcfd"), len(g.get("pipe_years") or []), len(g.get("exports_months") or [])))
    if len(g.get("exports_months") or []) < 100:
        r.warn("LNG exports months short: %d" % len(g.get("exports_months") or []))
    rf = doc.get("refineries") or {}
    r.log("refineries: %s" % rf.get("read"))
    r.log("placed %s, not placed %s, years missing %s" % (rf.get("placed"), rf.get("unplaced"), rf.get("years_missing")))
    rok = (rf.get("count") or 0) >= 100 and len(rf.get("history") or []) >= 30 and (rf.get("placed") or 0) >= 0.85 * (rf.get("count") or 1) and 15e6 < (rf.get("total_bpd") or 0) < 21e6
    (r.ok if rok else r.fail)("refineries read back: %s refineries, %s years, %s placed" % (rf.get("count"), len(rf.get("history") or []), rf.get("placed")))
    ok = rok and gok and (doc.get("total_mw") or 0) > 900000 and len((doc.get("outline") or {}).get("paths") or {}) >= 48 and len(doc.get("points") or []) > 3000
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
                for _w in range(24):
                    if page.query_selector("[data-em-layer='gas']"):
                        break
                    r.log("%s: no gas button yet (site not deployed?), waiting" % name)
                    time.sleep(30)
                    page.goto("%s/energy-map.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                    for _ in range(60):
                        if safe_eval(page, JS):
                            break
                        page.wait_for_timeout(500)
                page.click("[data-em-layer='gas']")
                page.wait_for_timeout(800)
                k4 = safe_eval(page, "() => JSON.stringify({layer: document.body.getAttribute('data-em-view'), plants: document.querySelectorAll('#em-map circle[data-em-g]').length, links: document.querySelectorAll('#em-map line[data-em-l]').length, power: document.querySelectorAll('#em-map circle[data-em-p]').length, cap: document.querySelectorAll('#em-gas-cap rect[data-em-gy]').length, months: document.querySelectorAll('#em-gas-exp rect[data-em-gm]').length, ctry: document.querySelectorAll('#em-gas-ctry tbody tr').length, pipes: document.querySelectorAll('#em-gas-pipes tbody tr').length, list: document.querySelectorAll('#em-gas-plants tbody tr').length, tiles: document.getElementById('em-gas-tiles').textContent.slice(0, 300), shown: !document.getElementById('s-gas').hidden, nan: /NaN|undefined/.test(document.body.innerText)})")
                r.log("%s gas %s" % (name, k4))
                gv = json.loads(k4) if k4 else {}
                g4 = gv.get("layer") == "gas" and gv.get("plants", 0) >= 6 and gv.get("links", 0) >= 30 and gv.get("power") == 0 and gv.get("pipes", 0) >= 25 and gv.get("list", 0) >= 8 and gv.get("shown") and not gv.get("nan")
                (r.ok if g4 else r.fail)("%s: gas layer %s plants, %s pipeline links, %s years of pipelines, %s export months, %s countries" % (name, gv.get("plants"), gv.get("links"), gv.get("pipes"), gv.get("months"), gv.get("ctry")))
                if not g4:
                    fails.append(name + " gas")
            if (v.get("wide") or 0) > 4:
                r.warn("%s: page is %s px wider than the screen" % (name, v.get("wide")))
            if errs:
                fails.append("%s: page errors %s" % (name, errs[:3]))
            ctx.close()
        br.close()
    if fails:
        r.fail("; ".join(fails))
        sys.exit(1)
    r.ok("energy map gas live")
