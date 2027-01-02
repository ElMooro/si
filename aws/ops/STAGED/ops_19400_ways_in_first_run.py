"""Ways to invest (justhodl-ways-in 1.0.0): first live run, a few holdings figures beside the funds' own published ones, then ways-in.html
in a real browser on desktop and phone through the site door as the app. Writes only the engine's own documents and its private bank."""
from pathlib import Path
import gzip
import importlib.util
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
from ops_report import report  # noqa: E402
import door_browser as DOOR  # noqa: E402

FN, BASE, B = "justhodl-ways-in", "https://justhodl.ai", "justhodl-dashboard-live"
RUN = "norun" not in sys.argv
JS = ("() => { const b = document.body.getAttribute('data-wi-ready'); if (!b) return null; const q = s => document.querySelectorAll(s).length, t = s => (document.querySelector(s) || {innerText: ''}).innerText;"
      " return JSON.stringify({ready: b, best: (document.querySelector('[data-best]') || document.body).getAttribute('data-best'), head: t('#wi-head').slice(0, 330), also: t('#wi-also').slice(0, 160), ways: q('#wi-table tbody tr'), dots: q('#wi-map circle'),"
      " why: t('.wi-why').slice(0, 300), first: (document.querySelector('[data-wi-hist]') || document.body).getAttribute('data-first'), extra: q('#wi-extra tbody tr'), lists: q('#wi-lists .wi-it'), cells: q('#wi-heat .wi-cell'), board: q('#wi-board tbody tr'),"
      " rules: q('#wi-record tbody tr'), say: t('#wi-scan-say').slice(0, 200), nan: /NaN|undefined|null%/.test(document.body.innerText), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}); }")
# what he may type -> what must come out (None = any)
ASKS = [("CCC", "ccc", "XCCC"), ("high yield", "hy", None), ("gold", "gold", None), ("chip makers", "semis", None), ("Japan", "c_jp", None), ("private credit", "bdc", None), ("uranium", "uranium", None),
        ("long treasuries", "ust20", None), ("bitcoin", "btc", None), ("NVDA", "stock:NVDA", "NVDA"), ("HYG", "hy", None), ("SpaceX", None, None), ("OpenAI", None, None), ("silver", "silver", None),
        ("dividend stocks", "dividend", None), ("emerging markets", "em", None), ("S&P 500", "sp500", None), ("preferred stock", "pref", None), ("water", None, None), ("qwxyz", "none", None)]

with report("ops_19400_ways_in_first_run") as r:
    import boto3
    from botocore.config import Config
    s3 = boto3.client("s3", region_name="us-east-1")

    def doc(k):
        raw = s3.get_object(Bucket=B, Key=k)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    fails = []
    if RUN:
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=890, retries={"max_attempts": 0}))
        for k in range(60):
            try:
                st = lam.get_function(FunctionName=FN)["Configuration"]
                if st.get("State") == "Active" and st.get("LastUpdateStatus") == "Successful":
                    break
            except Exception as e:  # noqa: BLE001
                r.log("not deployed yet (%s)" % type(e).__name__)
            time.sleep(20)
        else:
            r.fail("engine not deployed")
            sys.exit(1)
        t0 = time.time()
        out = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", LogType="Tail", Payload=b"{}")
        body = json.loads(out["Payload"].read() or b"{}")
        import base64
        tail = base64.b64decode(out.get("LogResult") or b"").decode("utf-8", "ignore")
        r.log("run in %.0f s: %s" % (time.time() - t0, json.dumps(body)[:700]))
        r.log((re.findall(r"REPORT.*", tail) or ["no report line"])[-1][:260])
        if out.get("FunctionError") or not body.get("ok"):
            r.fail("run failed: %s" % tail[-1500:])
            sys.exit(1)
    d = doc("data/ways-in.json")
    c = d["counts"]
    ok = c["things"] >= 215 and c["picked"] >= 205 and c["etf"] >= 5000 and c["stocks"] >= 4000 and len(d["scan"]["rows"]) >= 90
    (r.ok if ok else r.fail)("documents: %s, chosen rule %s" % (json.dumps(c), (d["scan"]["record"]["chosen"] or {}).get("rule")))
    if not ok:
        fails.append("counts")
    for i in ("ccc", "hy", "gold", "semis", "c_jp", "sp500", "em"):
        t = doc("data/ways-in/t/%s.json" % i)
        b = t["best"] or {}
        r.log("%s: %s, %s of it; year %s; history from %s; lists %d ways" % (t["name"], b.get("t"), next((x[3] for x in t["rows"] if x[0] == b.get("t")), None), t["today"]["m12"], t["hist"][0][0], len(t["rows"])))
    r.log("lists: %s" % {x["id"]: x["ids"] for x in d["scan"]["lists"]})
    sch = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name="justhodl-ways-in-daily")
    r.log("schedule %s %s" % (sch["ScheduleExpression"], sch["State"]))
    if sch["State"] != "ENABLED":
        fails.append("schedule")

    _s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
    p8040 = importlib.util.module_from_spec(_s)
    exec(compile(open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0], _s.origin, "exec"), p8040.__dict__)
    safe_eval = p8040.safe_eval
    sp = p8040.ensure_playwright(r.log)
    shots = ROOT / "wi-shots"
    shots.mkdir(exist_ok=True)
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
                page.goto("%s/ways-in.html?nocache=%d#q=CCC" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                for _ in range(50):
                    got = safe_eval(page, JS)
                    if got:
                        break
                    page.wait_for_timeout(400)
                if got:
                    break
                r.log("%s: not there yet (%s)" % (name, page.title()[:80]))
                time.sleep(20)
            v = json.loads(got) if got else {}
            r.log("%s %s" % (name, got))
            good = v.get("best") == "XCCC" and v.get("ways", 0) >= 25 and v.get("cells", 0) >= 80 and v.get("board", 0) >= 90 and v.get("rules", 0) >= 9 and v.get("extra", 0) >= 20 and not v.get("nan") and "CCC Intelligent" in v.get("also", "") and (v.get("wide") or 0) <= 4
            (r.ok if good else r.fail)("%s: CCC opens on %s with %s ways, %s markets" % (name, v.get("best"), v.get("ways"), v.get("cells")))
            if not good:
                fails.append(name)
                continue
            for q, want, best in (ASKS if name == "desktop" else ASKS[:4] + ASKS[9:10]):
                page.evaluate("() => document.body.removeAttribute('data-wi-ready')")
                page.fill("#wi-q", q)
                page.press("#wi-q", "Enter")
                x = None
                for _ in range(40):
                    x = safe_eval(page, JS)
                    if x:
                        break
                    page.wait_for_timeout(250)
                x = json.loads(x) if x else {}
                fine = bool(x) and (want is None or x["ready"] == want) and (best is None or x["best"] == best) and not x["nan"] and x["wide"] <= 4 and (x["ready"] != "none" or want == "none")
                (r.ok if fine else r.fail)("%s: %s -> %s, best %s, %s ways, from %s | %s | %s" % (name, q, x.get("ready"), x.get("best"), x.get("ways"), x.get("first"), (x.get("head") or "").replace("\n", " ")[:170], (x.get("why") or "").replace("\n", " ")[:120]))
                if not fine:
                    fails.append("%s %s" % (name, q))
            # typing shows the choices; the change-on-a-year view draws; a heat tile opens its market
            page.fill("#wi-q", "gold")
            page.wait_for_timeout(300)
            n = safe_eval(page, "() => document.querySelectorAll('#wi-drop .wi-opt').length")
            page.press("#wi-q", "Enter")
            page.wait_for_timeout(1500)
            page.click("[data-hist=yoy]")
            y = safe_eval(page, "() => document.querySelectorAll('[data-wi-hist=yoy] rect').length")
            page.click("#wi-heat [data-id=ccc]")
            page.wait_for_timeout(1500)
            z = safe_eval(page, "() => document.body.getAttribute('data-wi-ready') + ' ' + location.hash")
            fine = (n or 0) >= 3 and (y or 0) > 200 and str(z).startswith("ccc")
            (r.ok if fine else r.fail)("%s: %s choices for gold, %s months of yearly change, the CCC tile opens %s" % (name, n, y, z))
            if not fine:
                fails.append("%s clicks" % name)
            page.screenshot(path=str(shots / ("%s.png" % name)), full_page=False)
            if errs:
                fails.append("%s: page errors %s" % (name, errs[:3]))
            ctx.close()
        br.close()
    if fails:
        r.fail("; ".join(fails))
        sys.exit(1)
    r.ok("ways to invest live")
