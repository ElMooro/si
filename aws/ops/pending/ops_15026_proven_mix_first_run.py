""" - idea 5, the proven tools held together (Khalid, 2026-12-23 17:39 UTC: "Get creative and think of features and tools that
would enhance my system even further"). Waits for justhodl-proven-mix, runs it once, reads the mixes before and after 2011
with their strict test, then checks the new section of proven-tools.html on desktop and phone. Screenshots.
"""
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
safe_eval = p8040.safe_eval

NAME = "ops_15026_proven_mix_first_run"
BASE = "https://justhodl.ai"
BUCKET = "justhodl-dashboard-live"


def s3json(s3, key):
    import gzip
    raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)




with report(NAME) as r:
    fails, shots = [], {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=920, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    fn = "justhodl-proven-mix"
    ok = False
    for _ in range(60):
        try:
            c = lam.get_function_configuration(FunctionName=fn)
            ok = True
            break
        except Exception:  # noqa: BLE001
            time.sleep(30)
    check(ok, "justhodl-proven-mix is deployed")
    if not ok:
        sys.exit(1)
    t0 = time.time()
    resp = lam.invoke(FunctionName=fn, Payload=b"{}")
    out = resp["Payload"].read().decode()[:1500]
    r.kv(invoke=out, seconds=round(time.time() - t0))
    check(not resp.get("FunctionError"), "run ended without an error: %s" % out[:600])
    doc = s3json(s3, "data/proven-mix.json")
    for m in doc.get("mixes") or []:
        st = m.get("strict") or {}
        r.log("MIX %-14s early %s | late %s | strict %s t %s | weights %s" % (m["id"], json.dumps(m["periods"].get("early")), json.dumps(m["periods"].get("late")),
              st.get("verdict"), (st.get("late") or {}).get("t"), json.dumps(m.get("weights"))))
    for x in doc.get("sleeves") or []:
        r.log("SLEEVE %-8s cost %s early %s late %s" % (x["id"], x.get("cost_ann"), json.dumps(x["periods"].get("early")), json.dumps(x["periods"].get("late"))))
    r.kv(best_late=doc.get("best_late"), as_of=doc.get("as_of"))
    check(len(doc.get("mixes") or []) == 5, "five mixes published")
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, vw, vh, phone in (("desktop", 1440, 900, False), ("phone-390", 390, 844, True)):
            kw = dict(viewport={"width": vw, "height": vh})
            if phone:
                kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
            ctx = br.new_context(**kw)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:160]))
            page.goto("%s/proven-tools.html?nocache=%d#s-mix" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            got = None
            js = "() => { if (!document.body.getAttribute('data-pt-mix')) return null; const r = [...document.querySelectorAll('#pt-mix tr[data-mix]')]; return JSON.stringify({rows: r.length, first: r[0] && r[0].getAttribute('data-mix'), hist: document.querySelectorAll('#pt-mix svg polyline.mixline').length === 5}); }"
            for _ in range(120):
                got = safe_eval(page, js)
                if got and json.loads(got).get("hist"):
                    break
                page.wait_for_timeout(500)
            r.log("%s %s url %s" % (name, got, page.url[:120]))
            v = json.loads(got) if got else {}
            check(v.get("first") == "index" and v.get("rows") == 5 and v.get("hist"), "%s: the index 60/40 first, five mixes and five lines draw" % name)
            shots["%s-top" % name] = page.screenshot(type="jpeg", quality=60)
            for sec in ("s-mix",):
                safe_eval(page, "() => { const e = document.getElementById('%s'); if (e) e.scrollIntoView({block:'start'}); return 1; }" % sec)
                page.wait_for_timeout(500)
                shots["%s-%s" % (name, sec)] = page.screenshot(type="jpeg", quality=60)
            if errs:
                fails.append("%s: page errors %s" % (name, errs[:3]))
            ctx.close()
        br.close()
    for nm, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (nm, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.kv(problems=len(fails), fails=fails[:12], screenshots=len(shots))
    if fails:
        r.fail("proven mix: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("proven mix live")
