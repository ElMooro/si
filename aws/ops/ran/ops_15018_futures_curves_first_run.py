""" - futures curves round (Khalid, 2026-12-23 16:53 UTC: "Also keep adding features and tools and data from bloomberg that my
system don't have"). Waits for justhodl-futures-curves from the deploy lane, runs it once, reads the board, the EIA test and the
record, then checks futures-curves.html on desktop and phone (board, a curve per commodity, energy history, record). Screenshots.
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

NAME = "ops_15018_futures_curves_first_run"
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

    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=620, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    fn = "justhodl-futures-curves"
    ok = False
    for _ in range(50):
        try:
            c = lam.get_function_configuration(FunctionName=fn)
            ok = True
            break
        except Exception:  # noqa: BLE001
            time.sleep(30)
    check(ok, "justhodl-futures-curves is deployed")
    if not ok:
        sys.exit(1)
    r.kv(code="%s %s" % (c["LastModified"], c["CodeSha256"][:10]))
    t0 = time.time()
    resp = lam.invoke(FunctionName=fn, Payload=b"{}")
    out = resp["Payload"].read().decode()[:1500]
    r.kv(invoke=out, seconds=round(time.time() - t0))
    check(not resp.get("FunctionError"), "run ended without an error: %s" % out[:400])
    doc = s3json(s3, "data/futures-curves.json")
    b = doc.get("board") or []
    r.kv(counts=json.dumps(doc.get("counts")), as_of=doc.get("as_of"), eia=json.dumps(doc.get("eia")))
    for x in b:
        t = x["today"]
        r.log("%-22s %-6s %s/%s f1 %s roll %s carry %s shape %s ago %s signal %s" % (x["name"], x["group"], t["front_label"], t["second_label"], t["f1"],
              t["roll_yield"] and round(t["roll_yield"] * 100, 1), t["carry_1y"] and round(t["carry_1y"] * 100, 1), t["shape"],
              (x.get("month_ago") or {}).get("roll_yield") and round(x["month_ago"]["roll_yield"] * 100, 1), x.get("signal")))
    rec = doc.get("record") or {}
    for k, v in list((rec.get("markets") or {}).items()) + [("equal", rec.get("equal")), ("pick", rec.get("pick"))]:
        if v:
            r.log("RECORD %s %s | %s | hits %s | early %s" % (k, v.get("verdict"), v.get("words"), json.dumps(v.get("hits")), json.dumps(v.get("early"))))
    for grp in ("stocks", "stocks_back"):
        for k, v in (rec.get(grp) or {}).items():
            r.log("RECORD %s %s %s cuts %s | %s | hits %s" % (grp, k, v.get("verdict"), v.get("cuts_risk"), v.get("words"), json.dumps(v.get("hits"))))
    for k in ("stocks_equal", "stocks_back_equal"):
        v = rec.get(k)
        if v:
            r.log("RECORD %s %s cuts %s | %s | early %s" % (k, v.get("verdict"), v.get("cuts_risk"), v.get("words"), json.dumps(v.get("early"))))
    h = s3json(s3, "data/futures-curves/history.json")
    for k, x in (h.get("stocks") or {}).items():
        r.log("STOCKS %s %s week %s value %s avg5 %s surplus %s from %s" % (k, x.get("name"), x.get("week"), x.get("value"), x.get("avg5"), x.get("surplus"), x.get("from")))
    check(len(h.get("stocks") or {}) == 4, "energy stocks against their 5-year range for all four markets")
    check(len(b) >= 18, "%d commodities on the board" % len(b))
    check(len(rec.get("markets") or {}) == 4, "the rule tested on all four energy markets")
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
            page.goto("%s/futures-curves.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            got = None
            js = "() => { if (!document.body.getAttribute('data-fc-ready')) return null; const r = document.querySelectorAll('#fc-board tr[data-r]').length; return JSON.stringify({rows: r, curves: document.querySelectorAll('#fc-curves .fc-curve svg polyline.now').length, hist: !!document.querySelector('#fc-hist svg polyline'), rec: document.querySelectorAll('#fc-rec tr[data-k]').length, stocks: document.querySelectorAll('#fc-stocks svg polyline.now').length}); }"
            for _ in range(120):
                got = safe_eval(page, js)
                if got and json.loads(got).get("hist"):
                    break
                page.wait_for_timeout(500)
            r.log("%s %s url %s" % (name, got, page.url[:120]))
            v = json.loads(got) if got else {}
            check(v.get("rows", 0) >= 18 and v.get("curves", 0) >= 18 and v.get("hist") and v.get("rec", 0) >= 4 and v.get("stocks", 0) >= 4, "%s: board, curves, history, energy stocks and record draw" % name)
            shots["%s-top" % name] = page.screenshot(type="jpeg", quality=60)
            for sec in ("s-curve", "s-hist", "s-stocks", "s-record"):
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
        r.fail("futures curves: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("futures curves live")
