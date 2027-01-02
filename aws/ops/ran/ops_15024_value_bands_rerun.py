""" - valuation bands round (Khalid, 2026-12-23 16:53 UTC Bloomberg ask; GF / FA history with bands). Waits for
justhodl-value-bands, runs it once, reads the S&P 500's multiples and standing, the cheapest and dearest against their own
past, his holdings and the tested record, then checks value-bands.html on desktop and phone. Screenshots.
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

NAME = "ops_15024_value_bands_rerun"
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
    fn = "justhodl-value-bands"
    ok = False
    for _ in range(60):
        try:
            c = lam.get_function_configuration(FunctionName=fn)
            ok = True
            break
        except Exception:  # noqa: BLE001
            time.sleep(30)
    check(ok, "justhodl-value-bands is deployed")
    if not ok:
        sys.exit(1)
    t0 = time.time()
    resp = lam.invoke(FunctionName=fn, Payload=b"{}")
    out = resp["Payload"].read().decode()[:1500]
    r.kv(invoke=out, seconds=round(time.time() - t0))
    check(not resp.get("FunctionError"), "run ended without an error: %s" % out[:600])
    doc = s3json(s3, "data/value-bands.json")
    b = doc.get("board") or []
    r.kv(sp500=json.dumps(doc.get("sp500"))[:1500], counts=json.dumps(doc.get("counts")))
    for x in b[:25] + b[-15:]:
        r.log("%-6s %-28s pe %s ps %s pfcf %s st %s" % (x["t"], (x.get("name") or "")[:28], x.get("pe"), x.get("ps"), x.get("pfcf"), json.dumps(x.get("st"))))
    for x in [y for y in b if y.get("held")]:
        r.log("HELD %s pe %s st %s" % (x["t"], x.get("pe"), json.dumps(x.get("st"))))
    rec = doc.get("record") or {}
    for k in ("cheap", "dear"):
        v = rec.get(k)
        if v:
            r.log("RECORD %s %s cuts %s | %s | early %s" % (k, v.get("verdict"), v.get("cuts_risk"), v.get("words"), json.dumps(v.get("early"))))
    r.kv(months=rec.get("months"), cheap_avg_n=rec.get("cheap_avg_n"))
    h = s3json(s3, "data/value-bands/sp500.json")
    r.log("index %s" % json.dumps((h.get("months") or [])[::12])[:3000])
    ms = [x[0] for x in (h.get("months") or [])]
    gaps = []
    for x, y in zip(ms, ms[1:]):
        g = (int(y[:4]) - int(x[:4])) * 12 + int(y[5:7]) - int(x[5:7])
        if g > 1:
            gaps.append("%s..%s" % (x, y))
    r.kv(index_from=ms[0] if ms else None, index_months=len(ms), index_gaps=",".join(gaps) or "none")
    resp2 = lam.invoke(FunctionName="justhodl-debt-due", Payload=b"{}")
    out2 = resp2["Payload"].read().decode()[:600]
    check(not resp2.get("FunctionError"), "debt due ran: %s" % out2)
    dd = s3json(s3, "data/debt-due.json")
    rr = dd.get("record") or {}
    for k in ("avoid", "squeezed", "avoid_credit", "squeezed_credit"):
        v = rr.get(k)
        r.log("DD %s %s cuts %s | %s" % (k, v and v.get("verdict"), v and v.get("cuts_risk"), v and v.get("words")))
    r.kv(dd_version=dd.get("version"), credit_wide_now=rr.get("credit_wide_now"), credit_error=rr.get("credit_error"),
         dd_counts=json.dumps(dd.get("counts"))[:400], squeezed_now=",".join(x["t"] for x in (dd.get("board") or []) if x.get("squeeze") and x.get("sp500")))
    check(not gaps, "the index has no missing months")
    check(len(b) >= 250, "%d companies on the board" % len(b))
    check(bool(rec.get("cheap")), "the rule has a record")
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
            page.goto("%s/value-bands.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            got = None
            js = "() => { if (!document.body.getAttribute('data-vb-ready')) return null; const r = [...document.querySelectorAll('#vb-board tr[data-t]')]; return JSON.stringify({rows: r.length, first: r[0] && r[0].getAttribute('data-t'), hist: !!document.querySelector('#vb-index svg polyline.now') && !!document.querySelector('#vb-one svg polyline.now'), rec: document.querySelectorAll('#vb-rec tr[data-k]').length}); }"
            for _ in range(120):
                got = safe_eval(page, js)
                if got and json.loads(got).get("hist"):
                    break
                page.wait_for_timeout(500)
            r.log("%s %s url %s" % (name, got, page.url[:120]))
            v = json.loads(got) if got else {}
            check(v.get("first") == "S&P 500" and v.get("rows", 0) >= 5 and v.get("hist") and v.get("rec", 0) >= 1, "%s: board (S&P 500 first), index bands, one company's bands and record draw" % name)
            shots["%s-top" % name] = page.screenshot(type="jpeg", quality=60)
            for sec in ("s-index", "s-board", "s-one", "s-record"):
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
        r.fail("value bands: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("value bands live")
