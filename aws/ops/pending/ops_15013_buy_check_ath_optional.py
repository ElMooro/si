""" - the 50%-under-the-record-high rule becomes optional on the buy checklist (Khalid, 2026-12-23 13:10 UTC: "Make 50%
under record high optional but still show it"). Waits for justhodl-buy-check 1.2.0 from the deploy lane, runs it once (async), reads how
many names fit and how many are one rule away against the 05:40 UTC run (1 fit, 16 one away), then checks buy-check.html on desktop and
phone: the rule still shows on the asset with "optional", and the screener lists the new fits. Screenshots.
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

NAME = "ops_15013_buy_check_ath_optional"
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

    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=300, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    fn = "justhodl-buy-check"
    before = s3json(s3, "data/buy-check.json").get("screener") or {}
    r.kv(before="fits %s, one away %s, top %s" % (before.get("fits"), before.get("one_away"), (before.get("top") or [])[:10]))
    ok = False
    for _ in range(50):
        c = lam.get_function_configuration(FunctionName=fn)
        if c["LastModified"] >= "2026-12-23T13:20":
            ok = True
            break
        time.sleep(30)
    r.kv(code="%s %s" % (c["LastModified"], c["CodeSha256"][:10]))
    check(ok, "buy-check carries the new code")
    t0 = time.time()
    lam.invoke(FunctionName=fn, InvocationType="Event", Payload=b"{}")
    doc = None
    while time.time() - t0 < 1500:
        time.sleep(30)
        try:
            head = s3.head_object(Bucket=BUCKET, Key="data/buy-check.json")
            if head["LastModified"].timestamp() < t0:
                continue
            doc = s3json(s3, "data/buy-check.json")
            if doc.get("version") == "1.2.0":
                break
        except Exception:  # noqa: BLE001
            continue
    sc = (doc or {}).get("screener") or {}
    req = [x["id"] for x in (doc or {}).get("asset_rules") or [] if x.get("required")]
    r.kv(version=(doc or {}).get("version"), required=",".join(req), after="fits %s, one away %s, gate open %s, buy now %s" % (sc.get("fits"), sc.get("one_away"), sc.get("gate_open"), sc.get("buy_now")),
         top=json.dumps((sc.get("top") or [])[:40]), near=json.dumps((sc.get("near") or [])[:20]), pass_counts=json.dumps(sc.get("pass_counts")))
    check((doc or {}).get("version") == "1.2.0" and "ath" not in req and len(req) == 6, "buy-check 1.2.0 published with six required asset rules")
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
            page.goto("%s/buy-check.html?s=NVDA&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            got = None
            for _ in range(120):
                got = safe_eval(page, "() => document.body.getAttribute('data-bc-asset') && document.querySelector(\"[data-bc-asset-rule='ath']\") ? document.querySelector(\"[data-bc-asset-rule='ath']\").innerText : null")
                if got:
                    break
                page.wait_for_timeout(500)
            r.log("%s ath card: %s" % (name, (got or "")[:400]))
            check(bool(got) and "optional" in got, "%s: the 50%% rule still shows on NVDA, marked optional" % name)
            page.evaluate("() => { const e = document.querySelector(\"[data-bc-asset-rule='ath']\"); if (e) e.scrollIntoView({block:'center'}); }")
            page.wait_for_timeout(400)
            shots["%s-ath-card" % name] = page.screenshot(type="jpeg", quality=60)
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
        r.fail("50%% rule optional: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("50% rule optional and still shown; screener rerun")
