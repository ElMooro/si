""" - sell rules on every portfolio-engine holding (Khalid, 2026-12-23 03:36 UTC: "...get it exactly how would hedge funds
and institutional investors want it"; Start of day showed MSTR, BMNR and BTBT as "not covered").

  1. waits until the deploy lane has written justhodl-sell-rules 1.2.0, runs it once (async) and waits for data/sell-signals.json to
     carry MSTR, BMNR, BTBT and the other portfolio-engine assets.
  2. in a real browser (desktop 1440, phone 390) on start-of-day.html: MSTR, BMNR and BTBT now show a sell-rules state. Screenshots.
The engine rewrites only its own documents; nothing else is changed.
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

NAME = "ops_15009_sell_rules_portfolio_assets"
BASE = "https://justhodl.ai"
BUCKET = "justhodl-dashboard-live"


def s3json(s3, key):
    import gzip
    raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)



WANT = ["MSTR", "BMNR", "BTBT", "COIN", "NVDA", "GLD", "TLT", "DBMF"]

with report(NAME) as r:
    fails, shots = [], {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=300, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    fn = "justhodl-sell-rules"
    ok = False
    for _ in range(40):
        c = lam.get_function_configuration(FunctionName=fn)
        if c["LastModified"] >= "2026-12-23T05:40":
            ok = True
            break
        time.sleep(30)
    r.kv(code="%s %s" % (c["LastModified"], c["CodeSha256"][:10]))
    check(ok, "sell-rules carries the new code")
    t0 = time.time()
    lam.invoke(FunctionName=fn, InvocationType="Event", Payload=b"{}")
    doc, have = None, {}
    while time.time() - t0 < 1500:
        time.sleep(30)
        try:
            head = s3.head_object(Bucket=BUCKET, Key="data/sell-signals.json")
            if head["LastModified"].timestamp() < t0:
                continue
            doc = s3json(s3, "data/sell-signals.json")
        except Exception:  # noqa: BLE001
            continue
        have = {x["t"]: x for x in doc.get("rows") or []}
        if doc.get("version") == "1.2.0" and all(w in have for w in ("MSTR", "BMNR", "BTBT")):
            break
    r.kv(version=(doc or {}).get("version"), rows=len(have), pick_docs=json.dumps((doc or {}).get("pick_docs")))
    for w in WANT:
        x = have.get(w) or {}
        r.kv(**{w: "%s | %s | 1d %s 3m %s | fired %s" % (x.get("v"), x.get("why"), x.get("r1d"), x.get("r3m"), ",".join(x.get("fire") or []))})
    check(all(w in have for w in ("MSTR", "BMNR", "BTBT")), "sell signals now cover MSTR, BMNR and BTBT")
    check(((doc or {}).get("pick_docs") or {}).get("data/portfolio-engine.json", 0) >= 30, "the portfolio engine's assets are read")

    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, vw, vh, phone in (("desktop", 1440, 900, False), ("phone-390", 390, 844, True)):
            kw = dict(viewport={"width": vw, "height": vh})
            if phone:
                kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
            ctx = br.new_context(**kw)
            page = ctx.new_page()
            page.goto("%s/start-of-day.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for _ in range(80):
                if safe_eval(page, "() => document.body.getAttribute('data-sd-ready')"):
                    break
                page.wait_for_timeout(500)
            info = safe_eval(page, "() => Object.fromEntries([].map.call(document.querySelectorAll('#sd-hold tr[data-s]'), x => [x.getAttribute('data-s'), (x.querySelector('[data-l=\\'Sell rules\\']') || {}).innerText || '']))") or {}
            r.log("%s: %s" % (name, json.dumps(info)[:1500]))
            check(all(info.get(s) and "not covered" not in info.get(s) for s in ("MSTR", "BMNR", "BTBT")), "%s: Start of day shows sell rules on MSTR, BMNR and BTBT" % name)
            ag = safe_eval(page, "() => [].map.call(document.querySelectorAll('#sd-ages .sd-age'), x => x.innerText)") or []
            r.log("%s ages: %s" % (name, json.dumps(ag)))
            check(len(ag) == 7 and not any("NaN" in x for x in ag), "%s: Start of day shows how old each of its 7 sources is" % name)
            page.evaluate("() => { const e = document.getElementById('s-hold'); if (e) e.scrollIntoView({block:'start'}); }")
            page.wait_for_timeout(400)
            shots["%s-s-hold" % name] = page.screenshot(type="jpeg", quality=60)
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
        r.fail("sell rules on portfolio assets: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("sell rules cover every portfolio-engine holding; Start of day shows them on desktop and phone")
