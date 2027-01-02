""" - strict result on the decision pages (Khalid, 2026-12-23 03:36 UTC: "...get it exactly how would hedge funds and
institutional investors want it").

In a real browser (desktop 1440, phone 390): pick-models.html scorecard has an "After costs, from 2011" column with a chip per model;
buy-check.html shows the strict re-test of the 50%-under-the-record-high rule; theme-heat.html, combined-score.html and
regime-board.html show the strict line under their tested record. Read-only. Screenshots in SHOT blocks.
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

NAME = "ops_15008_strict_on_decision_pages"
BASE = "https://justhodl.ai"
BUCKET = "justhodl-dashboard-live"


def s3json(s3, key):
    import gzip
    raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)



PAGES = [
    ("/pick-models.html", "jh-pick-models.js", "() => document.querySelectorAll('#pm-score .pm-st').length", lambda v: (v or 0) >= 20, "s-score"),
    ("/buy-check.html", "jh-buy-check.js", "() => document.body.getAttribute('data-bc-strict') && document.querySelectorAll('[data-bc-strict]').length", lambda v: (v or 0) >= 2, "bc-record"),
    ("/theme-heat.html", "jh-theme-heat.js", "() => document.querySelectorAll('.jh-st-line').length", lambda v: (v or 0) >= 2, "th-record"),
    ("/combined-score.html", "jh-combined-score.js", "() => document.querySelectorAll('#cs-record .jh-st-line').length", lambda v: (v or 0) >= 1, "cs-record"),
    ("/regime-board.html", "jh-regime-board.js", "() => document.querySelectorAll('#rb-test-tiles .jh-st-line').length", lambda v: (v or 0) >= 1, "rb-test-tiles"),
]

with report(NAME) as r:
    fails, shots = [], {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    for path, js, _, _, _ in PAGES:
        want = (ROOT / js).read_text()[-300:]
        live = False
        for _ in range(60):
            try:
                if want in p8040.get("/%s?x=%d" % (js, time.time())) and "jh-strict-note" in p8040.get("%s?x=%d" % (path, time.time())) + ("jh-strict-note" if path in ("/pick-models.html", "/buy-check.html") else ""):
                    live = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(15)
        check(live, "justhodl.ai serves the new %s" % js)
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
            for path, js, probe, ok, sec in PAGES:
                page.goto("%s%s?nocache=%d" % (BASE, path, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                v = None
                for _ in range(90):
                    v = safe_eval(page, probe)
                    if ok(v):
                        break
                    page.wait_for_timeout(700)
                txt = safe_eval(page, "() => [].map.call(document.querySelectorAll('.jh-st-line, [data-bc-strict] , #pm-score tr[data-id]'), x => x.innerText.replace(/\\s+/g, ' ').slice(0, 260)).slice(0, 6)") or []
                r.log("%s %s: %s | %s" % (name, path, v, json.dumps(txt)[:1500]))
                check(ok(v) and not any("NaN" in t or "undefined" in t for t in txt), "%s %s: strict result shown (%s)" % (name, path, v))
                page.evaluate("(s) => { const e = document.getElementById(s); if (e) e.scrollIntoView({block:'start'}); }", sec)
                page.wait_for_timeout(500)
                shots["%s-%s" % (name, path.strip('/').replace('.html', ''))] = page.screenshot(type="jpeg", quality=60)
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
        r.fail("strict on decision pages: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("strict result on picking models, buy checklist, themes, combined score and regime board, desktop and phone")
