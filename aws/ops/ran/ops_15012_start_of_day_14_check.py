""" - Start of day 1.4.0 live check (book moves, asks including any split between tools), desktop and phone. Read-only.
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

NAME = "ops_15012_start_of_day_14_check"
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

    live = False
    for _ in range(60):
        try:
            if "the tools disagree" in p8040.get("/jh-start-of-day.js?x=%d" % time.time()):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(15)
    check(live, "justhodl.ai serves Start of day 1.4.0")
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
            page.goto("%s/start-of-day.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for _ in range(80):
                if safe_eval(page, "() => document.querySelectorAll('.sd-perf .sd-tile').length"):
                    break
                page.wait_for_timeout(500)
            tiles = safe_eval(page, "() => [].map.call(document.querySelectorAll('.sd-perf .sd-tile'), x => x.innerText.replace(/\\s+/g, ' '))") or []
            note = safe_eval(page, "() => [].map.call(document.querySelectorAll('#sd-hold > p.sd-dim'), x => x.innerText).join(' | ')") or ""
            r.log("%s: %s | %s" % (name, json.dumps(tiles), note[:400]))
            check(len(tiles) == 3 and all("S&P 500" in t for t in tiles) and not any("NaN" in t or "undefined" in t for t in tiles), "%s: three tiles of what moved the book" % name)
            asks = safe_eval(page, "() => [].map.call(document.querySelectorAll('#sd-asks li'), x => x.getAttribute('data-k') + ': ' + x.innerText)") or []
            r.log("%s asks: %s" % (name, json.dumps(asks)[:1500]))
            check(not any("NaN" in a or "undefined" in a for a in asks), "%s: asks read cleanly (%d)" % (name, len(asks)))
            check("No price record" not in note, "%s: every holding has a price record (MSTR, BMNR, BTBT included)" % name)
            wide = safe_eval(page, "() => document.documentElement.scrollWidth > window.innerWidth + 4")
            check(not wide, "%s: page fits the screen width" % name)
            page.evaluate("() => { const e = document.getElementById('s-hold'); if (e) e.scrollIntoView({block:'start'}); }")
            page.wait_for_timeout(400)
            shots["%s-s-hold" % name] = page.screenshot(type="jpeg", quality=60)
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
        r.fail("book moves: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("what moved the book live on desktop and phone")
