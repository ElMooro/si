""" - pre-trade stress scenarios on Start of day (Khalid, 2026-12-23 03:36 UTC: "...get it exactly how would hedge funds
and institutional investors want it").

Same browser walk as ops 15007 (desktop 1440, phone 390; starting list, then a saved mix; 10% GLD and 5% NVDA), now also reading the
stress table under each check: seven scenarios with the book now against the book with the change. Read-only. Screenshots.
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

NAME = "ops_15010_pretrade_stress_proof"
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

    want = "stressHtml"
    live = False
    for _ in range(80):
        try:
            if want in p8040.get("/jh-start-of-day.js?x=%d" % time.time()) and 'id="sd-ckout"' in p8040.get("/start-of-day.html?x=%d" % time.time()):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(15)
    check(live, "justhodl.ai serves start-of-day.html and its script")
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
            for mode in ("starting", "saved"):
                if mode == "saved":
                    page.evaluate("() => localStorage.setItem('jh-portfolio-mix', JSON.stringify({v:1,name:'Test book',books:{'Test book':[['SPY',50],['NVDA',20],['BTC',10]]},amount:50000}))")
                page.goto("%s/start-of-day.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                for _ in range(120):
                    if safe_eval(page, "() => document.body.getAttribute('data-sd-check')"):
                        break
                    page.wait_for_timeout(500)
                info = safe_eval(page, """() => ({ready: document.body.getAttribute('data-sd-ready'), check: document.body.getAttribute('data-sd-check'),
                    rows: [].map.call(document.querySelectorAll('#sd-hold tr[data-s]'), x => x.getAttribute('data-s')), tiles: document.querySelectorAll('#sd-house .sd-tile').length,
                    tileText: [].map.call(document.querySelectorAll('#sd-house .sd-tile'), x => x.innerText.replace(/\\s+/g, ' ')).join(' | '), asks: document.getElementById('sd-asks').innerText.slice(0, 600),
                    status: document.getElementById('sd-status').innerText, events: document.querySelectorAll('#sd-events li').length, trust: document.querySelectorAll('#sd-trust li').length,
                    changes: document.getElementById('sd-changes').innerText.slice(0, 300), msg: document.getElementById('sd-ckmsg').innerText,
                    nan: /NaN|undefined/.test(document.querySelector('.container').innerText), wide: document.documentElement.scrollWidth > window.innerWidth + 4})""") or {}
                r.log("%s %s: %s" % (name, mode, json.dumps(info)[:2500]))
                rows = info.get("rows") or []
                check(info.get("ready") == "1" and info.get("check") == "1" and rows[:1] == ["SPY"] and info.get("tiles") == 4 and not info.get("nan"),
                      "%s %s: desk drawn, S&P 500 first (%s), pre-trade check ready" % (name, mode, ",".join(rows)))
                if mode == "saved":
                    check("NVDA" in rows and "BILL" in rows and "Test book" in (info.get("status") or ""), "%s: the saved mix becomes the book" % name)
                check(not info.get("wide"), "%s %s: page fits the screen width" % (name, mode))
                for sym, add in (("GLD", "10"), ("NVDA", "5")):
                    page.fill("#sd-sym", sym)
                    page.fill("#sd-add", add)
                    page.click("#sd-run")
                    ck = None
                    for _ in range(80):
                        ck = safe_eval(page, "(s) => document.body.getAttribute('data-sd-checked') === s ? {v: document.getElementById('sd-verdict').getAttribute('data-v'), say: document.getElementById('sd-verdict').innerText, rows: [].map.call(document.querySelectorAll('#sd-ckout table:not(.sd-stress) tbody tr'), x => x.innerText.replace(/\\s+/g, ' ')), extra: [].map.call(document.querySelectorAll('#sd-ckout .sd-list li'), x => x.innerText)} : null", sym)
                        if ck:
                            break
                        page.wait_for_timeout(500)
                    sx = safe_eval(page, "() => [].map.call(document.querySelectorAll('#sd-ckout table.sd-stress tbody tr'), x => x.innerText.replace(/\\s+/g, ' '))") or []
                    r.log("%s %s stress %s: %s" % (name, mode, sym, json.dumps(sx)[:1200]))
                    check(len(sx) >= 5 and not any("NaN" in x for x in sx), "%s %s: %d stress scenarios under the %s check" % (name, mode, len(sx), sym))
                    r.log("%s %s check %s: %s" % (name, mode, sym, json.dumps(ck)[:1500]))
                    check(bool(ck) and ck.get("v") in ("better", "worse", "about the same") and len(ck.get("rows") or []) == 6 and not any("NaN" in x for x in ck.get("rows") or []),
                          "%s %s: pre-trade check of %s%% %s reads %s" % (name, mode, add, sym, (ck or {}).get("v")))
                for sec in ("s-check",):
                    page.evaluate("(s) => { const e = document.getElementById(s); if (e) e.scrollIntoView({block:'start'}); }", sec)
                    page.wait_for_timeout(300)
                    shots["%s-%s-%s" % (name, mode, sec)] = page.screenshot(type="jpeg", quality=60)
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
        r.fail("start of day: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("pre-trade check with stress scenarios live on desktop and phone")
