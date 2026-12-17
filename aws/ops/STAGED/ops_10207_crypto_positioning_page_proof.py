#!/usr/bin/env python3
"""ops 10207 - live proof of crypto-positioning.html (justhodl-crypto-positioning 1.0.0) and the on-chain engine's CryptoQuant cut-off
(Khalid, 2026-12-17: "give me best crypto plan to improve crypto data in my system exponentially").

  1. waits for justhodl-crypto-positioning 1.0.1 (funding after the last monthly file estimated from the daily premium), runs it
     once, and checks data/crypto-positioning.json is 1.0.1, Bitcoin first, with current funding.
  2. justhodl-onchain-ratios: waits for its deploy, runs it once, and checks data/onchain-ratios.json no longer carries the
     November CryptoQuant block (CryptoQuant was dropped Dec 3) and says why.
  3. justhodl.ai/crypto-positioning.html at desktop and phone width: tiles, table Bitcoin first, history chart drawn, year-over-year
     view draws, no script error, nothing off the side. Screenshots go in the report (SHOT blocks). No presigned links or keys.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

NAME = "ops_10207_crypto_positioning_page_proof"
BUCKET = "justhodl-dashboard-live"
BASE = "https://justhodl.ai"
FN, FN_PUSHED = "justhodl-crypto-positioning", datetime(2026, 12, 17, 21, 30, 0, tzinfo=timezone.utc)
OCR, OCR_PUSHED = "justhodl-onchain-ratios", datetime(2026, 12, 17, 21, 22, 0, tzinfo=timezone.utc)
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()

PAGE_JS = """() => { try { const q = s => document.querySelector(s); const S = window.JHCryptoPositioning ? window.JHCryptoPositioning.state() : null;
  const rows = [...document.querySelectorAll('#cx-now tr[data-s]')].map(t => t.getAttribute('data-s'));
  return {status: (q('#cx-status') || {}).textContent || '', tiles: document.querySelectorAll('#cx-tiles .cx-tile').length, rows: rows,
    path: ((q('#cx-chart path') || {getAttribute: () => ''}).getAttribute('d') || '').length, note: (q('#cx-chart-note') || {}).textContent || '',
    test: document.querySelectorAll('#cx-test td.cx-c').length, coin: S ? S.coin : null, read: ((q('#cx-read') || {}).textContent || '').slice(0, 300),
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}; } catch (e) { return {err: String(e).slice(0, 160)}; } }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def get_text(url, timeout=60):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read().decode("utf-8", "replace")


def main():
    import boto3
    from ops_report import report
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        s3 = boto3.client("s3", region_name="us-east-1")
        lam = boto3.client("lambda", region_name="us-east-1")
        r.section("1. positioning engine 1.0.1")
        from botocore.config import Config
        lam_long = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=940, retries={"max_attempts": 0}))
        ready = False
        while time.time() - T0 < 30 * 60:
            cfg = lam.get_function(FunctionName=FN)["Configuration"]
            at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
            if at > FN_PUSHED and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
                ready = True
                r.log("deployed %s" % cfg["LastModified"])
                break
            time.sleep(30)
        if check(ready, "%s 1.0.1 is deployed" % FN):
            t1 = time.time()
            res = lam_long.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
            body = res["Payload"].read().decode("utf-8", "replace")
            r.log("run (%d s): %s %s" % (time.time() - t1, res.get("FunctionError") or "ok", body[:600]))
            check(not res.get("FunctionError"), "the run ended cleanly")
        doc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/crypto-positioning.json")["Body"].read())
        coins = [c.get("coin") for c in doc.get("coins") or []]
        check(doc.get("version") == "1.0.1" and coins[:1] == ["BTC"], "document %s, coins %s" % (doc.get("version"), coins))
        bl = ((doc.get("coins") or [{}])[0].get("latest") or {})
        check((bl.get("funding_estimated_days") or 0) > 0 and bl.get("funding_7d_ann_pct") is not None and -60 < bl["funding_7d_ann_pct"] < 120,
              "BTC funding %s%% a year, %s days estimated after %s" % (bl.get("funding_7d_ann_pct"), bl.get("funding_estimated_days"), bl.get("funding_through")))
        for c in doc.get("coins") or []:
            L = c.get("latest") or {}
            r.log("%s first %s latest %s crowding %s %s, OI %s, funding %s (est. days %s)" % (c.get("coin"), c.get("first_date"), L.get("date"), L.get("crowding"),
                  L.get("crowding_label"), L.get("oi_usd"), L.get("funding_7d_ann_pct"), L.get("funding_estimated_days")))
        r.log("read: %s" % doc.get("interpretation"))

        r.section("2. on-chain engine leaves out the November CryptoQuant figures")
        ready = False
        while time.time() - T0 < 30 * 60:
            cfg = lam.get_function(FunctionName=OCR)["Configuration"]
            at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
            if at > OCR_PUSHED and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
                ready = True
                r.log("deployed %s" % cfg["LastModified"])
                break
            time.sleep(30)
        if check(ready, "%s is deployed with the cut-off" % OCR):
            res = lam.invoke(FunctionName=OCR, InvocationType="RequestResponse", Payload=b"{}")
            r.log("run: status %s %s" % (res.get("StatusCode"), res.get("FunctionError") or ""))
            oc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/onchain-ratios.json")["Body"].read())
            check("cryptoquant" not in oc and "cryptoquant" not in (oc.get("eth") or {}) and "no longer used" in str(oc.get("cryptoquant_dropped")),
                  "data/onchain-ratios.json %s: %s" % (oc.get("generated_at"), oc.get("cryptoquant_dropped")))
            check(bool((oc.get("btc") or {})), "Bitcoin's free on-chain ratios are still there")

        r.section("3. crypto-positioning.html live")
        served = False
        while time.time() - T0 < 40 * 60:
            try:
                html = get_text("%s/crypto-positioning.html?nocache=%d" % (BASE, time.time() * 1000))
                if "jh-crypto-positioning.js" in html:
                    served = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(30)
        if not check(served, "justhodl.ai serves the page"):
            sys.exit(1)
        A = load("ops_6846")
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            for label, vp in (("desktop", {"width": 1440, "height": 900}), ("phone", {"width": 390, "height": 844})):
                ctx = browser.new_context(viewport=vp, user_agent=UA, device_scale_factor=2 if label == "phone" else 1)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
                page.goto("%s/crypto-positioning.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                x = {}
                for _ in range(60):
                    x = page.evaluate(PAGE_JS)
                    if x.get("rows") and x.get("path", 0) > 100:
                        break
                    page.wait_for_timeout(1000)
                r.log("%s: %s" % (label, json.dumps(x)[:900]))
                check((x.get("rows") or [None])[0] == "BTC" and x.get("tiles", 0) >= 3, "%s: %d tiles, table rows %s, Bitcoin first" % (label, x.get("tiles", 0), x.get("rows")))
                check(x.get("path", 0) > 100 and "Crowding" in x.get("note", ""), "%s: history chart drawn (%s)" % (label, x.get("note", "")[:160]))
                check(x.get("test", 0) >= 3, "%s: what-came-next table has %s cells" % (label, x.get("test")))
                check((x.get("wide") or 0) <= 0, "%s: nothing off the side (%s px)" % (label, x.get("wide")))
                shots["%s-positioning-top" % label] = page.screenshot(type="jpeg", quality=60 if label == "desktop" else 50)
                page.evaluate("() => { const e = document.getElementById('s-hist'); if (e) e.scrollIntoView(); }")
                page.wait_for_timeout(800)
                shots["%s-positioning-history" % label] = page.screenshot(type="jpeg", quality=60 if label == "desktop" else 50)
                if label == "desktop":
                    page.evaluate("() => { const c = document.querySelector('#cx-view [data-k=yoy]'); if (c) c.click(); }")
                    page.wait_for_timeout(800)
                    y = page.evaluate(PAGE_JS)
                    check(y.get("path", 0) > 100 and "on a year" in y.get("note", ""), "year-over-year view draws: %s" % y.get("note", "")[:160])
                    page.evaluate("() => { const c = document.querySelector('#cx-metric [data-k=oi_to_mcap_pct]'); if (c) c.click(); }")
                    page.wait_for_timeout(800)
                    shots["desktop-positioning-oi-yoy"] = page.screenshot(type="jpeg", quality=60)
                check(not errs, "%s: no script error%s" % (label, (": " + "; ".join(errs[:3])) if errs else ""))
                ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), screenshots=len(shots))
        if not fails:
            r.ok("crypto leverage page live: %s/crypto-positioning.html" % BASE)
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
