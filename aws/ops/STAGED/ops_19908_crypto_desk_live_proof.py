#!/usr/bin/env python3
"""ops 19908 - the crypto desk proven live (Khalid, Dec 31 21:14 and 21:46 UTC): both engines answer in the cloud, then the eight pages at 1440 and 390
pixels through the sign-in door, every part drawn, nothing wider than the screen, no broken words, and the icon and GO codes in the served files.
Prints counts and the pages' own words only."""
from pathlib import Path
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
NAME, BASE = "ops_19908_crypto_desk_live_proof", "https://justhodl.ai"
PAGES = [("crypto-desk", "data-cdk-ready"), ("crypto-strategies", "data-cst-ready"), ("crypto-dominance", "data-cdo-ready"), ("crypto-miners", "data-cmi-ready"), ("crypto-screener", "data-csc-ready"), ("crypto-fees", "data-cfe-ready"),
         ("crypto-seasons", "data-cse-ready"), ("crypto-together", "data-ctg-ready")]
ENGINES = ("justhodl-crypto-strategies", "justhodl-crypto-desk")
DOCS = ("crypto-strategies", "crypto-dominance", "crypto-miners-desk", "crypto-transfers", "crypto-seasons", "crypto-together", "crypto-desk", "crypto-screener", "crypto-fees")
CODES = ("CRYPTO", "CDOM", "ALTSN", "CMINE", "CXFER", "CSTRAT", "CSCRN")
STATE = """(m) => { const n = s => document.querySelectorAll(s).length, t = s => ((document.querySelector(s) || {}).innerText || '');
  const cut = [...document.querySelectorAll('.wrap svg')].flatMap(s => { const b = s.getBoundingClientRect(); return b.width ? [...s.querySelectorAll('text')].filter(x => { const c = x.getBoundingClientRect(); return c.width && (c.right > b.right + 2 || c.left < b.left - 2); }).map(x => x.textContent) : []; });
  const empty = [...document.querySelectorAll('.wrap [id^=x-]')].filter(x => !x.innerHTML.trim() && !/^(INPUT|SELECT|BUTTON)$/.test(x.tagName)).map(x => x.id);
  return {ready: document.body.getAttribute(m), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth, read: t('#x-read').slice(0, 900), status: t('#x-status'), tiles: n('#x-tiles .jc-tile'), rows: n('.wrap tbody tr'), lines: n('.wrap svg path'), first: [...document.querySelectorAll('.wrap table')].slice(0, 6).map(x => ((x.querySelector('tbody tr') || {}).innerText || '').slice(0, 24)), cut: cut.slice(0, 6), empty,
    bad: (document.querySelector('.wrap').innerText.match(/undefined|NaN|Infinity|\\[object/g) || []).length}; }"""


def main():
    from ops_report import report
    import boto3
    import door_browser as D
    from botocore.config import Config
    fails = []
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=620, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:1500])
            if not ok:
                fails.append(t)
            return ok
        if "norun" not in sys.argv:
            for e in ENGINES:
                t0 = time.time()
                x = lam.invoke(FunctionName=e, Payload=b"{}")
                out = x["Payload"].read().decode()[:900]
                check(x.get("FunctionError") is None and '"ok": true' in out, "%s %.0f s: %s" % (e, time.time() - t0, out))
        for k in DOCS:
            h = s3.head_object(Bucket="justhodl-dashboard-live", Key="data/%s.json" % k)
            r.log("%s %d bytes %s" % (k, h["ContentLength"], h["LastModified"]))
        spec = importlib.util.spec_from_file_location("a", next((ROOT / "aws/ops/STAGED").glob("ops_6846_*.py")))
        A = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(A)
        with A.ensure_playwright(r.log)() as pw:
            b = A.launch(pw, r.log)
            for w, hh in ((1440, 900), (390, 844)):
                ctx = b.new_context(viewport={"width": w, "height": hh})
                ctx.add_cookies([D.cookie()])
                ctx.route("**/*", D.as_the_app())
                for name, mark in PAGES:
                    p, errs = ctx.new_page(), []
                    p.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:200]))
                    try:
                        p.goto("%s/%s.html" % (BASE, name), wait_until="domcontentloaded", timeout=45000)
                        p.wait_for_function("(m) => document.body && document.body.getAttribute(m)", arg=mark, timeout=30000)
                        p.wait_for_timeout(1500)
                        s = p.evaluate(STATE, mark)
                    except Exception as e:  # noqa: BLE001
                        s = {"ready": None, "err": str(e)[:300]}
                    ok = s.get("ready") == "1" and s["wide"] <= 1 and not s["bad"] and not s["cut"] and not errs and s["tiles"] >= 3
                    check(ok, "%s %d: %s %s" % (name, w, json.dumps({k: v for k, v in s.items() if w == 1440 or k != "read"}, ensure_ascii=False), errs[:3]))
                    p.close()
                ctx.close()
            ctx = b.new_context(viewport={"width": 1440, "height": 900})
            ctx.add_cookies([D.cookie()])
            ctx.route("**/*", D.as_the_app())
            p = ctx.new_page()
            p.goto(BASE + "/bb-go.html", wait_until="domcontentloaded", timeout=45000)
            p.wait_for_timeout(2500)
            got = p.evaluate("""async (codes) => { const g = window.jhBbGo; const t = await (await fetch('/jh-tool-cats.js?x=' + Date.now())).text(); return {codes: codes.map(c => (g.catalog().find(x => x.id === c) || {}).href), icon: t.includes('"t-crypto"')}; }""", list(CODES))
            check(all(got["codes"]) and got["icon"], "GO codes and icon: %s" % json.dumps(got))
            b.close()
        if fails:
            r.log("%d checks failed" % len(fails))
            sys.exit(1)


if __name__ == "__main__":
    main()
