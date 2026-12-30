#!/usr/bin/env python3
"""ops 19734 - the industry signs inside the picking engines, live (Khalid, Dec 30 20:27 UTC): Best trades and Proven tools run once with the new code
(argument "engines"), and the line on the pages that pick stocks and on the pages that show the raw signs, read through the sign-in door."""
from pathlib import Path
import gzip
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
NAME, BASE, BUCKET = "ops_19734_boom_signs_in_engines", "https://justhodl.ai", "justhodl-dashboard-live"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
PICK = ["pick-models", "asset-picker", "best-trades", "katlin", "fortress", "buy-check", "buy-screener", "opportunity-finder", "investor-styles", "leaders", "explosive", "theme-heat", "who-buys"]
RAW = ["industry-cycle", "port-cargo", "manufacturing", "commodity-monitor", "import-canary", "korea-trade", "grid-queue"]


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import door_browser as D
    fails, s3 = [], boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=600, retries={"max_attempts": 0}))

    def doc(k):
        raw = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    with report(NAME) as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:1200])
            if not ok:
                fails.append(t)
        import jh_pass  # noqa: F401
        for fn, key in (("justhodl-best-trades", "data/best-trades.json"), ("justhodl-tool-verdicts", "data/tool-verdicts.json")):
            c = lam.get_function_configuration(FunctionName=fn)
            r.log("%s: code of %s" % (fn, c["LastModified"][:16]))
            if fn.endswith("best-trades") and doc(key).get("version") == "1.3.0":
                r.log("already ran with the new code")
                continue
            z = lam.invoke(FunctionName=fn, Payload=b"{}")
            b = z["Payload"].read()[:300]
            check(z["StatusCode"] == 200 and not z.get("FunctionError"), "%s ran: %s" % (fn, b))
        d = doc("data/best-trades.json")
        w = [(p["t"], (p.get("industry_signs") or {}).get("industry"), (p.get("industry_signs") or {}).get("score"), [x for x in p["against"] if x.startswith("Its industry,")]) for p in d["picks"]]
        r.log("best trades %s: %s" % (d.get("version"), json.dumps(w)))
        check(d.get("version") == "1.3.0" and any(x[1] for x in w), "best trades carries the industry signs")
        check(all(bool(x[3]) == (x[2] is not None and x[2] < 20) for x in w), "the warning stands beside exactly the picks with a score under 20")
        t = next((x for x in doc("data/tool-verdicts.json")["tools"] if x["id"] == "boomsigns"), None)
        check(bool(t), "proven tools lists it: %s" % json.dumps(t)[:500])
        spec = importlib.util.spec_from_file_location("a", next((ROOT / "aws/ops/STAGED").glob("ops_6846_*.py")))
        A = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(A)
        with A.ensure_playwright(r.log)() as p:
            browser = A.launch(p, r.log)
            for size in ((1440, 900), (390, 844)):
                ctx = browser.new_context(viewport={"width": size[0], "height": size[1]}, user_agent=UA)
                ctx.add_cookies([D.cookie()])
                ctx.route("**/*", D.as_the_app())
                todo = PICK + RAW if size[0] > 1000 else ["best-trades", "pick-models", "port-cargo", "katlin"]
                tabs = []
                for q in todo:                                      # all open side by side, so the wait is shared
                    page, errs = ctx.new_page(), []
                    page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:140]))
                    try:
                        page.goto("%s/%s.html?n=%d" % (BASE, q, time.time()), wait_until="domcontentloaded", timeout=60000)
                    except Exception as ex:  # noqa: BLE001
                        errs.append(repr(ex)[:120])
                    tabs.append((q, page, errs))
                tabs[-1][1].wait_for_timeout(25000)
                for q, page, errs in tabs:
                    try:
                        z = page.evaluate("() => { const e = document.getElementById('jh-boom-note'); if (!e || e.hidden) return null; const b = e.getBoundingClientRect(); return [e.textContent.slice(0, 420), Math.round(b.width), Math.round(b.height), document.documentElement.scrollWidth - document.documentElement.clientWidth]; }")
                    except Exception as ex:  # noqa: BLE001
                        z = None
                        errs.append(repr(ex)[:120])
                    r.log("%d %s: %s %s" % (size[0], q, json.dumps(z, ensure_ascii=False), errs[:1]))
                    if q in ("best-trades", "pick-models", "katlin", "fortress", "buy-screener") or q in RAW:
                        check(bool(z) and z[1] > 250 and z[2] < 260 and "undefined" not in z[0], "%d %s shows the line" % (size[0], q))
                ctx.close()
            browser.close()
        r.kv(problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
