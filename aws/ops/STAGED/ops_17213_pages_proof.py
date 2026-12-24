"""ops 17213 (Khalid 2026-12-24 13:54 UTC) - after the savings and brakes: the main pages still open with their figures, and their documents are as fresh
as before.  Reads only."""
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
PAGES = ["index.html", "chart.html", "chart-pro.html", "institutional-money.html", "bonds.html", "repo.html", "auctions.html", "world-curves.html", "library.html", "leaders.html",
         "strong.html", "buybacks.html", "global-markets.html", "flow-dates.html", "proven-tools.html", "pick-models.html", "quant-tools.html", "macro-economic-data.html", "accuracy.html",
         "start-of-day.html"]
STATE = """() => ({len: (document.body.innerText || '').length, bad: ((document.body.innerText || '').match(/undefined|\\bNaN\\b|\\[object/g) || []).length,
  draw: document.querySelectorAll('canvas,svg').length, rows: document.querySelectorAll('tr').length})"""


def main():
    from ops_report import report
    import door_browser as D
    spec = importlib.util.spec_from_file_location("ops_6846", next((ROOT / "aws/ops/STAGED").glob("ops_6846_*.py")))
    A = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(A)
    with report("ops_17213_pages_proof") as r:
        r.heading("ops 17213 - pages after the savings (read only)")
        import boto3
        s3 = boto3.client("s3", region_name="us-east-1")
        m = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/_freshness-monitor.json")["Body"].read())
        r.log("freshness monitor %s: %s" % (m.get("generated_at"), json.dumps({k: v for k, v in m.items() if isinstance(v, (int, float))})[:500]))
        t0, weak = time.time(), 0
        with A.ensure_playwright(r.log)() as p:
            browser = A.launch(p, r.log)
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            ctx.add_cookies([D.cookie()])
            ctx.route("**/*", D.as_the_app())
            for name in PAGES:
                page, errs, codes = ctx.new_page(), [], defaultdict(int)
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:120]))
                page.on("response", lambda x, codes=codes: codes.__setitem__(x.status, codes[x.status] + 1) if "justhodl" in x.url else None)
                try:
                    a = time.time()
                    page.goto("https://justhodl.ai/%s?n=%d" % (name, time.time()), wait_until="domcontentloaded", timeout=45000)
                    x = {"len": 0}
                    for _ in range(16):
                        page.wait_for_timeout(500)
                        x = page.evaluate(STATE)
                        if x["len"] > 1500 and x["draw"] > 2 and time.time() - a > 4:
                            break
                    good = x["len"] > 600 and not errs and not any(c >= 500 for c in codes)
                    weak += not good
                    (r.ok if good else r.warn)("%s %.1f s, %s, answers %s%s" % (name, time.time() - a, json.dumps(x), dict(codes), " errors: %s" % errs[:2] if errs else ""))
                except Exception as e:  # noqa: BLE001
                    weak += 1
                    r.warn("%s not opened: %s" % (name, type(e).__name__))
                page.close()
            browser.close()
        r.log("pages opened well: %d of %d in %d s, %s UTC" % (len(PAGES) - weak, len(PAGES), time.time() - t0, datetime.now(timezone.utc).isoformat()[:16]))


if __name__ == "__main__":
    main()
