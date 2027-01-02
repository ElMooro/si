#!/usr/bin/env python3
"""ops 16411 - the main chart opens the world yield curves and shows the engine's own newest reading (read only).  Prints no keys."""
from pathlib import Path
import base64
import gzip
import importlib.util
import json
import sys
import time

HERE = Path(__file__).resolve()
sys.path.insert(0, str(HERE.parents[1]))
sys.path.insert(0, str(HERE.parents[1] / "checks"))


def main():
    import boto3
    from ops_report import report
    import door_browser as D
    raw = boto3.client("s3", "us-east-1").get_object(Bucket="justhodl-dashboard-live", Key="data/world-curves.json")["Body"].read()
    doc = {x["id"]: x for x in json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)["lines"]}
    spec = importlib.util.spec_from_file_location("ops_6846", next(HERE.parent.glob("ops_6846_*.py")))
    A = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(A)
    bad = []
    with report("ops_16411_world_curves_chart") as r:
        with A.ensure_playwright(r.log)() as p:
            browser = A.launch(p, r.log)
            ctx = browser.new_context(viewport={"width": 1440, "height": 900})
            ctx.add_cookies([D.cookie()])
            ctx.route("**/*", D.as_the_app())
            page = ctx.new_page()
            page.on("response", lambda q: ("worldcurves" in q.url or "/series" in q.url) and r.log("%s %s" % (q.status, q.url[:170])))
            for sid in ("NUSJP", "NAUJP", "NBRUS", "NUSCH", "DE3M10Y", "CMXUS10", "USFLY", "EASPLIT", "NUSJP"):
                page.goto("https://justhodl.ai/chart.html?s=lib:worldcurves/%s&n=%d" % (sid, time.time()), wait_until="domcontentloaded", timeout=90000)
                line = ""
                for _ in range(20):
                    page.wait_for_timeout(1000)
                    try:
                        line = page.evaluate("() => (document.body.innerText.match(/Scalar[^\\n]*/) || [''])[0]")
                    except Exception:  # noqa: BLE001
                        line = ""
                    if line:
                        break
                v, d = doc[sid]["v"], doc[sid]["date"]
                near = line and d in line and any(abs(float(t) - v) < 0.006 for t in line.replace("%", " ").split() if t.replace(".", "", 1).replace("-", "", 1).isdigit())
                (r.ok if near else r.fail)("%s: engine %s on %s, chart says: %s" % (sid, v, d, line[:200]))
                if not near:
                    bad.append(sid)
                    r.log("page says: " + " | ".join(page.evaluate("() => document.body.innerText").split("\n"))[:1500])
                if not near or sid == "NAUJP":
                    img = page.screenshot(type="jpeg", quality=50)
                    b = base64.b64encode(img).decode()
                    r.lines += ["<!-- SHOT chart2 %d bytes" % len(img)] + [b[i:i + 3000] for i in range(0, len(b), 3000)] + ["SHOT-END -->"]
            browser.close()
    if bad:
        sys.exit(1)


if __name__ == "__main__":
    main()
