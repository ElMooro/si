#!/usr/bin/env python3
"""ops 16410 - the search library learns the world yield curves now instead of at 07:10 UTC (Khalid Dec 23 19:31 UTC).
The data library is listed once more so that it holds the new provider, then the search library is rebuilt from it; the main chart opens four of the curves and the search finds them.  Prints no keys."""
from pathlib import Path
from datetime import datetime, timezone
import base64
import gzip
import json
import importlib.util
import sys
import time

import boto3

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
B, T0 = "justhodl-dashboard-live", time.time()


def look(r):
    """the main chart and the site's search, in a signed-in browser"""
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "checks"))
    import door_browser as D
    path = next(Path(__file__).parent.glob("ops_6846_*.py"))
    spec = importlib.util.spec_from_file_location("ops_6846", path)
    A = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(A)
    good = True

    def check(yes, t):
        nonlocal good
        good = good and bool(yes)
        (r.ok if yes else r.fail)(t)
    with A.ensure_playwright(r.log)() as p:
        browser = A.launch(p, r.log)
        ctx = browser.new_context(viewport={"width": 1440, "height": 900})
        ctx.add_cookies([D.cookie()])
        ctx.route("**/*", D.as_the_app())
        page = ctx.new_page()

        def go(path_, ready, most=30):
            page.goto("https://justhodl.ai" + path_, wait_until="domcontentloaded", timeout=90000)
            for _ in range(most):
                try:
                    page.wait_for_timeout(1000)
                    if page.evaluate(ready):
                        break
                except Exception:  # noqa: BLE001
                    pass
        for sid, name in (("BTPBUND", "BTP"), ("US2S10S", "Treasury"), ("CUSJP2", "Japan"), ("DE2S10S", "Germany")):
            go("/chart.html?s=lib:worldcurves/%s&n=%d" % (sid, time.time()), "() => document.body.innerText.includes('%s')" % name)
            page.wait_for_timeout(5000)
            body = page.evaluate("() => document.body.innerText")
            bad = [w for w in ("history unavailable", "no other series is substituted", "No data for") if w.lower() in body.lower()]
            check(not bad and name in body, "main chart opens %s %s" % (sid, bad))
            if sid == "BTPBUND":
                img = page.screenshot(type="jpeg", quality=55)
                b64 = base64.b64encode(img).decode()
                r.lines.append("<!-- SHOT chart %d bytes" % len(img))
                r.lines += [b64[i:i + 3000] for i in range(0, len(b64), 3000)]
                r.lines.append("SHOT-END -->")
        go("/my-heatmap.html?n=%d" % time.time(), "() => !!window.JHSearchLib")
        for q in ("btp bund", "us yield curve", "10-year minus 2-year", "japan carry", "germany yield curve", "france germany 10-year"):
            try:
                found = page.evaluate("async q => { const o = await window.JHSearchLib.search(q, {limit: 40}); return (o.rows || []).filter(x => String(x.id).includes('worldcurves')).map(x => x.name).slice(0, 3); }", q)
            except Exception as e:  # noqa: BLE001
                found = str(e)[:160]
            check(isinstance(found, list) and found, "search '%s' finds %s" % (q, found))
        browser.close()
    return good


def main():
    from ops_report import report
    ok = True
    with report("ops_16410_world_curves_search") as r:
        s3 = boto3.client("s3", region_name="us-east-1")
        lam = boto3.client("lambda", region_name="us-east-1")

        def doc(k):
            raw = s3.get_object(Bucket=B, Key=k)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        def step(fn, key, good, most):
            t = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
            lam.invoke(FunctionName=fn, InvocationType="Event", Payload=b"{}")
            t1 = time.time()
            while time.time() - t1 < most:
                time.sleep(10)
                d = doc(key)
                if (d.get("generated_at") or "")[:19] >= t:
                    done = good(d)
                    (r.ok if done else r.fail)("%s ran in %d s: %s" % (fn, time.time() - t1, done))
                    return bool(done)
            r.fail("%s wrote nothing in %d s" % (fn, most))
            return False
        ok = step("justhodl-data-library", "data/library/index.json", lambda d: [(p["slug"], p.get("series")) for p in d["providers"] if p["slug"] == "worldcurves"], 600) \
            and step("justhodl-search-library", "data/search-lib/manifest.json", lambda d: "%s documents, library of %s" % (d["docs"], d["library_generated_at"]), 840)
        ok = look(r) and ok
        r.kv(seconds=round(time.time() - T0))
    if not ok:
        sys.exit(1)


if __name__ == "__main__":
    main()
