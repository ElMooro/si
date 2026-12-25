#!/usr/bin/env python3
"""ops 18037 - with the symbol engine back on and the site's sign-in on: do the seven chart numbers moved from DBnomics to their
publishers draw on the live chart, and does data.html still list every provider?  Reads only; prints no keys."""
from pathlib import Path
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
BASE = "https://justhodl.ai"
WANT = {"NZUP": "2026-07", "JPUP": "2026-09", "EULTUR": "2024", "ALRSYY": "2026-08", "FIWM": "2026-01", "MTCU": "2026-01", "BNINTR": "2026-05"}      # at least this new


def main():
    import boto3
    from ops_report import report
    import door_browser as D
    spec = importlib.util.spec_from_file_location("a", next((ROOT / "aws/ops/STAGED").glob("ops_6846_*.py")))
    A = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(A)
    fails = []
    with report("ops_18037_moved_numbers_live") as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:900])
            if not ok:
                fails.append(t)
        lam, s3 = boto3.client("lambda", region_name="us-east-1"), boto3.client("s3", region_name="us-east-1")
        c = lam.get_function_concurrency(FunctionName="justhodl-symdir").get("ReservedConcurrentExecutions")
        r.log("symbol engine: reserved %s" % c)
        m = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/warm/free-lanes/alias-map.json")["Body"].read())["map"]
        r.log("alias map: %s" % {k: m["ECONOMICS:" + k]["kind"] for k in WANT})
        if c == 0:
            r.log("the engine is still off: only data.html can be read")
        with A.ensure_playwright(r.log)() as p:
            b = A.launch(p, r.log)
            ctx = b.new_context(viewport={"width": 1440, "height": 900})
            ctx.add_cookies([D.cookie()])
            ctx.route("**/*", D.as_the_app())
            page, seen = ctx.new_page(), {}

            def answer(res):
                u = res.url
                for k in WANT:
                    if k in u and "series" in u:
                        try:
                            d = res.json()
                            o = d.get("ohlc") or d.get("obs") or []
                            if o:
                                seen[k] = (res.status, len(o), str(o[0][0])[:10], str(o[-1][0])[:10], o[-1][4] if len(o[-1]) > 4 else o[-1][1], str(d.get("source") or d.get("name"))[:80])
                            else:
                                seen.setdefault(k, (res.status, 0, str(d)[:160]))
                        except Exception as e:  # noqa: BLE001
                            seen.setdefault(k, (res.status, 0, type(e).__name__))
            page.on("response", answer)
            for k, day in (WANT.items() if c != 0 else ()):
                page.goto("about:blank")
                page.goto("%s/chart.html#s=ECONOMICS:%s&tf=1M" % (BASE, k), wait_until="domcontentloaded")
                end = time.time() + 45
                while time.time() < end and not (k in seen and seen[k][1]):
                    page.wait_for_timeout(500)
                page.wait_for_timeout(1500)
                try:
                    v = page.evaluate("() => { const v = window.jhGetView && window.jhGetView(); return v && v.symbol; }")
                except Exception:  # noqa: BLE001
                    v = None
                s = seen.get(k)
                check(bool(s and s[1] > 5 and s[3] >= day), "%s (chart shows %s): %s" % (k, v, s))
            page.goto(BASE + "/data.html", wait_until="domcontentloaded")
            end, n = time.time() + 60, None
            while time.time() < end and not n:
                page.wait_for_timeout(500)
                n = page.evaluate("() => { const h = document.getElementById('jh-data-providers'); return h && h.getAttribute('data-jdp-ready'); }")
            built = page.evaluate("() => fetch('/data-providers.json').then(r => r.json()).then(d => d.built)")
            shelf = page.evaluate("() => fetch('/data/provider-catalog.json').then(r => r.json()).then(d => d.generated_at || d.as_of || '')")
            check(int(n or 0) >= 330, "data.html lists %s providers, list made %s, stores read %s" % (n, built, shelf))
            b.close()
        d = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/direct-sources.json")["Body"].read())
        r.log("direct numbers: %s, %s" % (d["generated_at"], json.dumps(d["counts"])))
        x = boto3.client("ssm", region_name="us-east-1").describe_parameters(ParameterFilters=[{"Key": "Name", "Option": "BeginsWith", "Values": ["/justhodl/dol"]}])["Parameters"]
        r.log("the owner's Labor Department key: %s" % ("saved" if x else "not saved yet"))
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
