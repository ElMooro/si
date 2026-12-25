#!/usr/bin/env python3
"""ops 18039 - weekly jobless claims on the live chart, and the Labor Department's line on data.html, read in the owner's app view.  Reads only; prints no keys."""
from pathlib import Path
import importlib.util
import json
import re
import urllib.parse
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
BASE = "https://justhodl.ai"
WANT = {"ICSA": "2026-12-19", "CCSA": "2026-12-12"}      # FRED's newest weeks


def main():
    import boto3
    from ops_report import report
    import door_browser as D
    spec = importlib.util.spec_from_file_location("a", next((ROOT / "aws/ops/STAGED").glob("ops_6846_*.py")))
    A = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(A)
    fails = []
    with report("ops_18039_claims_on_the_chart") as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:900])
            if not ok:
                fails.append(t)
        lam, s3 = boto3.client("lambda", region_name="us-east-1"), boto3.client("s3", region_name="us-east-1")
        c = lam.get_function_concurrency(FunctionName="justhodl-symdir").get("ReservedConcurrentExecutions")
        r.log("symbol engine: reserved %s" % c)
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
                    if re.search(r"[=:/]%s(?![A-Za-z0-9])" % k, urllib.parse.unquote(u)):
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
                page.goto("%s/chart.html#s=fred:%s&tf=1W" % (BASE, k), wait_until="domcontentloaded")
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
            line = page.evaluate("() => { const x = [...document.querySelectorAll('#jh-data-providers .jdp-r')].find(e => /Department of Labor/.test(e.textContent)); return x && x.textContent; }")
            check("jobless claims" in str(line), "its line: %s" % line)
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
