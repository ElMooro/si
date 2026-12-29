#!/usr/bin/env python3
"""ops 17607 - pictures of the section "What your brain taught it" of ai-progress.html drawn on
the runner from the repository's own files, on the live documents where they exist and the test ones otherwise (Khalid Dec 28 15:38 UTC).
The live pictures hold ideas from his notes, so they leave here encrypted to the working session and only counts are said in the open.
Changes nothing."""
from pathlib import Path
import base64
import gzip
import http.server
import importlib.util
import json
import re
import sys
import threading

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws/ops/checks")]
NAME, FIX = "ops_17607_ai_brain_preview", ROOT / "tests/fixtures/ai-progress"
KEYS = ("data/market-ai/progress.json", "data/market-ai.json", "data/market-ai/school.json", "data/market-ai/school-history.json")
PARTS = ("s-next", "s-grades", "s-misses", "s-brain")


def main():
    import boto3
    from ops_report import report
    import sealed_report
    look = next((ROOT / "scripts").rglob("brain_look.py")).read_text()
    cert = re.search(r"-----BEGIN CERTIFICATE-----.*?-----END CERTIFICATE-----\n", look, re.S).group(0)
    s3, live = boto3.client("s3", region_name="us-east-1"), {}
    for k in KEYS:
        try:
            b = s3.get_object(Bucket="justhodl-dashboard-live", Key=k)["Body"].read()
            live["/" + k] = gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
        except Exception as ex:  # noqa: BLE001
            print(k, type(ex).__name__)
    test = dict(live, **{"/data/market-ai/progress.json": (FIX / "progress.json").read_bytes(), "/data/market-ai/school.json": (FIX / "school.json").read_bytes(), "/data/market-ai/school-history.json": (FIX / "school-history.json").read_bytes()})
    docs = {}

    class H(http.server.SimpleHTTPRequestHandler):
        def __init__(self, *a, **k):
            super().__init__(*a, directory=str(ROOT), **k)

        def do_GET(self):
            p = self.path.split("?")[0]
            if p not in docs:
                return super().do_GET()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(docs[p])

        def log_message(self, *a):
            pass
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 8765), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    spec = importlib.util.spec_from_file_location("a", next((ROOT / "aws/ops/STAGED").glob("ops_6846_*.py")))
    A = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(A)
    with report(NAME) as r:
        shots = {}
        with A.ensure_playwright(r.log)() as p:
            browser = A.launch(p, r.log)
            for label, vp, scale in (("desktop", {"width": 1440, "height": 900}, 1), ("phone", {"width": 390, "height": 844}, 2)):
                for which, doc in (("test", test), ("live", live)):
                    if "/data/market-ai/school.json" not in doc:
                        continue
                    docs.clear()
                    docs.update(doc)
                    ctx = browser.new_context(viewport=vp, device_scale_factor=scale)
                    page, errs = ctx.new_page(), []
                    page.on("pageerror", lambda e: errs.append(str(e)[:200]))
                    page.on("console", lambda m: errs.append(m.text[:200]) if m.type == "error" and "school" in m.text else None)
                    page.goto("http://127.0.0.1:8765/ai-progress.html", wait_until="domcontentloaded")
                    page.wait_for_function("() => document.documentElement.getAttribute('data-sc-ready') === '1'", timeout=30000)
                    page.evaluate("() => { const c = window.JHAiSchool.state().d.short; if (c && c.calls.length) window.JHAiSchool.pick('vix_day'); }")
                    page.wait_for_timeout(1500)
                    bad = page.evaluate("() => (document.getElementById('ap-mk').innerText.match(/.{20}(undefined|NaN|\\[object|null).{20}/g) || []).slice(0, 5)")
                    rows = page.evaluate("() => ['sb-now', 'sb-map', 'sb-list'].map(i => (document.getElementById(i) || { querySelectorAll: () => [] }).querySelectorAll('tr,.sb-v,.ap-r,li').length)")
                    r.log("%s %s wide %s errors %s bad %s rows %s" % (label, which, page.evaluate("() => document.documentElement.scrollWidth - innerWidth"), errs if which == "test" else len(errs), bad if which == "test" else len(bad), rows))
                    for i in PARTS:
                        if page.evaluate("i => document.getElementById(i).hidden", i):
                            continue
                        shots["%s-%s-%s" % (label, which, i)] = page.locator("#" + i).screenshot(type="jpeg", quality=58 if scale == 1 else 36)
                    ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            if "-live-" in k:
                r.lines.append("<!-- SEALED %s\n%s-->" % (k, sealed_report.seal(b64, cert)))
                continue
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            r.lines += [b64[i:i + 3000] for i in range(0, len(b64), 3000)]
            r.lines.append("SHOT-END -->")


if __name__ == "__main__":
    main()
