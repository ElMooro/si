#!/usr/bin/env python3
"""ops 18901 - pictures of the coding side of ai-progress.html drawn on the runner from the repository's own files, with the test record
and the live one when it exists (Khalid Dec 27 14:00 UTC: "My ai should also learn and practice how to code EVERYTHING").  Changes nothing."""
from pathlib import Path
import base64
import gzip
import http.server
import importlib.util
import json
import sys
import threading

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_18901_my_ai_code_preview"
KEYS = ("data/code-ai.json", "data/market-ai/progress.json", "data/market-ai.json")


def main():
    import boto3
    from ops_report import report
    s3, docs = boto3.client("s3", region_name="us-east-1"), {}
    for k in KEYS:
        try:
            b = s3.get_object(Bucket="justhodl-dashboard-live", Key=k)["Body"].read()
            docs["/" + k] = gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
        except Exception as ex:  # noqa: BLE001
            print(k, type(ex).__name__)
    docs["/fixture"] = (ROOT / "tests/fixtures/ai-code/code-ai.json").read_bytes()
    live = docs.get("/" + KEYS[0])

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
                for which, doc in (("test", docs["/fixture"]), ("live", live)):
                    if not doc:
                        continue
                    docs["/" + KEYS[0]] = doc
                    ctx = browser.new_context(viewport=vp, device_scale_factor=scale)
                    page, errs = ctx.new_page(), []
                    page.on("pageerror", lambda e: errs.append(str(e)[:200]))
                    page.goto("http://127.0.0.1:8765/ai-progress.html" + "#code", wait_until="domcontentloaded")
                    page.wait_for_function("() => document.documentElement.getAttribute('data-cd-ready') === '1'", timeout=30000)
                    page.wait_for_timeout(1500)
                    r.log("%s %s wide %s errors %s" % (label, which, page.evaluate("() => document.documentElement.scrollWidth - innerWidth"), errs))
                    page.evaluate("() => { const b = document.querySelector('#cd-days [data-day=\"2026-12-28\"]'); if (b) b.click(); const d = document.querySelector('#cd-w details'); if (d) d.open = true; scrollTo(0, 0); }")
                    page.wait_for_timeout(300)
                    shots["%s-%s-top" % (label, which)] = page.screenshot(type="jpeg", quality=60 if scale == 1 else 42)
                    for i in ("code", "c-score", "c-better", "c-total", "c-rules", "c-work", "c-how"):
                        shots["%s-%s-%s" % (label, which, i)] = page.locator("#" + i).screenshot(type="jpeg", quality=60 if scale == 1 else 42)
                    ctx.close()
                if label == "desktop":
                    page = browser.new_page(viewport=vp)
                    page.goto("http://127.0.0.1:8765/ai-progress.html", wait_until="domcontentloaded")
                    page.wait_for_timeout(2500)
                    page.evaluate("() => { document.querySelector('.jhnav-handle').click(); }")
                    page.wait_for_timeout(1500)
                    page.evaluate("() => { document.querySelector('[data-icon=t-model]').click(); }")
                    page.wait_for_timeout(500)
                    shots["icon"] = page.screenshot(type="jpeg", quality=65)
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            r.lines += [b64[i:i + 3000] for i in range(0, len(b64), 3000)]
            r.lines.append("SHOT-END -->")


if __name__ == "__main__":
    main()
