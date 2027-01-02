#!/usr/bin/env python3
"""ops 17706 - pictures of investor-styles.html drawn on the runner from the repository's own files and the live documents (or a dry
build of them), to check its looks before the site build is through (Khalid Dec 24 19:03 UTC).  Changes nothing; prints no keys."""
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
NAME = "ops_17706_investor_styles_preview"
KEYS = ("data/investor-styles.json", "data/investor-styles/trades.json", "data/investor-styles/record.json")
CLIP = """() => ({wide: document.documentElement.scrollWidth - document.documentElement.clientWidth, clip: [...document.querySelectorAll('#is-line, .is-lad')].map(s => { const b = s.getBoundingClientRect(); return [s.id, [...s.querySelectorAll('text')].filter(x => { const c = x.getBoundingClientRect(); return c.right > b.right + 1 || c.left < b.left - 1 || c.top < b.top - 1; }).map(x => x.textContent)]; }).filter(x => x[1].length)})"""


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
    if "/" + KEYS[0] not in docs:
        sys.path[:0] = [str(ROOT / "aws" / "shared"), str(ROOT / "aws" / "lambdas" / "justhodl-investor-styles" / "source")]
        import lambda_function as E
        doc, trades, _ = E.seed(dry=True)
        docs["/" + KEYS[0]], docs["/" + KEYS[1]] = json.dumps(doc).encode(), json.dumps(trades).encode()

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
                ctx = browser.new_context(viewport=vp, device_scale_factor=scale)
                page, errs = ctx.new_page(), []
                page.on("pageerror", lambda e: errs.append(str(e)[:200]))
                page.goto("http://127.0.0.1:8765/investor-styles.html", wait_until="domcontentloaded")
                page.wait_for_function("() => document.documentElement.getAttribute('data-is-ready') === '1'", timeout=30000)
                page.evaluate("() => { const h = document.querySelector('header'); h.style.position = 'static'; }")
                page.wait_for_timeout(1500)
                r.log("%s %s errors %s" % (label, json.dumps(page.evaluate(CLIP)), errs))
                ids = page.evaluate("() => [...document.querySelectorAll('section')].map(s => s.id)")
                for i in ids:
                    shots["%s-%s" % (label, i)] = page.locator("#" + i).screenshot(type="jpeg", quality=60 if scale == 1 else 42)
                page.evaluate("() => { window.JHInvestorStyles.choose('wyckoff'); document.querySelectorAll('#is-one .is-h')[0].open = true; }")
                shots[label + "-wyckoff"] = page.locator("#s-style").screenshot(type="jpeg", quality=60 if scale == 1 else 42)
                page.evaluate("() => { window.JHInvestorStyles.choose('oneil'); window.JHInvestorStyles.set('line', 'yoy'); }")
                shots[label + "-oneil"] = page.locator("#s-style").screenshot(type="jpeg", quality=55 if scale == 1 else 42)
                shots[label + "-yoy"] = page.locator("#is-line").screenshot(type="jpeg", quality=55)
                ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            r.lines += [b64[i:i + 3000] for i in range(0, len(b64), 3000)]
            r.lines.append("SHOT-END -->")


if __name__ == "__main__":
    main()
