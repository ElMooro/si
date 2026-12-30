#!/usr/bin/env python3
"""ops 19643 - pictures of season.html drawn on the runner from the repository's own files and the live documents, to check its looks before
it goes up (Khalid Dec 30 17:17 UTC).  Changes nothing.  The pictures are sealed for the session that builds the page."""
from pathlib import Path
import base64
import gzip
import http.server
import importlib.util
import json
import sys
import threading

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "ops" / "checks"), str(ROOT / "aws" / "shared")]
NAME = "ops_19643_season_preview"
CERT = """-----BEGIN CERTIFICATE-----
MIIEGTCCAoGgAwIBAgIUE52ordj2NkOe4cp54+WZJzLLKd0wDQYJKoZIhvcNAQEL
BQAwHDEaMBgGA1UEAwwRb3BzLXNlYWxlZC1zZWFzb24wHhcNMjYxMjMwMTcyMjI4
WhcNMjcwMjI4MTcyMjI4WjAcMRowGAYDVQQDDBFvcHMtc2VhbGVkLXNlYXNvbjCC
AaIwDQYJKoZIhvcNAQEBBQADggGPADCCAYoCggGBALrYcUCZMiAr+8PhJUPd7c44
GLHTE4wFPb190+aHvYwyJB/g/ss0s+wf8bP52IhrsGuLNro54Stc1F7f000zuJCs
Yarc0cc+k23lBVjbL26JfOrzsTh79J8/9fu+rF2x8rQVmuP97lOG6yejUnKO+0xo
l8ZYKUj2UqiPLvaCXh0N+1uWaAPa+VGJxVwZmL/AXAjr8kp/CA14a0QUS0waY9SK
leApSi4JagBb5gIhoMgnLfnrFnUGj7enqF8Bn87Nd07PsrdA827nV2te2UBNdMh/
GqMuvPirtqv6/8kUqAntYLbceXF2upHLlYPE6C+MYwp7Yknr3tMKxDQ4f4LNQ/0Q
l6mRxlXDoqDSxegYbLCwGnd0kBoaOjgyL8Ua2cDOTqYW3NX3TMgcwQuuRi1zrpi8
b3EgzuNBWxet/KmtoF2OxLgKm5w5zZPBUOwxqRgmmLWuX0+0cjCeHgA9GxiouZmq
3EHvv/SoQNShyXChzIfPCjAUXnse8teYguiQ2vNUyQIDAQABo1MwUTAdBgNVHQ4E
FgQUgsVCVeu790WVPcCAiepu7JIjhfQwHwYDVR0jBBgwFoAUgsVCVeu790WVPcCA
iepu7JIjhfQwDwYDVR0TAQH/BAUwAwEB/zANBgkqhkiG9w0BAQsFAAOCAYEAIo7m
O+CKqLMtc9fVkMBLlHM/fgCCscRft1TNcwU2gSQm+8/LxwJnD/6P25WVUljTK/hX
izxUDvSFvYOdGqkv1N0A3vhP8P4KZuZzne7AARCoIVNvf5F40Bsc4+m43pJNKzf0
qESXz9Xa4n/XKRVGBpi7GQKv2oX0dU1j6/aFsuysGH4Kd3GkMIR7kZyYYKBmvgfA
SO01HVIx1vmiUWwW+YBi9G61d5D0WHM2h+3etP2oM0xxcNJRfnLjCJP+cmwUHlh/
SLOBcIQvKg8L7of1fp/B5af+sOeDbPcCQbF3kwOKweHhocRuPdznf/t5dnmFju6C
FVjTAgjg3ZijVesBjDtBH0iI+l85weCguOUIQN6vh05nByDtuzW9N4seA7lPrNIx
cuT7g71yKkyaAVnFhvVUPvw2bAu5QH4FT12WFla+dAECnPmyEeI8xrzCBTY+3ykw
wktvahbzarAB+1fFSAm3z2m4h0UNifY79SVnwruN6TGcRCk1PuIUvij/Eoee
-----END CERTIFICATE-----
"""
CLIP = """() => ({wide: document.documentElement.scrollWidth - document.documentElement.clientWidth, clip: [...document.querySelectorAll('svg.sn-svg')].map(s => { const b = s.getBoundingClientRect(); return [s.id, [...s.querySelectorAll('text')].filter(x => { const c = x.getBoundingClientRect(); return c.right > b.right + 1 || c.left < b.left - 1 || c.top < b.top - 1 || c.bottom > b.bottom + 1; }).map(x => x.textContent)]; }).filter(x => x[1].length)})"""


def main():
    import boto3
    from ops_report import report
    from sealed_report import seal
    s3 = boto3.client("s3", region_name="us-east-1")
    keep = {}

    def live(key):
        if key not in keep:
            b = s3.get_object(Bucket="justhodl-dashboard-live", Key=key)["Body"].read()
            keep[key] = gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
        return keep[key]

    with report(NAME) as r:
        class H(http.server.SimpleHTTPRequestHandler):
            def __init__(self, *a, **k):
                super().__init__(*a, directory=str(ROOT), **k)

            def do_GET(self):
                p = self.path.split("?")[0]
                if not p.startswith("/data/season"):
                    return super().do_GET()
                body = live(p[1:])
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *a):
                pass
        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 8765), H)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        spec = importlib.util.spec_from_file_location("a", next((ROOT / "aws/ops/STAGED").glob("ops_6846_*.py")))
        A = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(A)
        shots = {}
        with A.ensure_playwright(r.log)() as p:
            browser = A.launch(p, r.log)
            for label, vp in (("desktop", {"width": 1440, "height": 900}), ("phone", {"width": 390, "height": 844})):
                page, errs = browser.new_context(viewport=vp).new_page(), []
                page.on("pageerror", lambda e: errs.append(str(e)[:200]))
                page.goto("http://127.0.0.1:8765/season.html", wait_until="domcontentloaded")
                page.wait_for_function("() => document.documentElement.getAttribute('data-sn-ready')", timeout=30000)
                page.evaluate("() => { document.querySelector('header').style.position = 'static'; }")
                page.wait_for_timeout(1500)
                r.log("%s %s errors %s" % (label, json.dumps(page.evaluate(CLIP)), errs))
                for i in ("s-now", "s-year", "s-one", "s-test", "s-live", "s-method"):
                    shots["%s-%s" % (label, i)] = page.locator("#" + i).screenshot(type="jpeg", quality=55)
                page.fill("#sn-q", "NVDA")
                page.press("#sn-q", "Enter")
                page.wait_for_timeout(1500)
                page.locator('#sn-yr-v [data-k="change"]').click()
                shots[label + "-nvda"] = page.locator("#s-one").screenshot(type="jpeg", quality=55)
                page.locator('#sn-kind [data-k="etf"]').click()
                page.wait_for_timeout(800)
                shots[label + "-etf"] = page.locator("#s-now").screenshot(type="jpeg", quality=55)
                r.log("%s after presses %s errors %s" % (label, json.dumps(page.evaluate(CLIP)), errs))
            browser.close()
        pack = {"docs": {k: json.loads(keep[k]) for k in keep if k in ("data/season.json", "data/season/m/1.json", "data/season/record.json", "data/season/n/sp.json")}, "shots": {k: base64.b64encode(v).decode() for k, v in shots.items()}}
        (ROOT / "aws/ops/reports/latest" / (NAME + "_sealed.md")).write_text(seal(base64.b64encode(gzip.compress(json.dumps(pack).encode())).decode(), CERT))
        r.kv(shots=len(shots))


if __name__ == "__main__":
    main()
