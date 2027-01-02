#!/usr/bin/env python3
"""ops 19621 - pictures of where-to-hide.html drawn on the runner from the repository's own files and the live documents (or a dry run of
the engine when it has not run yet), to check its looks (Khalid Dec 30 17:17 UTC).  Changes nothing.  The pictures and documents name
stocks from the licensed bank, so they are sealed for the session that builds the page; only counts and public asset classes are printed."""
from pathlib import Path
import base64
import gzip
import http.server
import importlib.util
import json
import sys
import threading

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "ops" / "checks"), str(ROOT / "aws" / "shared"), str(ROOT / "aws" / "lambdas" / "justhodl-where-to-hide" / "source")]
NAME = "ops_19621_where_to_hide_preview"
CERT = """-----BEGIN CERTIFICATE-----
MIIEGTCCAoGgAwIBAgIUSm2AYVFBqoThHwb1Bf4g2yptkJswDQYJKoZIhvcNAQEL
BQAwHDEaMBgGA1UEAwwRb3BzLXNlYWxlZC1yZXBvcnQwHhcNMjYxMjMwMTc0MzI3
WhcNMjcwMjI4MTc0MzI3WjAcMRowGAYDVQQDDBFvcHMtc2VhbGVkLXJlcG9ydDCC
AaIwDQYJKoZIhvcNAQEBBQADggGPADCCAYoCggGBAL1p0yv52xzTE+s7Gd8VMS+4
REsPt2MPKlbeBMsE73xy3rcgu2CrOKLXKKe5bXvddZNP49AyQhXwlfJLDGujxu/u
fQsk4k+dE4n/5TJ5NDXzJ38Jq4knv3dDBIh6l0Z4aSZjZIs16Q/YM98iFhHRd8gx
mr5XJRqU8VkS+rmUnin1fkf3VU7tHXiPxt4isTu6+cLFkgXWQlhMTj/pGLowJHyB
MmJrmul+IMRr+U3VDnXMR74mqhnEfYvPJ6UDgr0mySP5YPTcTTkUeDGLRRL8kBM8
dtQacWH4Iy8dVCr9eHtB7N+V9g7JnFnTHGqFYLjbJQ6q7HvyEbYlugDDJBZXcMYb
SoexYglPDISCcQd0WidJ5nmx/ATdiOVPSAz9KLRBX3of88FBYDl0Pu6pqxr+t19j
53Hg8WbsPN+KQ0yCBB34kEDtF2QWQn3rC/2u9+ZTK40jhfEPBNrE0ROhaQrDMJvv
jLUpwtdWmfpGVUUglwQYvfEGeObMnU+9MeugKLc1XwIDAQABo1MwUTAdBgNVHQ4E
FgQUzerDFkbO+nowkr+Ltm2dkVhXf1cwHwYDVR0jBBgwFoAUzerDFkbO+nowkr+L
tm2dkVhXf1cwDwYDVR0TAQH/BAUwAwEB/zANBgkqhkiG9w0BAQsFAAOCAYEAAXeV
hlA+6cPdHww75+BYT/oQ2d6BhWF31qWyxeNlcIc/lJPJuuEv1BiLu+cctbuP6oHM
jl6mv4z5TDP71MB7xHqb61tO7tGDKgI7amxBYTiu1ZBEWoXgtApGREFhWkliGf0o
jzLwcDNftL1qylMVJASJ+YQvNyGkfxBXav2oVEhVdG59R44+vt4OFqa0/dCpotta
uafpxagvn1kG0qVdd8GWJpV2e/RgUPXC2uQW3/9ksbOHrXEvrB7rrUZ1dBYGmZyh
yu4g9LKg2UYY0YIQInKKMvpDe+r0cCgURK1Lo1lZnTpfh19t175xvEVcY5TFkd5l
S5UfHEAEWOBnwKpwX92YWKDZVbVNg4AYJTChUcNj7h9Gwp0poRfIIdn6HEdc6NI+
LMVeAWI4/e8cfI4TpV3G3v/yP24pV59fqt/kx5b4CoMw+5KhCY9MHs2UvXlySn0W
Y2jUJP6eORLsGY+oUo9MZh65bE3O2nU+hJP0Y+DHrtqwE462OyPTKN5hA5Ii
-----END CERTIFICATE-----
"""
CLIP = """() => ({wide: document.documentElement.scrollWidth - document.documentElement.clientWidth, clip: [...document.querySelectorAll('svg.wh-svg')].map(s => { const b = s.getBoundingClientRect(); return [s.id, [...s.querySelectorAll('text')].filter(x => { const c = x.getBoundingClientRect(); return c.right > b.right + 1 || c.left < b.left - 1 || c.top < b.top - 1 || c.bottom > b.bottom + 1; }).map(x => x.textContent)]; }).filter(x => x[1].length)})"""


def main():
    import lambda_function as E
    from ops_report import report
    from sealed_report import seal
    with report(NAME) as r:
        docs = {k: E.get(k) for k in (E.DOC, E.ALL, "data/where-to-hide/record.json")}
        live = bool(docs[E.DOC])
        if not live:
            keep = E.put
            E.put = lambda k, d, public=True: (docs.__setitem__(k, d) if public else None, keep(k, d, public) if not public else len(json.dumps(d)))[1]
            r.log("dry run: %s" % json.dumps(E.lambda_handler()))
            docs.pop(E.HISTORY, None)
        d = docs[E.DOC]
        r.log("documents live: %s, as of %s" % (live, d["as_of"]))
        r.log("crises: %s" % [(c["name"], c["d"], c["low"], c["fall"], c["open"]) for c in d["crises"]])
        for x in d["assets"]:
            if x.get("gone"):
                r.log("NO SOURCE %s: %s" % (x["n"], x["missing"]))
                continue
            r.log("%s | score %s pain %s worst %s calm %s | lived %s rose %s | a year since 1998 %s, ten years %s, last year %s | swing %s was %s | good %s bad %s | from %s %s missing %s last %s | %s" % (x["n"], x.get("score"), x.get("pain"), x.get("worst"), x.get("calm"), x.get("lived"), x.get("rose"), x["ann"], x["ann10"], x["y1"], x["swing"], x["was"], x["good"], x["bad"], x["from"], x["parts"], x["missing"], x["last"], [c and c[:2] for c in x["cr"]]))
        r.log("kinds %s" % [(k["k"], k["count"], k["med"]) for k in d["kinds"]])
        r.log("sectors %s" % [(k["n"], k["count"], k["top"], k["med"]) for k in d["sectors"]])
        r.log("counts %s, calm now %s" % (d["counts"], d["calm_now"]))
        bodies = {"/" + k: json.dumps(v).encode() for k, v in docs.items() if v}

        class H(http.server.SimpleHTTPRequestHandler):
            def __init__(self, *a, **k):
                super().__init__(*a, directory=str(ROOT), **k)

            def do_GET(self):
                p = self.path.split("?")[0]
                if p not in bodies:
                    return super().do_GET()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(bodies[p])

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
                page.goto("http://127.0.0.1:8765/where-to-hide.html", wait_until="domcontentloaded")
                page.wait_for_function("() => document.documentElement.getAttribute('data-wh-ready')", timeout=30000)
                page.evaluate("() => { document.querySelector('header').style.position = 'static'; }")
                page.fill("#wh-q", "KO")
                page.wait_for_timeout(1500)
                r.log("%s %s errors %s" % (label, json.dumps(page.evaluate(CLIP)), errs))
                for i in page.evaluate("() => [...document.querySelectorAll('section')].filter(s => !s.hidden).map(s => s.id)"):
                    shots["%s-%s" % (label, i)] = page.locator("#" + i).screenshot(type="jpeg", quality=55)
                page.locator('#wh-c-mode [data-k="year"]').click()
                page.locator('#wh-v-mode [data-k="yoy"]').click()
                shots[label + "-year"] = page.locator("#wh-cost").screenshot(type="jpeg", quality=55)
                shots[label + "-yoy"] = page.locator("#wh-calm").screenshot(type="jpeg", quality=55)
            browser.close()
        pack = {"docs": docs, "shots": {k: base64.b64encode(v).decode() for k, v in shots.items()}}
        (ROOT / "aws/ops/reports/latest/ops_19621_sealed.md").write_text(seal(base64.b64encode(gzip.compress(json.dumps(pack).encode())).decode(), CERT))
        r.kv(shots=len(shots))


if __name__ == "__main__":
    main()
