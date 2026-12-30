"""ops 19543 - money market fund flows: the private bank filled from the SEC files already kept (so the engine's first run is short), the
engine's own handler run once, and the new section drawn over the live page at laptop and phone width before it is published. The page
of the site is not touched: the browser is handed this checkout's files. Pictures and figures are sealed for the session."""
from pathlib import Path
import base64
import io
import json
import sys
import time
import zipfile
from concurrent.futures import ProcessPoolExecutor

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared", "aws/lambdas/justhodl-money-fund-flows/source"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402
from sealed_report import seal  # noqa: E402

CERT = """-----BEGIN CERTIFICATE-----
MIIEHzCCAoegAwIBAgIUb/WG0E63FzQJpxEI6JIfErE90jQwDQYJKoZIhvcNAQEL
BQAwHzEdMBsGA1UEAwwUb3BzLXNlYWxlZC1tbWYtZmxvd3MwHhcNMjYxMjMwMTcw
NzUyWhcNMjcwMjA4MTcwNzUyWjAfMR0wGwYDVQQDDBRvcHMtc2VhbGVkLW1tZi1m
bG93czCCAaIwDQYJKoZIhvcNAQEBBQADggGPADCCAYoCggGBANK4YsXY3k/6eZ3L
Gvhd9ULcmleM6qBI+9R7jhiqRrxOxFLqKFY3OM8gOL5pCTK0XMHMVuq4RoRVM0uJ
bMNbIzIowXw8WJkjzqYlCyJUo3T71JR4ARm2Zx7OWHadO8OoFmc0sBo9EyiROFEH
enOVCr/xgcdcynW7FS2FXg9Pt0iMacPdO+ux1aOd/SHji8Nxz6R63V7lSSY+1rBx
hF5gc51So7czx13qRvbZZTtfp9tcjTSyvdGuU0qsMkdmsRlDANCt6nhutl4Z8cH/
/O1f2hl7c/GSk9/QR+OID2Dh16GcULQufswQGo5Fhe1wL1qVNbiVmtjYSwB7ZiyE
93YKcCJMid0E0Eo+F/owh8aQlld6j/h+mpkaP4/or7bOQ5EHQt3fOrjgTdyZlPns
fKeSbKmentlaFfAl0rZ9yP+v1V0577dUA1i2X+gFooJCvlrdQn4KEwWrWmms0HJZ
UllFhATUSHUsVYByQ5ooikuyT9oVfdTU7jfiQpuKTJ2IBUY29QIDAQABo1MwUTAd
BgNVHQ4EFgQUMMGWmIChuwegAHkrk6ZCqO9Aqw8wHwYDVR0jBBgwFoAUMMGWmICh
uwegAHkrk6ZCqO9Aqw8wDwYDVR0TAQH/BAUwAwEB/zANBgkqhkiG9w0BAQsFAAOC
AYEAwi5TKqSQETaNNsWtgp5RdTqPJQhFv95M5aIDZ/SZreHoyHKeedtrEQkqVF4i
ydTjQ8hofhqaaXKelqdHZrwQPZjxACjVL+OJp0FhpMLp9k+K1uGzbhPYsTs1uaLt
Yo0BtBfpsv/zt0umwM0ITE8UvlVdrhbJzEaPz0AEKKaKYxg5Dr7u+/LcprfVrnbH
NWsxad8QTwVGQaUnoMyFnHJnCUyPCTOpyjLWtmBg2OhG5msUsKiSKx8VPT7VYJFY
JKJXwl66ghTBjv+XlQoBRk9ObxyC82EXCTkETYeDqFM7O06JR1Ttor+KdIkw48vT
gK+a0YS5Yk2Uny2Qcbzycn/1/zlufZxAYMcMrb0to0v8L/M7q44wW6PmWgwi/zpo
XrpxMwUmC1PwdYlNJRgOqhEeiaPI6uca8Zyy36bTzAL2DTb1jkDZP9DhYOD+OLlA
URGLujBNtu+QmohVvuSqdyEeULF3e1kc9XVDYt2+ZCzVd9JCmLFohNnePao8aWE1
CYEZ
-----END CERTIFICATE-----
"""
B = "justhodl-dashboard-live"


def one(a):
    import boto3
    import mf_read as R
    return a[0], a[2], R.filings(zipfile.ZipFile(io.BytesIO(boto3.client("s3").get_object(Bucket=B, Key=a[1])["Body"].read())))


def main():
    import door_browser as D
    import lambda_function as L
    out = {"shots": {}}
    with report("ops_19543_mmf_preview") as r:
        s3 = L.client()
        files = L.get_json(s3, L.FILES)["sets"]["nmfp"]["files"]
        bank = L.get_json(s3, L.BANK + "filings.json.gz") or {"files": {}, "rows": {}}
        todo = [(n, f["key"], f.get("sha256")) for n, f in files.items() if "#" not in n and f.get("key") and bank["files"].get(n) != f.get("sha256")]
        t = time.time()
        if todo:
            with ProcessPoolExecutor(4) as ex:
                for n, sha, rows in ex.map(one, todo):
                    bank["rows"][n], bank["files"][n] = rows, sha
            size = L.put_json(s3, L.BANK + "filings.json.gz", bank, encoded=False)
            r.kv(read=len(todo), bank_bytes=size, seconds=round(time.time() - t))
        out["run"] = L.lambda_handler({}, None)
        out["doc"] = L.get_json(s3, L.DOC)
        r.log(json.dumps(out["run"])[:900])
        from playwright.sync_api import sync_playwright
        local = {"/inflows-outflows.html": "text/html", "/jh-money-funds.js": "application/javascript"}
        app = D.as_the_app()

        def go(route):
            path = "/" + route.request.url.split("justhodl.ai/", 1)[-1].split("?")[0].split("#")[0]
            if "justhodl.ai/" in route.request.url and path in local:
                route.fulfill(status=200, content_type=local[path], body=(ROOT / path.strip("/")).read_text(encoding="utf-8"))
            else:
                app(route)
        with sync_playwright() as pw:
            try:
                br = pw.chromium.launch(channel="chrome", headless=True)
            except Exception:  # noqa: BLE001
                br = pw.chromium.launch(headless=True)
            for name, w, h in (("laptop", 1366, 900), ("phone", 390, 844)):
                ctx = br.new_context(viewport={"width": w, "height": h}, device_scale_factor=1 if w > 500 else 2)
                ctx.add_cookies([D.cookie()])
                ctx.route("**/*", go)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e: errs.append(str(e)[:200]))
                page.goto("https://justhodl.ai/inflows-outflows.html", wait_until="domcontentloaded", timeout=60000)
                for _ in range(40):
                    page.wait_for_timeout(500)
                    try:
                        if page.evaluate("() => (document.getElementById('jh-mmf')||{getAttribute(){}}).getAttribute('data-mf-ready')"):
                            break
                    except Exception:  # noqa: BLE001 - the page loads itself once more after the sign-in check
                        pass
                page.wait_for_timeout(6000)
                out[name] = page.evaluate("""() => { const m = document.querySelector('main'), b = document.getElementById('jh-mmf'), q = b && b.getBoundingClientRect(); return {first: m.firstElementChild.id, kids: [...m.children].map(x => (x.id || x.tagName) + ' ' + Math.round(x.getBoundingClientRect().height)), h: q && q.height, top: q && q.top + scrollY, wide: document.documentElement.scrollWidth - innerWidth, text: b && b.innerText.slice(0, 5000)}; }""")
                out[name]["errors"] = errs
                out["shots"][name] = base64.b64encode(page.screenshot(type="jpeg", quality=70)).decode()
                el = page.query_selector("#jh-mmf")
                if el:
                    out["shots"][name + "-panel"] = base64.b64encode(el.screenshot(type="jpeg", quality=70)).decode()
                    for k, sel in (("year", ["[data-set=by] [data-k=y]", "[data-set=range] [data-k=all]"]), ("week", ["[data-set=by] [data-k=w]", "[data-set=range] [data-k='1']"]), ("yoy", ["[data-set=view] [data-k=yoy]", "[data-set=range] [data-k='1996']"]), ("assets", ["[data-set=view] [data-k=assets]"])):
                        for x in sel:
                            page.click("#jh-mmf " + x)
                        page.wait_for_timeout(200)
                        out["shots"][name + "-" + k] = base64.b64encode(page.query_selector("#jh-mmf-chart").screenshot(type="jpeg", quality=70)).decode()
                    page.evaluate("() => document.querySelectorAll('#jh-mmf details').forEach(d => { d.open = true; })")
                    page.click("#jh-mmf [data-set=view] [data-k=flow]")
                    page.wait_for_timeout(200)
                    out["shots"][name + "-open"] = base64.b64encode(el.screenshot(type="jpeg", quality=60)).decode()
                ctx.close()
            br.close()
        r.kv(shots=len(out["shots"]))
        r.lines.append("<!-- SEALED")
        r.lines.append(seal(json.dumps(out), CERT))
        r.lines.append("SEALED-END -->")
        r.ok("drawn")


if __name__ == "__main__":
    main()
