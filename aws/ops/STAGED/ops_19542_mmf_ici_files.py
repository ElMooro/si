"""ops 19542 - read-only: the industry's own small weekly asset workbooks (one per year) and its fact book tables, sealed for the session."""
from pathlib import Path
import base64
import gzip
import io
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks"):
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
GET = "async (u) => { const r = await fetch(u); const b = new Uint8Array(await r.arrayBuffer()); let s=''; for (let i=0;i<b.length;i+=8192) s += String.fromCharCode.apply(null, b.subarray(i,i+8192)); return [r.status, btoa(s)]; }"

with report("ops_19542_mmf_ici_files") as r:
    import openpyxl
    import xlrd
    from playwright.sync_api import sync_playwright
    out = {}
    with sync_playwright() as pw:
        try:
            br = pw.chromium.launch(channel="chrome", headless=True)
        except Exception:  # noqa: BLE001
            br = pw.chromium.launch(headless=True)
        page = br.new_context(viewport={"width": 1366, "height": 900}, locale="en-US").new_page()
        page.goto("https://www.ici.org/research/stats/mmf", wait_until="domcontentloaded", timeout=60000)
        page.wait_for_timeout(2500)
        out["links"] = page.evaluate("() => [...document.querySelectorAll('a')].map(a => [a.innerText.trim().slice(0,60), a.href]).filter(x => /xls|mmf|mm_/i.test(x[1])).slice(0, 60)")
        for y in range(2026, 2006, -1):
            for ext in ("xls", "xlsx"):
                u = "https://www.ici.org/mm_summary_data_%d.%s" % (y, ext)
                try:
                    st, b = page.evaluate(GET, u)
                    raw = base64.b64decode(b)
                    k = "%d.%s" % (y, ext)
                    out[k] = {"status": st, "bytes": len(raw), "head": raw[:8].hex()}
                    if st == 200 and raw[:4] in (b"\xd0\xcf\x11\xe0", b"PK\x03\x04"):
                        if raw[:2] == b"PK":
                            wb = openpyxl.load_workbook(io.BytesIO(raw), data_only=True, read_only=True)
                            out[k]["sheets"] = {w.title: [[str(c) if c is not None else "" for c in row] for row in w.iter_rows(values_only=True)][:90] for w in wb.worksheets}
                        else:
                            wb = xlrd.open_workbook(file_contents=raw)
                            out[k]["sheets"] = {w.name: [[str(c) for c in w.row_values(i)] for i in range(min(w.nrows, 90))] for w in wb.sheets()}
                        break
                except Exception as e:  # noqa: BLE001
                    out["%d.%s" % (y, ext)] = {"error": str(e)[:150]}
            page.wait_for_timeout(700)
        br.close()
    r.kv(files=json.dumps({k: (v.get("status"), v.get("bytes"), v.get("error")) for k, v in out.items() if isinstance(v, dict)}))
    r.lines.append("<!-- SEALED")
    r.lines.append(seal(json.dumps({"gz": base64.b64encode(gzip.compress(json.dumps(out).encode(), 9)).decode()}), CERT))
    r.lines.append("SEALED-END -->")
    r.ok("read")
