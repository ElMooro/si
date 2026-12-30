"""ops 19541 - read-only: everything the money fund flow engine will read, brought to the session that writes it (sealed): each fund
filing of the SEC bank added up by month, week and day, the Fed's series, the S&P 500, the industry's weekly assets of the past year and
its monthly new money. Writes nothing in the warehouse."""
from pathlib import Path
import base64
import gzip
import io
import json
import re
import sys
import time
import urllib.parse
import urllib.request
import zipfile
from concurrent.futures import ProcessPoolExecutor
from datetime import date, timedelta

import boto3

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/lambdas/justhodl-money-fund-flows/source"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402
from sealed_report import seal  # noqa: E402
import mf_read as R  # noqa: E402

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
FRED = ["WRMFNS", "WIMFNS", "RMFNS", "IMFNS", "MMMFFAQ027S", "BOGZ1FU634090005Q", "BOGZ1FU634090005A", "DTB3"]


def raw(key):
    return boto3.client("s3").get_object(Bucket=B, Key=key)["Body"].read()


def one(name):
    return name, R.filings(zipfile.ZipFile(io.BytesIO(raw("sec-datasets/raw/nmfp/" + name))))


with report("ops_19541_mmf_flows_inputs") as r:
    out = {}
    man = json.loads(raw("data/warm/sec-datasets/manifest.json"))
    names = sorted(k for k in man["sets"]["nmfp"]["files"] if "#" not in k)
    t = time.time()
    rows = []
    with ProcessPoolExecutor(4) as ex:
        for name, got in ex.map(one, names):
            rows += got
    r.kv(files=len(names), filings=len(rows), seconds=round(time.time() - t))
    out["rows"] = [x for v in R.newest(rows).values() for x in v]
    key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/fred/api-key", WithDecryption=True)["Parameter"]["Value"].strip()
    out["fred"] = {}
    for sid in FRED:
        q = urllib.parse.urlencode({"series_id": sid, "api_key": key, "file_type": "json"})
        try:
            with urllib.request.urlopen("https://api.stlouisfed.org/fred/series/observations?" + q, timeout=40) as resp:
                out["fred"][sid] = [[x["date"], float(x["value"])] for x in json.loads(resp.read())["observations"] if x["value"] != "."]
        except Exception as e:  # noqa: BLE001
            r.log("%s %s" % (sid, type(e).__name__))
        time.sleep(0.5)
    b = raw("data/quant-tools/spx.json")
    out["spx"] = json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    from playwright.sync_api import sync_playwright
    with sync_playwright() as pw:
        try:
            br = pw.chromium.launch(channel="chrome", headless=True)
        except Exception:  # noqa: BLE001
            br = pw.chromium.launch(headless=True)
        ctx = br.new_context(viewport={"width": 1366, "height": 900}, locale="en-US")
        page = ctx.new_page()
        out["ici"] = {}

        def look(name, url):
            try:
                resp = page.goto(url, wait_until="domcontentloaded", timeout=60000)
                page.wait_for_timeout(1800)
                out["ici"][name] = {"status": resp.status if resp else None, "url": page.url, "text": page.evaluate("() => (document.querySelector('main')||document.body).innerText").strip()[:5000]}
            except Exception as e:  # noqa: BLE001
                out["ici"][name] = {"error": str(e)[:100]}
        look("mmf", "https://www.ici.org/research/stats/mmf")
        links = page.evaluate("() => [...document.querySelectorAll('a')].map(a => a.href).filter(h => /mm_|\\.xls/i.test(h)).slice(0, 40)")
        out["ici_links"] = links
        d = date(2026, 12, 3)
        for k in range(3):                                   # does the archive of weekly releases open under its dated name?
            look("mm_" + (d - timedelta(days=21 * k)).strftime("%m_%d_%y"), "https://www.ici.org/research/stats/mmf/mm_" + (d - timedelta(days=21 * k)).strftime("%m_%d_%y"))
        look("mm_12_24_25", "https://www.ici.org/research/stats/mmf/mm_12_24_25")
        for m in ("08_26", "06_26", "12_25"):
            look("trends_" + m, "https://www.ici.org/research/stats/trends_" + m)
        br.close()
    r.kv(pages=json.dumps({k: v.get("status") for k, v in out["ici"].items()}))
    packed = base64.b64encode(gzip.compress(json.dumps(out, separators=(",", ":")).encode(), 9)).decode()
    r.kv(packed=len(packed))
    r.lines.append("<!-- SEALED")
    r.lines.append(seal(json.dumps({"gz": packed}), CERT))
    r.lines.append("SEALED-END -->")
    r.ok("read")
