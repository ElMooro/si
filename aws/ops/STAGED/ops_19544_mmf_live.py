"""ops 19544 - money market fund flows live: the deployed engine run once, its newest week held against the industry's own release asked
again here, and both pages (money funds, ETF flows) opened as he opens them, at laptop and phone widths, with the menu file and GO words.
Read-only apart from the engine's own daily documents. Pictures are sealed for the session."""
from pathlib import Path
import base64
import json
import re
import sys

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
B, FN = "justhodl-dashboard-live", "justhodl-money-fund-flows"
RUN = False
LOCAL = {"/institutional-money.html": "text/html", "/jh-institutional-money.js": "application/javascript", "/jh-money-funds.js": "application/javascript"}      # shown from this checkout before the site has them; {} = the live site alone
READY = "() => (document.getElementById('jh-mmf')||{getAttribute(){}}).getAttribute('data-mf-ready')"
LOOK = """() => { const m = document.querySelector('main'), b = document.getElementById('jh-mmf'); return {first: m.firstElementChild.id, old: !!document.getElementById('macro-modal') && !!document.getElementById('macro-body'), we: !!document.getElementById('jh-we'), wide: document.documentElement.scrollWidth - innerWidth, link: !!b.querySelector('a[href="/institutional-money.html?tab=flows"]'), text: b.innerText.slice(0, 4000), bars: b.querySelectorAll('#jh-mmf-chart rect').length, rows: b.querySelectorAll('.mf-scroll')[0].querySelectorAll('tbody tr').length}; }"""


def main():
    import boto3
    from botocore.config import Config
    import door_browser as D
    import lambda_function as L
    out, bad = {"shots": {}}, []
    with report("ops_19544_mmf_live") as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:600])
            if not ok:
                bad.append(t)
        s3 = L.client()
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=640, retries={"max_attempts": 0}))
        try:
            if not RUN:
                raise RuntimeError('left alone this time: the queue still holds its newest version')
            x = lam.invoke(FunctionName=FN, Payload=b"{}", LogType="Tail")
            body, log = json.loads(x["Payload"].read()), base64.b64decode(x.get("LogResult") or b"").decode("utf-8", "replace")
            check(not x.get("FunctionError") and body.get("ok"), "engine: " + json.dumps(body)[:500])
            r.log((re.findall(r"REPORT.*", log) or [""])[-1][:250])
            c = lam.get_function_configuration(FunctionName=FN)
            r.kv(memory=c["MemorySize"], timeout=c["Timeout"], arch=c["Architectures"][0])
            q = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name=FN + "-daily")
            check(q["State"] == "ENABLED" and q["ScheduleExpression"] == "cron(25 23 * * ? *)", "schedule " + q["ScheduleExpression"])
        except Exception as e:  # noqa: BLE001
            r.log("engine: " + type(e).__name__ + str(e)[:150])
        doc = L.get_json(s3, L.DOC)
        out["doc"] = doc
        r.kv(version=doc["version"], notes=json.dumps(doc["notes"])[:300], years_with_interest=sum(1 for y in doc["yearly"] if y[4] is not None))
        rows = {x["id"]: x for x in doc["board"]["rows"]}
        from playwright.sync_api import sync_playwright
        with sync_playwright() as pw:
            try:
                br = pw.chromium.launch(channel="chrome", headless=True)
            except Exception:  # noqa: BLE001
                br = pw.chromium.launch(headless=True)
            pg = br.new_context(viewport={"width": 1366, "height": 900}, locale="en-US").new_page()
            pg.goto("https://www.ici.org/research/stats/mmf", wait_until="domcontentloaded", timeout=60000)
            pg.wait_for_timeout(2000)
            t = pg.evaluate("() => (document.querySelector('main')||document.body).innerText")
            out["ici"] = t[:3000]
            tot = [float(v.replace(",", "")) for v in re.search(r"\nTotal\s+([\d,.\s-]+)", t).group(1).split()[:4]]
            d = re.search(r"(\d{1,2})/(\d{1,2})/(\d{4})", t).groups()
            week = "%s-%02d-%02d" % (d[2], int(d[0]), int(d[1]))
            check(week == doc["board"]["week"] and abs(tot[0] - rows["all"]["level"]) < .02 and abs(tot[2] - rows["all"]["w1"]) < .02, "the industry's own release: week %s, %s, change %s; the page: %s, %s, %s" % (week, tot[0], tot[2], doc["board"]["week"], rows["all"]["level"], rows["all"]["w1"]))
            for name, w, h in (("laptop", 1366, 900), ("phone", 390, 844), ("small", 360, 780)):
                ctx = br.new_context(viewport={"width": w, "height": h}, device_scale_factor=1 if w > 500 else 2)
                ctx.add_cookies([D.cookie()])
                app = D.as_the_app()

                def go(route, app=app):
                    u = route.request.url
                    path = "/" + u.split("justhodl.ai/", 1)[-1].split("?")[0].split("#")[0]
                    if "justhodl.ai/" in u and path in LOCAL:
                        route.fulfill(status=200, content_type=LOCAL[path], body=(ROOT / path.strip("/")).read_text(encoding="utf-8"))
                    else:
                        app(route)
                ctx.route("**/*", go)
                page, errs = ctx.new_page(), []
                page.on("pageerror", lambda e: errs.append(str(e)[:200]))
                page.goto("https://justhodl.ai/inflows-outflows.html", wait_until="domcontentloaded", timeout=60000)
                for _ in range(40):
                    page.wait_for_timeout(500)
                    try:
                        if page.evaluate(READY):
                            break
                    except Exception:  # noqa: BLE001 - the page loads itself once more after the sign-in check
                        pass
                page.wait_for_timeout(5000)
                try:
                    v = page.evaluate(LOOK)
                except Exception as e:  # noqa: BLE001
                    v = {"error": str(e)[:200]}
                v["errors"] = errs
                out[name] = v
                check(v.get("first") == "jh-mmf" and v.get("old") and v.get("we") and v.get("wide", 9) <= 0 and v.get("link") and v.get("rows") == 7 and v.get("bars", 0) > 60 and not errs, name + ": " + json.dumps({k: z for k, z in v.items() if k != "text"}))
                out["shots"][name] = base64.b64encode(page.screenshot(type="jpeg", quality=70)).decode()
                if v.get("first") == "jh-mmf":
                    page.click("#jh-mmf [data-set=by] [data-k=y]")
                    page.click("#jh-mmf [data-set=range] [data-k='1996']")
                    page.wait_for_timeout(200)
                    out["shots"][name + "-year"] = base64.b64encode(page.query_selector("#jh-mmf").screenshot(type="jpeg", quality=65)).decode()
                    page.click("#jh-mmf .mf-etf")
                    for _ in range(30):
                        page.wait_for_timeout(500)
                        try:
                            z = page.evaluate("() => location.pathname + location.search + '|' + document.body.innerText.slice(0, 6000)")
                        except Exception:  # noqa: BLE001
                            continue
                        if re.search(r"as of|As of", z) and "ETF" in z and "tab=flows" in z:
                            break
                    page.wait_for_timeout(2500)
                    out[name + "_etf"] = page.evaluate("() => location.pathname + location.search + '|' + document.body.innerText.slice(0, 5000)")
                    check("tab=flows" in out[name + "_etf"], name + ": the link opens " + out[name + "_etf"].split("|")[0])
                    out["shots"][name + "-etf"] = base64.b64encode(page.screenshot(type="jpeg", quality=65)).decode()
                if name == "laptop":
                    page.goto("https://justhodl.ai/bb-go.html", wait_until="domcontentloaded", timeout=60000)
                    page.wait_for_timeout(5000)
                    box = page.query_selector("input")
                    for words, want in (("etf inflows", "ETFF"), ("money market fund", "MMFL")):
                        box.fill(words)
                        page.wait_for_timeout(900)
                        seen = page.evaluate("() => document.body.innerText")
                        check(want in seen, "GO finds %s by '%s'" % (want, words))
                    out["shots"]["go"] = base64.b64encode(page.screenshot(type="jpeg", quality=60)).decode()
                ctx.close()
            br.close()
        r.lines.append("<!-- SEALED")
        r.lines.append(seal(json.dumps(out), CERT))
        r.lines.append("SEALED-END -->")
        r.kv(bad=len(bad))


if __name__ == "__main__":
    main()
