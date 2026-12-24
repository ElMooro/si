"""ops 16606 (Sharadar page, Khalid Dec 24 01:57 UTC): live proof of sharadar.html on desktop and phone.

1. As a stranger: the counts draw, every figure stays shut, the owner route answers 401 at both addresses.
2. As the owner's service on the route itself: board, a ticker and rows answer through the Worker (status and counts only).
3. The signed-in view: the page's questions are answered here from the engine, and every part draws. Pictures are taken only of the
   stranger's view: the figures are licensed to him alone and this repository is public."""
from pathlib import Path
import base64
import gzip
import importlib.util
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
exec(compile(open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0], _s.origin, "exec"), p8040.__dict__)
safe_eval = p8040.safe_eval
NAME, BASE = "ops_16606_sharadar_page_browser_proof", "https://justhodl.ai"
WAYS = ("https://api.justhodl.ai/owner-api/sharadar/", "https://justhodl-data-proxy.raafouis.workers.dev/owner-api/sharadar/")
STUB = "window.JustHodlPrivateArtifacts={ready:async()=>({getUser:()=>({id:'proof'}),getAccessToken:async()=>'proof',openSignIn(){}})}"


def main():
    import boto3
    from botocore.config import Config
    import private_artifact as PA
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=150, retries={"max_attempts": 0}))

    tok = PA.service_headers()                                   # never printed

    def engine(url):
        u = urllib.parse.urlparse(url)
        x = json.loads(lam.invoke(FunctionName="justhodl-sharadar-desk", Payload=json.dumps({"rawPath": "/" + u.path.rsplit("/", 1)[1], "queryStringParameters": dict(urllib.parse.parse_qsl(u.query)), "headers": {"x-jh-service-token": tok["X-JH-Service-Token"]}}).encode())["Payload"].read())
        body = gzip.decompress(base64.b64decode(x["body"])).decode() if x.get("isBase64Encoded") else x.get("body") or "{}"
        return x.get("statusCode", 500), body

    with report(NAME) as r:
        fails, shots = [], {}

        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1200])
            if not ok:
                fails.append(str(text)[:250])

        def ask(url, head=None):
            try:
                with urllib.request.urlopen(urllib.request.Request(url, headers=dict({"User-Agent": "Mozilla/5.0 justhodl-ops", "Origin": BASE}, **(head or {}))), timeout=120) as h:
                    return h.status, h.read(), h.headers.get("Cache-Control")
            except urllib.error.HTTPError as e:
                return e.code, e.read(), e.headers.get("Cache-Control")

        import _lambda_deploy_helpers as H
        lam.update_function_code(FunctionName="justhodl-sharadar-desk", ZipFile=H.build_zip(ROOT / "aws/lambdas/justhodl-sharadar-desk/source"))
        lam.get_waiter("function_updated").wait(FunctionName="justhodl-sharadar-desk", WaiterConfig={"Delay": 2, "MaxAttempts": 30})
        r.ok("the desk engine runs this commit's code")
        for w in WAYS:
            for q in ("board", "ticker?t=AAPL&part=prices", "rows?table=SEP"):
                c, b, _ = ask(w + q)
                c2, b2, _ = ask(w + q, {"Authorization": "Bearer not-a-real-token"})
                check(c in (401, 403) and c2 in (401, 403) and len(b) < 400 and len(b2) < 400, "a stranger gets nothing from %s (%s, %s)" % (w.split("/")[2] + " " + q.split("?")[0], c, c2))
        for q in ("board", "ticker?t=AAPL&part=prices", "find?q=apple"):
            c, b, cc = ask(WAYS[1] + q, tok)
            d = json.loads(b or b"{}")
            check(c == 200 and len(d.get("rows") or []) > 0 and "no-store" in str(cc), "the route answers its own service: %s %s, %d rows, %s %s" % (q.split("?")[0], c, len(d.get("rows") or []), cc, d.get("error") or ""))
        for q in ("watchlist", "trades"):  # the older owner route, asked the same way (status only)
            c, b, cc = ask(WAYS[1].split("/owner-api/")[0] + "/owner-api/" + q, tok)
            r.log("older owner route %s: %s, %d bytes" % (q, c, len(b or b"")))
        c, b, _ = ask(BASE + "/data/sharadar-coverage.json")
        doc = json.loads(b)
        check(c == 200 and len(doc["tables"]) == 14, "coverage document: 14 tables, up to %s" % doc.get("last_day"))
        sp = p8040.ensure_playwright(r.log)
        with sp() as pw:
            br = p8040.launch(pw, r.log)
            for name, vw, vh, phone in (("desktop", 1440, 900, False), ("phone-390", 390, 844, True)):
                for signed in (False, True):
                    kw = dict(viewport={"width": vw, "height": vh})
                    if phone:
                        kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
                    ctx = br.new_context(**kw)
                    page, errs, asked = ctx.new_page(), [], []
                    page.on("pageerror", lambda e: errs.append(str(e)[:160]))
                    if signed:
                        page.add_init_script(STUB)

                        def answer(route):
                            if route.request.method == "OPTIONS":
                                return route.fulfill(status=204, headers={"Access-Control-Allow-Origin": "*", "Access-Control-Allow-Headers": "*"})
                            code, body = engine(route.request.url)
                            asked.append((urllib.parse.urlparse(route.request.url).path.rsplit("/", 1)[1], code))
                            route.fulfill(status=code, headers={"Access-Control-Allow-Origin": "*"}, content_type="application/json", body=body)
                        page.route("https://api.justhodl.ai/owner-api/**", answer)
                    page.goto("%s/sharadar.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)

                    def until(js, secs=60):
                        for _ in range(secs * 2):
                            v = safe_eval(page, js)
                            if v:
                                return v
                            page.wait_for_timeout(500)
                        return None
                    who = "%s %s" % (name, "signed in" if signed else "stranger")
                    until("() => document.body.getAttribute('data-sd-open')", 90)
                    v = json.loads(safe_eval(page, "() => JSON.stringify({open: document.body.getAttribute('data-sd-open'), tables: document.querySelectorAll('#sd-tables tr[data-code]').length, grid: document.querySelectorAll('#sd-grid tr[data-code]').length, lines: document.querySelectorAll('#sd-names path.now').length, tiles: document.querySelectorAll('.sd-tile').length, locks: document.querySelectorAll('.sd-lock button').length, board: document.querySelectorAll('#sd-board tr[data-t]').length, first: (document.querySelector('#sd-board tr[data-t]') || {dataset: {}}).dataset.t || null, over: document.documentElement.scrollWidth - window.innerWidth})") or "{}")
                    r.log("%s %s" % (who, json.dumps(v)))
                    check(v.get("tables") == 14 and v.get("grid", 0) >= 10 and v.get("lines") == 2 and v.get("tiles") == 4 and v.get("over", 99) <= 2, "%s: tables, chart, year grid and tiles draw" % who)
                    if not signed:
                        check(v.get("open") == "0" and v.get("locks") == 3 and v.get("board") == 0, "%s: every figure stays shut behind the sign-in" % who)
                        shots[name + "-top"] = page.screenshot(type="jpeg", quality=60)
                        safe_eval(page, "() => { document.querySelector('.sd-lock button').click(); return 1; }")
                        ok = until("() => { const m = document.querySelector('.jh-auth-modal.open'); return !!m && /google/i.test(m.textContent); }", 15)
                        check(ok, "%s: Sign in opens the site's own sign-in" % who)
                        safe_eval(page, "() => { const m = document.querySelector('.jh-auth-modal'); if (m) m.classList.remove('open'); return 1; }")
                        for sec in ("s-board", "s-tables", "s-cover"):
                            safe_eval(page, "() => { document.getElementById('%s').scrollIntoView({block:'start'}); return 1; }" % sec)
                            page.wait_for_timeout(500)
                            shots["%s-%s" % (name, sec)] = page.screenshot(type="jpeg", quality=60)
                    else:
                        check(v.get("open") == "1" and v.get("board", 0) >= 100 and v.get("first") == "SPY", "%s: the board opens, S&P 500 first, %s rows" % (who, v.get("board")))
                        safe_eval(page, "() => { document.querySelector('#sd-board tr[data-t=AAPL]').click(); return 1; }")
                        for part, js in (("prices", "document.querySelectorAll('#sd-one path.now').length >= 2"), ("value", "document.querySelectorAll('#sd-one path.now').length >= 1"), ("fin", "document.querySelectorAll('#sd-one rect.b').length >= 60 && document.querySelectorAll('#sd-ftab tr').length >= 20"),
                                         ("insiders", "document.querySelectorAll('#sd-one rect.b').length >= 30 && document.querySelectorAll('#sd-itab tr').length >= 20"), ("funds", "document.querySelectorAll('#sd-one path.now').length >= 1 && document.querySelectorAll('#sd-qtab tr').length >= 12"),
                                         ("holders", "document.querySelectorAll('#sd-htab tr').length >= 40"), ("news", "document.querySelectorAll('#sd-ntab tr').length >= 40")):
                            safe_eval(page, "() => { document.querySelector('[data-part=%s]').click(); return 1; }" % part)
                            got = until("() => { const s = document.body.getAttribute('data-sd-part'); return s === 'AAPL:%s' ? 'ok' : s === 'error' ? 'error' : null; }" % part)
                            check(got == "ok" and safe_eval(page, "() => %s" % js), "%s: %s draws" % (who, part))
                        yr = safe_eval(page, "() => { document.querySelector('[data-part=fin]').click(); document.querySelector('[data-fy=\"1\"]').click(); return document.querySelectorAll('#sd-one rect.b').length; }")
                        check(yr and yr >= 50, "%s: change on a year draws %s bars" % (who, yr))
                        safe_eval(page, "() => { document.querySelector('[data-see=SEP]').click(); return 1; }")
                        n = until("() => document.body.getAttribute('data-sd-rows') === 'SEP' && document.querySelectorAll('#sd-raw tbody tr').length")
                        check(n and n >= 100, "%s: raw rows show (%s)" % (who, n))
                        check(safe_eval(page, "() => document.documentElement.scrollWidth - window.innerWidth <= 2"), "%s: nothing runs off the side" % who)
                        r.log("%s asked %d questions, all answered: %s" % (who, len(asked), all(c == 200 for _, c in asked)))
                    if errs:
                        fails.append("%s: page errors %s" % (who, errs[:3]))
                    ctx.close()
            # the icon in the side drawer, right after quarter-end and expiry
            page = br.new_context(viewport={"width": 1440, "height": 900}).new_page()
            page.goto(BASE + "/sharadar.html", wait_until="domcontentloaded", timeout=90000)
            page.wait_for_timeout(5000)
            t = safe_eval(page, "() => { const t = window.JHToolCats; return t ? t.cats.filter(c => c.top).map(c => c.id).join() : null; }")
            r.log("icons kept right under GO: %s" % t)
            br.close()
        for nm, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (nm, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        for t in ("AAPL", "SPY", "NVDA"):              # fill today's copies for the units check that follows, and time them
            took = []
            for part in ("prices", "value", "fin", "insiders", "funds", "holders", "news"):
                t0 = time.time()
                c, _ = engine("https://x/owner-api/sharadar/ticker?t=%s&part=%s" % (t, part))
                took.append("%s %s in %.1fs" % (part, c, time.time() - t0))
            r.log("%s: %s" % (t, ", ".join(took)))
        r.kv(problems=len(fails), fails=fails[:12], screenshots=len(shots))
        if fails:
            sys.exit(1)
        r.ok("sharadar page live")


try:
    main()
finally:
    _u = importlib.util.spec_from_file_location("u16607", str(ROOT / "aws/ops/STAGED/ops_16607_sharadar_units.py"))
    _u.loader.exec_module(importlib.util.module_from_spec(_u))
