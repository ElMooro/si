#!/usr/bin/env python3
"""ops 17412 - repo, reverse repo and swaps on the Fed Treasury buying page (Khalid Dec 27 17:10 UTC): justhodl-fed-buying 1.1.0 run once
from the repository on the runner (same code, same outputs), its figures set beside the Fed's own newest release and answers, and the
page's new parts drawn from the repository's files for a look before they are published.  Prints no keys."""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import http.server
import importlib.util
import json
import re
import subprocess
import sys
import tempfile
import threading

ROOT = Path(__file__).resolve().parents[3]
BRANCH = "fed-money"                                               # the new files wait there until they have been looked over
WEB = ROOT
if subprocess.run(["git", "fetch", "-q", "origin", BRANCH], cwd=ROOT).returncode == 0:
    WEB = Path(tempfile.mkdtemp()) / "w"
    subprocess.run(["git", "worktree", "add", "-q", "--detach", str(WEB), "FETCH_HEAD"], cwd=ROOT, check=True)
for p in (ROOT / "aws/ops", WEB / "aws/shared", WEB / "aws/lambdas/justhodl-fed-buying/source"):
    sys.path.insert(0, str(p))
NAME = "ops_17412_fed_money_first"
KEYS = ("data/fed-buying.json", "data/fed-buying/history.json", "data/fed-buying/money.json", "data/fed-buying/money-history.json", "data/repo-lab.json")
CLIP = """() => ({wide: document.documentElement.scrollWidth - document.documentElement.clientWidth, clip: [...document.querySelectorAll('.fb-svg')].map(s => { const b = s.getBoundingClientRect(); return [s.id, [...s.querySelectorAll('text')].filter(x => { const c = x.getBoundingClientRect(); return c.right > b.right + 1 || c.left < b.left - 1 || c.top < b.top - 1; }).map(x => x.textContent)]; }).filter(x => x[1].length)})"""
NEW = ("s-today", "s-money", "s-repo", "s-rrp", "s-swaps", "s-times", "s-numbers")


def compare(r, check, d, http_get):
    """the page's numbers beside the Fed's own release and the New York Fed's answers, asked again"""
    api = "https://markets.newyorkfed.org/api"
    t = " ".join(re.sub(r"<[^>]+>|&nbsp;", " ", http_get("https://www.federalreserve.gov/releases/h41/current/").decode("utf-8", "replace")).split())
    wed = datetime.strptime(d["as_of"]["weekly"], "%Y-%m-%d")
    head = "%s %d, %d" % (wed.strftime("%b"), wed.day, wed.year)
    r.log("the newest release names %s: %s; %s" % (head, head in t, t[:0]))
    for n, k, v in (("Repurchase agreements", "repo", d["repo"]["total"]["bn"]), ("Reverse repurchase agreements", "rrp", d["rrp"]["total"]["bn"]), ("Central bank liquidity swaps", "swaps", d["swaps"]["total"]["bn"])):
        i = t.find(n) if n != "Repurchase agreements" else t.find(" Repurchase agreements") + 1
        row = re.findall(r"[\d,]+", re.sub(r"\(\s*\d+\s*\)|\b\d+ (?=[\d,]{3,})", " ", t[i + len(n):i + len(n) + 90]))[:4]
        w = "{:,}".format(int(round(v * 1000)))
        if head in t:
            check(w in t[i:i + 160], "%s on %s: %s million, in the release's own line: %s" % (k, head, w, t[i:i + 110]))
        else:
            r.log("%s: the release is of another week: %s %s" % (k, w, row))
    ops = json.loads(http_get(api + "/rp/all/all/results/last/10.json"))["repo"]["operations"]
    for kind, k in (("Repo", "repo"), ("Reverse Repo", "rrp")):
        q = [o for o in ops if o["operationType"] == kind]
        day = max(o["operationDate"] for o in q)
        s = sum(o.get("totalAmtAccepted") or 0 for o in q if o["operationDate"] == day) / 1e9
        check(d[k]["day"]["d"] == day and abs(d[k]["day"]["bn"] - s) < 0.002, "%s of %s: %.3f billion, the New York Fed's own %.3f" % (k, day, d[k]["day"]["bn"], s))
    sw = [s for s in json.loads(http_get(api + "/fxs/usdollar/last/20.json"))["fxSwaps"]["operations"] if s["settlementDate"] <= d["today"] < s["maturityDate"]]
    check(abs(sum(s["amount"] for s in sw) / 1e9 - d["swaps"]["open"]) < 0.0011, "dollars out now: %.4f billion, the New York Fed's own %.4f" % (d["swaps"]["open"], sum(s["amount"] for s in sw) / 1e9))
    check(d["rrp"]["others"]["peak"] == [2553.716, "2022-12-30"], "reverse repo's highest day %s" % d["rrp"]["others"]["peak"])
    c = d["checks"]
    check(c["rrp"]["same"] == c["rrp"]["weeks"] and c["swaps"]["same"] == c["swaps"]["weeks"] and c["repo"]["same"] > 0.95 * c["repo"]["weeks"], "operations against the weekly balance: %s" % json.dumps(c))


def pictures(r, check, docs, ready="data-fm-ready"):
    class H(http.server.SimpleHTTPRequestHandler):
        def __init__(self, *a, **k):
            super().__init__(*a, directory=str(WEB), **k)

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
    shots = {}
    with A.ensure_playwright(r.log)() as p:
        browser = A.launch(p, r.log)
        for label, vp, scale in (("desktop", {"width": 1440, "height": 900}, 1), ("phone", {"width": 390, "height": 844}, 2)):
            ctx = browser.new_context(viewport=vp, device_scale_factor=scale)
            page, errs = ctx.new_page(), []
            page.on("pageerror", lambda e: errs.append(str(e)[:200]))
            page.goto("http://127.0.0.1:8765/fed-buying.html", wait_until="domcontentloaded")
            page.wait_for_function("() => document.documentElement.getAttribute('%s') === '1'" % ready, timeout=30000)
            page.evaluate("() => { const h = document.querySelector('header'); h.style.position = 'static'; }")
            page.wait_for_timeout(1200)
            x = page.evaluate(CLIP)
            check(not errs and x["wide"] <= 0 and not x["clip"], "%s: %s errors %s" % (label, json.dumps(x)[:900], errs))
            q = 60 if scale == 1 else 40
            for i in NEW:
                shots["%s-%s" % (label, i)] = page.locator("#" + i).screenshot(type="jpeg", quality=q)
            page.evaluate("() => { const M = window.JHFedMoney; M.set('repo', {range: 'all', year: '2019'}); M.set('rrp', {mode: 'yoy', year: '2022'}); M.set('swaps', {mode: 'yoy', year: '2008'}); M.set('net', {range: '5'}); M.grain('month'); }")
            for i in ("s-money", "s-repo", "s-rrp", "s-swaps", "s-numbers"):
                shots["%s-%s-2" % (label, i)] = page.locator("#" + i).screenshot(type="jpeg", quality=q)
            x = page.evaluate(CLIP)
            check(x["wide"] <= 0 and not x["clip"], "%s, other views: %s" % (label, json.dumps(x)[:900]))
            ctx.close()
        browser.close()
    for k, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
        r.lines += [b64[i:i + 3000] for i in range(0, len(b64), 3000)]
        r.lines.append("SHOT-END -->")


def main():
    import boto3
    from ops_report import report
    import lambda_function as F
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok
        s3 = boto3.client("s3", region_name="us-east-1")
        if "--look" not in sys.argv:
            out = F.run({}, datetime.now(timezone.utc), log=lambda *a: r.log(" ".join(map(str, a))[:1500]))
            r.log(json.dumps(out, default=str)[:2500])
        docs = {}
        for k in KEYS:
            b = s3.get_object(Bucket=F.BUCKET, Key=k)["Body"].read()
            docs["/" + k] = gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
            r.log("%s %d bytes, %d stored" % (k, len(docs["/" + k]), len(b)))
        d = json.loads(docs["/data/fed-buying/money.json"])
        r.log("foreign repo %s" % json.dumps(d["repo"]["foreign"]))
        for e in d["episodes"]:
            r.log(json.dumps({k: v for k, v in e.items() if k != "t"}))
        compare(r, check, d, F.http)
        pictures(r, check, docs)
        r.kv(problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
