#!/usr/bin/env python3
"""ops 17413 - repo, reverse repo and swaps on the Fed Treasury buying page proven live (Khalid Dec 27 17:10 UTC).

  A. justhodl-fed-buying as deployed: its version, one run, time and notes
  B. justhodl.ai/fed-buying.html at desktop and phone width: the three cards, every chart in both views, the tables; the figures are
     compared with the New York Fed's own answers and the Fed's own weekly release, asked again here; no script error, nothing cut
  C. the links under the icon, the GO commands, the link from the repo page
Changes nothing but the engine's own daily documents; prints no keys.  Pictures go in the report (SHOT blocks)."""
from pathlib import Path
import base64
import importlib.util
import json
import re
import signal
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
NAME, BASE, BUCKET, FN = "ops_17413_fed_money_proof", "https://justhodl.ai", "justhodl-dashboard-live", "justhodl-fed-buying"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()
STATE = """() => { const n = s => document.querySelectorAll(s).length, t = s => ((document.querySelector(s) || {}).innerText || '').slice(0, 1500), K = ['net', 'repo', 'rrp', 'swaps'];
  return {read: t('#fb-money-read'), said: t('#fb-money'), cards: n('#fb-money .fb-card'), levels: t('#fb-levels'), lines: K.map(k => n('#fm-' + k + ' path[data-line]')), spx: K.map(k => n('#fm-' + k + '-spx path[data-line]')), days: K.slice(1).map(k => n('#fm-' + k + '-days rect[data-b]')),
    banks: n('#fm-banks tbody tr'), times: n('#fm-times tbody tr'), rows: n('#fm-num tbody tr'), first: t('#fb-read'), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth,
    clip: [...document.querySelectorAll('.fb-svg')].map(s => { const b = s.getBoundingClientRect(); return [s.id, [...s.querySelectorAll('text')].filter(x => { const c = x.getBoundingClientRect(); return c.right > b.right + 1 || c.left < b.left - 1 || c.top < b.top - 1; }).map(x => x.textContent)]; }).filter(x => x[1].length)}; }"""


def usd(bn):
    if bn < 0.0005:
        return "$0"
    if bn < 1:
        return "$%d million" % int(bn * 1000 + 0.5000001)           # half goes up, as on the page: 346.5 reads 347
    return "$%.2f trillion" % (bn / 1000) if bn >= 1000 else ("$%.1f billion" if bn >= 100 else "$%.2f billion") % bn


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import door_browser as D
    fails, shots = [], {}

    def text(url):
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=60) as x:
            return x.read().decode("utf-8", "replace")
    with report(NAME) as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:1500])
            if not ok:
                fails.append(t)
            return ok
        r.section("A. the engine as deployed")
        lam, s3 = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=300, retries={"max_attempts": 0})), boto3.client("s3", region_name="us-east-1")
        x = lam.invoke(FunctionName=FN, Payload=b"{}", LogType="Tail")
        out, log = x["Payload"].read().decode()[:1800], base64.b64decode(x.get("LogResult") or b"").decode("utf-8", "replace")
        r.log(out)
        r.log((re.findall(r"REPORT.*", log) or [""])[-1][:300])
        check(not x.get("FunctionError") and '"money"' in out.replace("\\", ""), "one run of the deployed engine wrote the three histories")
        import gzip
        b = s3.get_object(Bucket=BUCKET, Key="data/fed-buying/money.json")["Body"].read()
        doc = json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
        check(not doc["notes"] and all(doc["checks"][k]["same"] == doc["checks"][k]["weeks"] for k in ("rrp", "swaps")), "no notes; operations against the weekly balance: %s" % json.dumps({k: [v["same"], v["weeks"]] for k, v in doc["checks"].items()}))
        r.section("B. the page")
        api = "https://markets.newyorkfed.org/api"
        ops, want = json.loads(text(api + "/rp/all/all/results/last/20.json"))["repo"]["operations"], {}
        for kind, k in (("Repo", "repo"), ("Reverse Repo", "reverse repo")):
            q = [o for o in ops if o["operationType"] == kind]
            day = max(o["operationDate"] for o in q)
            want[k] = usd(sum(o.get("totalAmtAccepted") or 0 for o in q if o["operationDate"] == day) / 1e9)
        sw = [s for s in json.loads(text(api + "/fxs/usdollar/last/30.json"))["fxSwaps"]["operations"] if s["settlementDate"] <= doc["today"] < s["maturityDate"]]
        want["swaps out now"] = usd(sum(s["amount"] for s in sw) / 1e9)
        rel = " ".join(re.sub(r"<[^>]+>|&nbsp;|&#xa0;", " ", text("https://www.federalreserve.gov/releases/h41/current/")).split())
        wk = {k: [int(v.replace(",", "")) for v in re.findall(r"[\d,]{3,}", (re.findall(re.escape(n) + r"(?: \d{1,2})? ([\d,]+ [+-] [\d,]+ [+-] [\d,]+ [\d,]+)", rel) or [""])[0])][-1:] for k, n in (("rrp", "Reverse repurchase agreements"), ("swaps", "Central bank liquidity swaps"))}
        r.log("the New York Fed's own: %s; the Fed's release: %s" % (want, wk))
        for k in ("rrp", "swaps"):
            check(wk[k] and abs(wk[k][0] / 1000 - doc[k]["total"]["bn"]) < 0.0006, "%s on %s: %s million in the Fed's own release" % (k, doc["as_of"]["weekly"], wk[k]))
        spec = importlib.util.spec_from_file_location("a", next((ROOT / "aws/ops/STAGED").glob("ops_6846_*.py")))
        A = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(A)

        def late(_s, _f):
            raise TimeoutError("eight minutes are over")
        signal.signal(signal.SIGALRM, late)
        signal.alarm(480)
        try:
            with A.ensure_playwright(r.log)() as p:
                browser = A.launch(p, r.log)

                def open_page(vp, path, ready, scale=1, tries=45):
                    ctx = browser.new_context(viewport=vp, user_agent=UA, device_scale_factor=scale)
                    ctx.add_cookies([D.cookie()])
                    ctx.route("**/*", D.as_the_app())
                    page, errs = ctx.new_page(), []
                    page.on("pageerror", lambda e: errs.append(str(e)[:180]))
                    page.goto("%s%s" % (BASE, path), wait_until="domcontentloaded", timeout=90000)
                    for _ in range(tries):
                        try:                                       # the site's menu reloads a brand-new browser once
                            page.wait_for_timeout(1000)
                            if page.evaluate(ready):
                                break
                        except Exception:  # noqa: BLE001
                            pass
                    return ctx, page, errs
                for label, vp in (("desktop", {"width": 1440, "height": 900}), ("phone", {"width": 390, "height": 844})):
                    ctx, page, errs = open_page(vp, "/fed-buying.html?n=%d" % time.time(), "() => document.documentElement.getAttribute('data-fm-ready') === '1'", 2 if label == "phone" else 1)
                    page.wait_for_timeout(2500)
                    x = page.evaluate(STATE)
                    r.log("%s at %d s: %s" % (label, time.time() - T0, json.dumps(x)[:4000]))

                    def shot(n, sec=None, **o):
                        if sec:
                            page.evaluate("() => { const y = document.getElementById('%s').getBoundingClientRect().top + scrollY - 70; scrollTo(0, y); }" % sec)
                        page.wait_for_timeout(500)
                        shots["%s-%s" % (label, n)] = page.screenshot(type="jpeg", quality=62 if label == "desktop" else 45, **o)
                    for k, v in want.items():
                        check(v in x["said"], "%s: %s reads %s, the New York Fed's own" % (label, k, v))
                    check(usd(doc["rrp"]["total"]["bn"]) in x["levels"] and usd(doc["swaps"]["total"]["bn"]) in x["levels"], "%s: the Wednesday balances are the release's" % label)
                    check(x["cards"] == 3 and x["lines"] == [1, 1, 2, 5] and x["spx"] == [1, 1, 1, 1] and min(x["days"]) >= 1, "%s: three cards, every chart with the S&P 500: %s %s" % (label, x["lines"], x["days"]))
                    check(x["banks"] >= 11 and x["times"] == 9 and x["rows"] == int(doc["today"][:4]) - 1995 and x["first"].startswith(("The Fed", "Today")), "%s: %s central banks, %s scares, %s years, and the purchases above still read" % (label, x["banks"], x["times"], x["rows"]))
                    check(x["wide"] <= 0 and not x["clip"], "%s: nothing off the side (%s px), no cut label %s" % (label, x["wide"], x["clip"]))
                    page.evaluate("() => { const h = [...document.querySelectorAll('h2')].find(q => /Cash it lends/.test(q.textContent)); h.id = 'probe-money'; }")
                    shot("cards", "probe-money")
                    for s in ("money", "repo", "rrp", "swaps", "times", "numbers"):
                        shot(s, "s-" + s)
                    page.evaluate("() => { const M = window.JHFedMoney; ['net', 'repo', 'rrp', 'swaps'].forEach(k => M.set(k, {mode: 'yoy'})); M.set('repo', {year: '2020'}); M.grain('month'); }")
                    y = page.evaluate(STATE)
                    check(y["lines"] == [1, 1, 2, 1] and y["wide"] <= 0 and not y["clip"], "%s: change on a year in every chart %s %s" % (label, y["lines"], y["clip"]))
                    shot("repo-yoy", "s-repo")
                    shot("rrp-yoy", "s-rrp")
                    box = page.evaluate("() => { const b = document.getElementById('fm-rrp').getBoundingClientRect(); return [b.x, b.y, b.width, b.height]; }")
                    page.mouse.move(box[0] + box[2] * 0.8, box[1] + box[3] * 0.4)
                    shot("hover")
                    check("Money funds" in page.evaluate("() => { const t = document.getElementById('fb-tip'); return t && !t.hidden ? t.innerText : ''; }"), "%s: pointing at a chart names the day and its figures" % label)
                    check(not errs, "%s: no script error %s" % (label, errs[:3]))
                    ctx.close()
                browser.close()
        except Exception as ex:  # noqa: BLE001
            check(False, "stopped at %d s after %s: %s" % (time.time() - T0, list(shots)[-1:], repr(ex)[:300]))
        signal.alarm(0)
        r.section("C. icon, GO, repo page")
        cats, go, repo = (text("%s/%s?n=%d" % (BASE, f, time.time())) for f in ("jh-tool-cats.js", "jh-chart-bbgo.js", "repo.html"))
        check(all("/fed-buying.html#s-" + k in cats for k in ("repo", "rrp", "swaps", "numbers")), "the icon under GO lists the three")
        check(all('id: "%s"' % i in go or "id:'%s'" % i in go or i in go for i in ("FEDREPO", "FEDRRP", "FEDSWAP")), "GO commands FEDREPO, FEDRRP, FEDSWAP are live")
        check("/fed-buying.html#s-rrp" in repo, "the repo page links to the three histories")
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            r.lines += [b64[i:i + 3000] for i in range(0, len(b64), 3000)]
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), screenshots=len(shots))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
